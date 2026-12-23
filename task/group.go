package task

import (
	"errors"
	"sync"
	"time"

	"github.com/RyouZhang/async-go"
)

type item struct {
	task Task
	mkey string
	val  any
	err  error
	done chan struct{}
}

type taskGroup struct {
	name   string
	method func(...Task) (map[string]any, error)

	mu        sync.Mutex
	batchSize int
	maxWorker int
	timeRange time.Duration
	stopped   bool
	active    int
	inflight  map[string]*item
	staging   map[string][]*item
	ready     [][]*item
	timer     *time.Timer
	timerGen  uint64

	wg sync.WaitGroup
}

func newTaskGroup(name string, batchSize int, maxWorker int, timeRange int, method func(...Task) (map[string]any, error)) *taskGroup {
	if batchSize <= 0 {
		batchSize = 32
	}
	if maxWorker <= 0 {
		maxWorker = 8
	}
	if timeRange <= 0 {
		timeRange = 10
	}
	return &taskGroup{
		name:      name,
		method:    method,
		batchSize: batchSize,
		maxWorker: maxWorker,
		timeRange: time.Duration(timeRange) * time.Millisecond,
		inflight:  make(map[string]*item),
		staging:   make(map[string][]*item),
	}
}

func mergeKey(t Task) string {
	if mt, ok := t.(MergeTask); ok {
		return mt.MergeBy()
	}
	return ""
}

func groupKey(t Task) string {
	if gt, ok := t.(GroupTask); ok {
		return gt.GroupBy()
	}
	return ""
}

func (tg *taskGroup) update(opt *Option) {
	tg.mu.Lock()
	defer tg.mu.Unlock()

	if tg.stopped {
		return
	}
	if opt.batchSize > 0 {
		tg.batchSize = opt.batchSize
	}
	if opt.maxWorker > 0 {
		tg.maxWorker = opt.maxWorker
	}
	if opt.timeRange > 0 {
		tg.timeRange = time.Duration(opt.timeRange) * time.Millisecond
	}

	tg.flushStagingLocked(tg.batchSize)
	tg.dispatchLocked()
}

func (tg *taskGroup) enqueue(tasks ...Task) ([]*item, error) {
	tg.mu.Lock()
	defer tg.mu.Unlock()

	if tg.stopped {
		return nil, ErrGroupStopped
	}

	items := make([]*item, len(tasks))
	for i, t := range tasks {
		items[i] = tg.submitLocked(t)
	}
	tg.dispatchLocked()
	return items, nil
}

func (tg *taskGroup) submitLocked(t Task) *item {
	mkey := mergeKey(t)
	if mkey != "" {
		if existing, ok := tg.inflight[mkey]; ok {
			return existing
		}
	}

	it := &item{
		task: t,
		mkey: mkey,
		done: make(chan struct{}),
	}
	if mkey != "" {
		tg.inflight[mkey] = it
	}

	gkey := groupKey(t)
	if gkey == "" {
		tg.pushReadyLocked([]*item{it})
		return it
	}

	bucket := tg.staging[gkey]
	id := t.UniqueId()
	for _, queued := range bucket {
		if queued.task.UniqueId() == id {
			tg.pushReadyLocked(bucket)
			bucket = nil
			break
		}
	}
	bucket = append(bucket, it)

	if len(bucket) >= tg.batchSize {
		tg.pushReadyLocked(bucket)
		delete(tg.staging, gkey)
		if len(tg.staging) == 0 {
			tg.stopTimerLocked()
		}
	} else {
		tg.staging[gkey] = bucket
		if tg.timer == nil {
			tg.startTimerLocked()
		}
	}
	return it
}

func (tg *taskGroup) pushReadyLocked(batch []*item) {
	tg.wg.Add(1)
	tg.ready = append(tg.ready, batch)
}

func (tg *taskGroup) flushStagingLocked(minSize int) {
	batchSize := tg.batchSize
	for gkey, bucket := range tg.staging {
		for len(bucket) >= minSize {
			n := len(bucket)
			if n > batchSize {
				n = batchSize
			}
			batch := make([]*item, n)
			copy(batch, bucket[:n])
			for i := 0; i < n; i++ {
				bucket[i] = nil
			}
			bucket = bucket[n:]
			tg.pushReadyLocked(batch)
		}
		if len(bucket) == 0 {
			delete(tg.staging, gkey)
		} else {
			tg.staging[gkey] = bucket
		}
	}
	if len(tg.staging) == 0 {
		tg.stopTimerLocked()
	}
}

func (tg *taskGroup) startTimerLocked() {
	tg.timerGen++
	gen := tg.timerGen
	tg.timer = time.AfterFunc(tg.timeRange, func() {
		tg.flush(gen)
	})
}

func (tg *taskGroup) stopTimerLocked() {
	tg.timerGen++
	if tg.timer != nil {
		tg.timer.Stop()
		tg.timer = nil
	}
}

func (tg *taskGroup) flush(gen uint64) {
	tg.mu.Lock()
	defer tg.mu.Unlock()

	if tg.stopped || gen != tg.timerGen {
		return
	}
	tg.timer = nil
	tg.flushStagingLocked(1)
	tg.dispatchLocked()
}

func (tg *taskGroup) dispatchLocked() {
	for tg.active < tg.maxWorker && len(tg.ready) > 0 {
		batch := tg.ready[0]
		tg.ready[0] = nil
		tg.ready = tg.ready[1:]
		if len(tg.ready) == 0 {
			tg.ready = nil
		} else if cap(tg.ready) > 64 && len(tg.ready)*2 <= cap(tg.ready) {
			tg.ready = append([][]*item(nil), tg.ready...)
		}

		tg.active++
		go tg.runBatch(batch)
	}
}

func (tg *taskGroup) runBatch(batch []*item) {
	defer tg.wg.Done()

	tasks := make([]Task, len(batch))
	for i, it := range batch {
		tasks[i] = it.task
	}

	var resMap map[string]any
	_, err := async.Safety(func() (any, error) {
		if tg.method == nil {
			return nil, errors.New("task: nil handler")
		}
		var callErr error
		resMap, callErr = tg.method(tasks...)
		return nil, callErr
	})

	for _, it := range batch {
		if err != nil {
			it.err = err
		} else if resMap != nil {
			it.val = resMap[it.task.UniqueId()]
		}
	}

	tg.mu.Lock()
	for _, it := range batch {
		if it.mkey != "" && tg.inflight[it.mkey] == it {
			delete(tg.inflight, it.mkey)
		}
	}
	tg.active--
	tg.dispatchLocked()
	tg.mu.Unlock()

	for _, it := range batch {
		close(it.done)
	}
}

func (tg *taskGroup) Stop() {
	tg.mu.Lock()
	if !tg.stopped {
		tg.stopped = true
		tg.stopTimerLocked()
		tg.flushStagingLocked(1)
		tg.dispatchLocked()
	}
	tg.mu.Unlock()

	tg.wg.Wait()
}
