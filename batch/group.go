package batch

import (
	"sync"
	"time"

	"github.com/RyouZhang/async-go/v2"
)

type item[T Task, R any] struct {
	task T
	mkey string
	val  R
	err  error
	done chan struct{}
}

// Group schedules tasks with idempotent merging (MergeTask), dynamic partition
// batching (GroupTask), count/time window flushing, and sliding-window maxWorker
// execution backed by async's shared global pool.
type Group[T Task, R any] struct {
	handler Handler[T, R]

	mu       sync.Mutex
	opt      Option
	stopped  bool
	active   int
	inflight map[string]*item[T, R]
	staging  map[string][]*item[T, R]
	ready    [][]*item[T, R]
	timer    *time.Timer
	timerGen uint64

	wg sync.WaitGroup
}

func newGroup[T Task, R any](handler Handler[T, R], cfg Option) *Group[T, R] {
	return &Group[T, R]{
		handler:  handler,
		opt:      cfg,
		inflight: make(map[string]*item[T, R]),
		staging:  make(map[string][]*item[T, R]),
	}
}

func mergeKey[T Task](t T) string {
	if mt, ok := any(t).(MergeTask); ok {
		return mt.MergeBy()
	}
	return ""
}

func groupKey[T Task](t T) string {
	if gt, ok := any(t).(GroupTask); ok {
		return gt.GroupBy()
	}
	return ""
}

// Update updates batchSize, maxWorker, timeRange, and priority at runtime.
func (g *Group[T, R]) Update(opt *Option) {
	if opt == nil {
		return
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if g.stopped {
		return
	}
	if opt.batchSize > 0 {
		g.opt.batchSize = opt.batchSize
	}
	if opt.maxWorker > 0 {
		g.opt.maxWorker = opt.maxWorker
	}
	if opt.timeRange > 0 {
		g.opt.timeRange = opt.timeRange
	}
	if opt.priority == async.HighPriority || opt.priority == async.LowPriority {
		g.opt.priority = opt.priority
	}

	g.flushStagingLocked(g.opt.batchSize)
	g.dispatchLocked()
}

// Exec schedules a single task and waits for its typed result.
func (g *Group[T, R]) Exec(in T) (R, error) {
	var zero R
	items, err := g.enqueue(in)
	if err != nil {
		return zero, err
	}
	it := items[0]
	<-it.done
	if it.err != nil {
		return zero, it.err
	}
	return it.val, nil
}

// BatchExec schedules multiple tasks and returns typed Results keyed by UniqueId().
func (g *Group[T, R]) BatchExec(in ...T) map[string]async.Result[R] {
	out := make(map[string]async.Result[R], len(in))
	if len(in) == 0 {
		return out
	}

	items, err := g.enqueue(in...)
	if err != nil {
		for _, t := range in {
			out[t.UniqueId()] = async.Result[R]{Err: err}
		}
		return out
	}

	for i, it := range items {
		<-it.done
		out[in[i].UniqueId()] = async.Result[R]{Val: it.val, Err: it.err}
	}
	return out
}

// AsyncExec enqueues one or more tasks without waiting for results.
func (g *Group[T, R]) AsyncExec(in ...T) error {
	if len(in) == 0 {
		return nil
	}
	_, err := g.enqueue(in...)
	return err
}

// Stop stops accepting new tasks, flushes all queued tasks, and waits for all
// in-flight work to finish. Calling Stop multiple times is safe.
func (g *Group[T, R]) Stop() {
	g.mu.Lock()
	if !g.stopped {
		g.stopped = true
		g.stopTimerLocked()
		g.flushStagingLocked(1)
		g.dispatchLocked()
	}
	g.mu.Unlock()

	g.wg.Wait()
}

func (g *Group[T, R]) enqueue(tasks ...T) ([]*item[T, R], error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.stopped {
		return nil, ErrGroupStopped
	}

	items := make([]*item[T, R], len(tasks))
	for i, t := range tasks {
		items[i] = g.submitLocked(t)
	}
	g.dispatchLocked()
	return items, nil
}

func (g *Group[T, R]) submitLocked(t T) *item[T, R] {
	mkey := mergeKey(t)
	if mkey != "" {
		if existing, ok := g.inflight[mkey]; ok {
			return existing
		}
	}

	it := &item[T, R]{
		task: t,
		mkey: mkey,
		done: make(chan struct{}),
	}
	if mkey != "" {
		g.inflight[mkey] = it
	}

	gkey := groupKey(t)
	if gkey == "" {
		g.pushReadyLocked([]*item[T, R]{it})
		return it
	}

	bucket := g.staging[gkey]
	id := t.UniqueId()
	for _, queued := range bucket {
		if queued.task.UniqueId() == id {
			g.pushReadyLocked(bucket)
			bucket = nil
			break
		}
	}
	bucket = append(bucket, it)

	if len(bucket) >= g.opt.batchSize {
		g.pushReadyLocked(bucket)
		delete(g.staging, gkey)
		if len(g.staging) == 0 {
			g.stopTimerLocked()
		}
	} else {
		g.staging[gkey] = bucket
		if g.timer == nil {
			g.startTimerLocked()
		}
	}
	return it
}

func (g *Group[T, R]) pushReadyLocked(batch []*item[T, R]) {
	g.wg.Add(1)
	g.ready = append(g.ready, batch)
}

func (g *Group[T, R]) flushStagingLocked(minSize int) {
	batchSize := g.opt.batchSize
	for gkey, bucket := range g.staging {
		for len(bucket) >= minSize {
			n := min(len(bucket), batchSize)
			batch := make([]*item[T, R], n)
			copy(batch, bucket[:n])
			clear(bucket[:n])
			bucket = bucket[n:]
			g.pushReadyLocked(batch)
		}
		if len(bucket) == 0 {
			delete(g.staging, gkey)
		} else {
			g.staging[gkey] = bucket
		}
	}
	if len(g.staging) == 0 {
		g.stopTimerLocked()
	}
}

func (g *Group[T, R]) startTimerLocked() {
	g.timerGen++
	gen := g.timerGen
	g.timer = time.AfterFunc(g.opt.timeRange, func() {
		g.flush(gen)
	})
}

func (g *Group[T, R]) stopTimerLocked() {
	g.timerGen++
	if g.timer != nil {
		g.timer.Stop()
		g.timer = nil
	}
}

func (g *Group[T, R]) flush(gen uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.stopped || gen != g.timerGen {
		return
	}
	g.timer = nil
	g.flushStagingLocked(1)
	g.dispatchLocked()
}

func (g *Group[T, R]) dispatchLocked() {
	for g.active < g.opt.maxWorker && len(g.ready) > 0 {
		batch := g.ready[0]
		g.ready[0] = nil
		g.ready = g.ready[1:]
		if len(g.ready) == 0 {
			g.ready = nil
		} else if cap(g.ready) > 64 && len(g.ready)*2 <= cap(g.ready) {
			g.ready = append([][]*item[T, R](nil), g.ready...)
		}

		g.active++
		prio := g.opt.priority
		go g.runBatch(batch, prio)
	}
}

func (g *Group[T, R]) runBatch(batch []*item[T, R], prio int) {
	defer g.wg.Done()

	tasks := make([]T, len(batch))
	for i, it := range batch {
		tasks[i] = it.task
	}

	resMap, err := async.New(func() (map[string]R, error) {
		return g.handler(tasks...)
	}).Priority(prio).Run()

	for _, it := range batch {
		if err != nil {
			it.err = err
		} else if resMap != nil {
			it.val = resMap[it.task.UniqueId()]
		}
	}

	g.mu.Lock()
	for _, it := range batch {
		if it.mkey != "" && g.inflight[it.mkey] == it {
			delete(g.inflight, it.mkey)
		}
	}
	g.active--
	g.dispatchLocked()
	g.mu.Unlock()

	for _, it := range batch {
		close(it.done)
	}
}
