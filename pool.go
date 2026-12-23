package async

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

const (
	LowPriority  int = 1
	HighPriority int = 2
)

var (
	errJobAborted = errors.New("async: job aborted")

	poolOnce sync.Once
	gOpts    *Option
	p        *pool
)

type poolJob struct {
	priority int
	method   func()
	onError  func(error)
	isAbort  *atomic.Bool
}

func (j *poolJob) aborted() bool {
	return j.isAbort != nil && j.isAbort.Load()
}

type poolQueue struct {
	jobsMux sync.Mutex
	jobs    []*poolJob
}

type pool struct {
	maxWorkers int32
	workerNum  atomic.Int32
	queueDic   map[int]*poolQueue
}

type Option struct {
	maxWorkers  int
	maxLifeTime time.Duration
}

func (o *Option) SetMaxWorkers(n int) *Option {
	o.maxWorkers = n
	return o
}

func (o *Option) SetMaxLifeTime(d time.Duration) *Option {
	o.maxLifeTime = d
	return o
}

func DefaultOption() *Option {
	return &Option{
		maxWorkers:  max(runtime.GOMAXPROCS(0)*256, 1024),
		maxLifeTime: 0,
	}
}

func SetPoolOption(opts *Option) {
	gOpts = opts
}

func newPool(maxWorkers int) *pool {
	if maxWorkers <= 0 {
		maxWorkers = DefaultOption().maxWorkers
	}
	pl := &pool{
		maxWorkers: int32(maxWorkers),
		queueDic:   make(map[int]*poolQueue),
	}
	for _, priority := range []int{HighPriority, LowPriority} {
		pl.queueDic[priority] = &poolQueue{
			jobs: make([]*poolJob, 0),
		}
	}
	return pl
}

func getPool() *pool {
	poolOnce.Do(func() {
		if gOpts == nil {
			gOpts = DefaultOption()
		}
		p = newPool(gOpts.maxWorkers)
	})
	return p
}

func (p *pool) tryAcquire() bool {
	for {
		num := p.workerNum.Load()
		if num >= p.maxWorkers {
			return false
		}
		if p.workerNum.CompareAndSwap(num, num+1) {
			return true
		}
	}
}

func (p *pool) submit(job *poolJob) error {
	if job == nil || job.method == nil {
		return nil
	}
	if job.aborted() {
		return errJobAborted
	}
	q, ok := p.queueDic[job.priority]
	if !ok {
		return errors.New("invalid job priority")
	}

	if !p.tryAcquire() {
		q.jobsMux.Lock()
		q.jobs = append(q.jobs, job)
		q.jobsMux.Unlock()

		// Re-check against a worker exiting right before we locked q.jobsMux (prevents lost wakeup).
		if p.workerNum.Load() < p.maxWorkers {
			p.runNextJob()
		}
		return nil
	}

	go func() {
		defer func() {
			p.workerNum.Add(-1)
			p.runNextJob()
		}()
		if job.aborted() {
			if job.onError != nil {
				job.onError(errJobAborted)
			}
			return
		}
		defer func() {
			if r := recover(); r != nil {
				var err error
				if e, ok := r.(error); ok {
					err = e
				} else {
					err = fmt.Errorf("%v", r)
				}
				callPanicHandler(err)
				if job.onError != nil {
					job.onError(err)
				}
			}
		}()
		job.method()
	}()
	return nil
}

func (p *pool) runNextJob() {
	for _, priority := range []int{HighPriority, LowPriority} {
		q := p.queueDic[priority]
		q.jobsMux.Lock()
		var (
			job      *poolJob
			skipped  []*poolJob
			consumed int
		)
		for idx, item := range q.jobs {
			consumed = idx + 1
			if item.aborted() {
				if item.onError != nil {
					skipped = append(skipped, item)
				}
				continue
			}
			job = item
			break
		}
		if consumed > 0 {
			clear(q.jobs[:consumed])
			if consumed >= len(q.jobs) {
				q.jobs = q.jobs[:0]
			} else {
				q.jobs = q.jobs[consumed:]
			}
		}
		q.jobsMux.Unlock()

		for _, s := range skipped {
			s.onError(errJobAborted)
		}
		if job != nil {
			if err := p.submit(job); err != nil && job.onError != nil {
				job.onError(err)
			}
			return
		}
	}
}
