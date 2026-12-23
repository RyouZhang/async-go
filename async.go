package async

import (
	"errors"
	"reflect"
	"sync/atomic"
)

var (
	ErrEmpty   = errors.New("Async_Empty")
	ErrTimeout = errors.New("Async_Timeout")
)

type Result[T any] struct {
	Val T
	Err error
}

type Cmd[T any] struct {
	methods  []func() (T, error)
	priority int
}

func New[T any](methods ...func() (T, error)) *Cmd[T] {
	return &Cmd[T]{
		methods:  methods,
		priority: LowPriority,
	}
}

func (c *Cmd[T]) Priority(priority int) *Cmd[T] {
	switch {
	case priority < LowPriority:
		c.priority = LowPriority
	case priority > HighPriority:
		c.priority = HighPriority
	default:
		c.priority = priority
	}
	return c
}

func (c *Cmd[T]) Run() (T, error) {
	var zero T
	if len(c.methods) == 0 {
		return zero, ErrEmpty
	}

	output := make(chan Result[T], 1)
	method := c.methods[0]
	if err := getPool().submit(&poolJob{
		priority: c.priority,
		method: func() {
			val, err := method()
			output <- Result[T]{Val: val, Err: err}
		},
		onError: func(err error) {
			output <- Result[T]{Err: err}
		},
	}); err != nil {
		return zero, err
	}

	res := <-output
	return res.Val, res.Err
}

func (c *Cmd[T]) Merge(key string) (T, error) {
	var zero T
	if len(c.methods) == 0 {
		return zero, ErrEmpty
	}

	method := c.methods[0]
	k := mergeKey{typ: reflect.TypeFor[T](), key: key}
	val, err := getMerge().exec(c.priority, k, func() (any, error) {
		return method()
	})
	if err != nil {
		return zero, err
	}
	if val == nil {
		return zero, nil
	}
	return val.(T), nil
}

func (c *Cmd[T]) All() ([]T, error) {
	if len(c.methods) == 0 {
		return nil, ErrEmpty
	}

	n := len(c.methods)
	results := make([]T, n)
	errCh := make(chan error, 1)

	var (
		remaining atomic.Int32
		aborted   atomic.Bool
	)
	remaining.Store(int32(n))

	onFinish := func(err error) {
		if aborted.CompareAndSwap(false, true) {
			errCh <- err
		}
	}

	for i, m := range c.methods {
		if aborted.Load() {
			break
		}
		idx, method := i, m
		if err := getPool().submit(&poolJob{
			priority: c.priority,
			isAbort:  &aborted,
			method: func() {
				val, err := method()
				if err != nil {
					onFinish(err)
					return
				}
				results[idx] = val
				if remaining.Add(-1) == 0 {
					onFinish(nil)
				}
			},
			onError: onFinish,
		}); err != nil {
			onFinish(err)
			break
		}
	}

	if err := <-errCh; err != nil {
		return nil, err
	}
	return results, nil
}

func (c *Cmd[T]) Any() (T, error) {
	var zero T
	if len(c.methods) == 0 {
		return zero, ErrEmpty
	}

	n := len(c.methods)
	errs := make([]error, n)
	resCh := make(chan *T, 1)

	var (
		remaining atomic.Int32
		aborted   atomic.Bool
	)
	remaining.Store(int32(n))

	onFinish := func(res *T) {
		if aborted.CompareAndSwap(false, true) {
			resCh <- res
		}
	}
	onFail := func(idx int, err error) {
		errs[idx] = err
		if remaining.Add(-1) == 0 {
			onFinish(nil)
		}
	}

	for i, m := range c.methods {
		if aborted.Load() {
			break
		}
		idx, method := i, m
		if err := getPool().submit(&poolJob{
			priority: c.priority,
			isAbort:  &aborted,
			method: func() {
				val, err := method()
				if err == nil {
					onFinish(&val)
					return
				}
				onFail(idx, err)
			},
			onError: func(err error) {
				onFail(idx, err)
			},
		}); err != nil {
			onFail(idx, err)
		}
	}

	res := <-resCh
	if res == nil {
		return zero, errors.Join(errs...)
	}
	return *res, nil
}

func (c *Cmd[T]) Parallel(maxCount int) []Result[T] {
	if len(c.methods) == 0 {
		return []Result[T]{}
	}

	n := len(c.methods)
	limit := maxCount
	if limit <= 0 {
		limit = 1
	}
	if limit > n {
		limit = n
	}

	results := make([]Result[T], n)
	doneCh := make(chan struct{}, limit)

	submitOne := func(idx int) {
		method := c.methods[idx]
		if err := getPool().submit(&poolJob{
			priority: c.priority,
			method: func() {
				val, err := method()
				results[idx] = Result[T]{Val: val, Err: err}
				doneCh <- struct{}{}
			},
			onError: func(err error) {
				results[idx] = Result[T]{Err: err}
				doneCh <- struct{}{}
			},
		}); err != nil {
			results[idx] = Result[T]{Err: err}
			doneCh <- struct{}{}
		}
	}

	nextIdx := 0
	for nextIdx < limit {
		submitOne(nextIdx)
		nextIdx++
	}

	for range n {
		<-doneCh
		if nextIdx < n {
			submitOne(nextIdx)
			nextIdx++
		}
	}
	return results
}
