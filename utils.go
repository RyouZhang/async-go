package async

import (
	"fmt"
	"sync/atomic"
	"time"
)

var panicHandler atomic.Pointer[func(any)]

// SetPanicHandler registers a global panic handler (nil clears it).
func SetPanicHandler(handler func(any)) {
	if handler == nil {
		panicHandler.Store(nil)
		return
	}
	panicHandler.Store(&handler)
}

func callPanicHandler(err any) {
	if h := panicHandler.Load(); h != nil && *h != nil {
		(*h)(err)
	}
}

// Safety runs fn synchronously and converts any panic into an error.
func Safety[T any](fn func() (T, error)) (res T, err error) {
	defer func() {
		if r := recover(); r != nil {
			if e, ok := r.(error); ok {
				err = e
			} else {
				err = fmt.Errorf("%v", r)
			}
			callPanicHandler(err)
		}
	}()
	return fn()
}

// WithTimeout wraps fn into a new function that enforces timeout on each call
// without re-entering the global pool (safe to compose inside Parallel/All/Any).
func WithTimeout[T any](fn func() (T, error), timeout time.Duration) func() (T, error) {
	if timeout <= 0 {
		return func() (T, error) {
			return Safety(fn)
		}
	}
	return func() (T, error) {
		outCh := make(chan Result[T], 1)
		go func() {
			val, err := Safety(fn)
			outCh <- Result[T]{Val: val, Err: err}
		}()

		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case res := <-outCh:
			return res.Val, res.Err
		case <-timer.C:
			var zero T
			return zero, ErrTimeout
		}
	}
}

// WithRetry wraps fn into a new function that retries up to maxCount times
// with incremental backoff (attempt * interval).
func WithRetry[T any](fn func() (T, error), maxCount int, interval time.Duration) func() (T, error) {
	attempts := maxCount
	if attempts < 1 {
		attempts = 1
	}
	return func() (T, error) {
		var lastErr error
		for attempt := 1; attempt <= attempts; attempt++ {
			val, err := Safety(fn)
			if err == nil {
				return val, nil
			}
			lastErr = err
			if attempt < attempts && interval > 0 {
				time.Sleep(time.Duration(attempt) * interval)
			}
		}
		var zero T
		return zero, lastErr
	}
}
