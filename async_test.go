package async

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSafetyAndConcurrentPanicHandler(t *testing.T) {
	defer SetPanicHandler(nil)

	var count atomic.Int32
	SetPanicHandler(func(any) { count.Add(1) })

	val, err := Safety(func() (int, error) { return 42, nil })
	if err != nil || val != 42 {
		t.Fatalf("Safety normal = (%d, %v), want (42, nil)", val, err)
	}

	sentinel := errors.New("panic-err")
	_, err = Safety(func() (int, error) { panic(sentinel) })
	if !errors.Is(err, sentinel) {
		t.Fatalf("Safety error panic = %v, want %v", err, sentinel)
	}

	_, err = Safety(func() (int, error) { panic(12345) })
	if err == nil || err.Error() != "12345" || count.Load() != 2 {
		t.Fatalf("Safety non-error panic = (%v, count=%d)", err, count.Load())
	}

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(2)
		go func() { defer wg.Done(); SetPanicHandler(func(any) {}) }()
		go func() { defer wg.Done(); _, _ = Safety(func() (int, error) { panic("race") }) }()
	}
	wg.Wait()
}

func TestCmdRun(t *testing.T) {
	if _, err := New[int]().Run(); !errors.Is(err, ErrEmpty) {
		t.Fatalf("Run(empty) = %v, want ErrEmpty", err)
	}

	val, err := New(func() (int, error) { return 123, nil }).Run()
	if err != nil || val != 123 {
		t.Fatalf("Run = (%d, %v), want (123, nil)", val, err)
	}

	_, err = New(func() (int, error) { panic("run-boom") }).Run()
	if err == nil || err.Error() != "run-boom" {
		t.Fatalf("Run panic = %v, want 'run-boom'", err)
	}

	_, err = New(WithTimeout(func() (int, error) {
		time.Sleep(100 * time.Millisecond)
		return 1, nil
	}, 20*time.Millisecond)).Run()
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("Run WithTimeout = %v, want ErrTimeout", err)
	}
}

func TestCmdAll(t *testing.T) {
	if res, err := New[int]().All(); !errors.Is(err, ErrEmpty) || res != nil {
		t.Fatalf("All(empty) = (%v, %v), want (nil, ErrEmpty)", res, err)
	}

	res, err := New(
		func() (int, error) { time.Sleep(15 * time.Millisecond); return 10, nil },
		func() (int, error) { return 20, nil },
		func() (int, error) { return 30, nil },
	).Priority(HighPriority).All()
	if err != nil || len(res) != 3 || res[0] != 10 || res[1] != 20 || res[2] != 30 {
		t.Fatalf("All succeed = (%v, %v), want ([10 20 30], nil)", res, err)
	}

	failErr := errors.New("boom")
	for iter := range 500 {
		vals, err := New(
			func() (int, error) { return 1, nil },
			func() (int, error) { return 0, failErr },
			func() (int, error) { return 3, nil },
		).All()
		if !errors.Is(err, failErr) || vals != nil {
			t.Fatalf("iter %d: All fail-fast = (%v, %v), want (nil, %v)", iter, vals, err, failErr)
		}
	}

	vals, err := New(
		func() (int, error) { return 1, nil },
		func() (int, error) { panic("all-boom") },
	).All()
	if vals != nil || err == nil || err.Error() != "all-boom" {
		t.Fatalf("All panic = (%v, %v), want (nil, 'all-boom')", vals, err)
	}

	vals, err = WithTimeout(func() ([]int, error) {
		return New(
			func() (int, error) { return 1, nil },
			func() (int, error) { time.Sleep(120 * time.Millisecond); return 2, nil },
		).All()
	}, 25*time.Millisecond)()
	if vals != nil || !errors.Is(err, ErrTimeout) {
		t.Fatalf("All WithTimeout = (%v, %v), want (nil, ErrTimeout)", vals, err)
	}
}

func TestCmdAny(t *testing.T) {
	if _, err := New[int]().Any(); !errors.Is(err, ErrEmpty) {
		t.Fatalf("Any(empty) = %v, want ErrEmpty", err)
	}

	e0, e2 := errors.New("e0"), errors.New("e2")
	_, err := New(
		func() (int, error) { return 0, e0 },
		func() (int, error) { panic("p1") },
		func() (int, error) { return 0, e2 },
	).Any()
	if !errors.Is(err, e0) || !errors.Is(err, e2) {
		t.Fatalf("Any all fail = %v, want joined containing e0 and e2", err)
	}

	for iter := range 500 {
		val, err := New(
			func() (*int, error) { return nil, errors.New("e1") },
			func() (*int, error) { return nil, nil },
			func() (*int, error) { return nil, errors.New("e3") },
		).Any()
		if err != nil || val != nil {
			t.Fatalf("iter %d: Any nil result = (%v, %v), want (nil, nil)", iter, val, err)
		}
	}

	val, err := New(
		func() (string, error) { time.Sleep(100 * time.Millisecond); return "slow", nil },
		func() (string, error) { return "fast", nil },
	).Priority(HighPriority).Any()
	if err != nil || val != "fast" {
		t.Fatalf("Any fast = (%q, %v), want ('fast', nil)", val, err)
	}

	_, err = WithTimeout(func() (int, error) {
		return New(
			func() (int, error) { time.Sleep(120 * time.Millisecond); return 1, nil },
			func() (int, error) { time.Sleep(120 * time.Millisecond); return 2, nil },
		).Any()
	}, 25*time.Millisecond)()
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("Any WithTimeout = %v, want ErrTimeout", err)
	}
}

func TestCmdParallelAndUtils(t *testing.T) {
	if res := New[int]().Parallel(4); len(res) != 0 {
		t.Fatalf("Parallel(empty) = %v, want []", res)
	}

	var current, maxSeen atomic.Int32
	methods := make([]func() (int, error), 20)
	for i := range methods {
		idx := i
		methods[i] = func() (int, error) {
			c := current.Add(1)
			for {
				prev := maxSeen.Load()
				if c <= prev || maxSeen.CompareAndSwap(prev, c) {
					break
				}
			}
			time.Sleep(2 * time.Millisecond)
			current.Add(-1)
			return idx * 2, nil
		}
	}
	res := New(methods...).Parallel(3)
	if maxSeen.Load() > 3 {
		t.Fatalf("Parallel max concurrency = %d, exceeded 3", maxSeen.Load())
	}
	for i, r := range res {
		if r.Err != nil || r.Val != i*2 {
			t.Fatalf("res[%d] = %+v, want %d", i, r, i*2)
		}
	}

	e1 := errors.New("e1")
	res = New(
		func() (int, error) { time.Sleep(10 * time.Millisecond); return 10, nil },
		func() (int, error) { return 0, e1 },
		func() (int, error) { panic("p2") },
		func() (int, error) { return 40, nil },
	).Priority(HighPriority).Parallel(0)
	if len(res) != 4 || res[0] != (Result[int]{Val: 10}) || !errors.Is(res[1].Err, e1) ||
		res[2].Err == nil || res[2].Err.Error() != "p2" || res[3] != (Result[int]{Val: 40}) {
		t.Fatalf("Parallel mixed = %+v", res)
	}

	res = New(
		WithTimeout(func() (int, error) { return 1, nil }, 50*time.Millisecond),
		WithTimeout(func() (int, error) { time.Sleep(120 * time.Millisecond); return 2, nil }, 20*time.Millisecond),
	).Parallel(2)
	if res[0] != (Result[int]{Val: 1}) || !errors.Is(res[1].Err, ErrTimeout) {
		t.Fatalf("Parallel WithTimeout = %+v", res)
	}

	var attempts atomic.Int32
	val, err := New(WithRetry(func() (int, error) {
		if attempts.Add(1) < 3 {
			return 0, errors.New("temp")
		}
		return 99, nil
	}, 3, 5*time.Millisecond)).Run()
	if err != nil || val != 99 || attempts.Load() != 3 {
		t.Fatalf("WithRetry succeed = (%d, %v, attempts=%d)", val, err, attempts.Load())
	}
}
