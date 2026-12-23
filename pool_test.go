package async

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPoolBoundedConcurrency(t *testing.T) {
	pl := newPool(4)

	var (
		current atomic.Int32
		maxSeen atomic.Int32
		done    atomic.Int32
		wg      sync.WaitGroup
	)

	const total = 100
	wg.Add(total)
	for range total {
		if err := pl.submit(&poolJob{
			priority: LowPriority,
			method: func() {
				defer wg.Done()
				c := current.Add(1)
				for {
					prev := maxSeen.Load()
					if c <= prev || maxSeen.CompareAndSwap(prev, c) {
						break
					}
				}
				time.Sleep(2 * time.Millisecond)
				current.Add(-1)
				done.Add(1)
			},
		}); err != nil {
			t.Fatalf("submit failed: %v", err)
		}
	}
	wg.Wait()

	if done.Load() != total {
		t.Fatalf("completed = %d, want %d", done.Load(), total)
	}
	if maxSeen.Load() > 4 {
		t.Fatalf("max concurrency = %d, exceeded cap 4", maxSeen.Load())
	}

	deadline := time.Now().Add(time.Second)
	for pl.workerNum.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := pl.workerNum.Load(); got != 0 {
		t.Fatalf("workerNum after drain = %d, want 0", got)
	}
}

func TestPoolPriorityOrder(t *testing.T) {
	pl := newPool(1)

	block := make(chan struct{})
	started := make(chan struct{})
	if err := pl.submit(&poolJob{
		priority: LowPriority,
		method: func() {
			close(started)
			<-block
		},
	}); err != nil {
		t.Fatalf("initial submit failed: %v", err)
	}
	<-started

	var (
		mu    sync.Mutex
		order []string
		wg    sync.WaitGroup
	)
	enqueue := func(prio int, label string) {
		wg.Add(1)
		if err := pl.submit(&poolJob{
			priority: prio,
			method: func() {
				defer wg.Done()
				mu.Lock()
				order = append(order, label)
				mu.Unlock()
			},
		}); err != nil {
			t.Fatalf("submit %s failed: %v", label, err)
		}
	}

	enqueue(LowPriority, "low-1")
	enqueue(LowPriority, "low-2")
	enqueue(HighPriority, "high-1")
	enqueue(HighPriority, "high-2")

	close(block)
	wg.Wait()

	want := []string{"high-1", "high-2", "low-1", "low-2"}
	if len(order) != len(want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v, want %v", order, want)
		}
	}
}

func TestPoolAbortedJobsSkipped(t *testing.T) {
	pl := newPool(1)

	block := make(chan struct{})
	started := make(chan struct{})
	if err := pl.submit(&poolJob{
		priority: LowPriority,
		method: func() {
			close(started)
			<-block
		},
	}); err != nil {
		t.Fatalf("first submit failed: %v", err)
	}
	<-started

	var (
		aborted atomic.Bool
		ran     atomic.Int32
		skipped atomic.Int32
		wg      sync.WaitGroup
	)
	const n = 10
	wg.Add(n)
	for range n {
		if err := pl.submit(&poolJob{
			priority: LowPriority,
			isAbort:  &aborted,
			method: func() {
				defer wg.Done()
				ran.Add(1)
			},
			onError: func(error) {
				skipped.Add(1)
				wg.Done()
			},
		}); err != nil {
			t.Fatalf("submit failed: %v", err)
		}
	}

	aborted.Store(true)
	close(block)
	wg.Wait()

	if ran.Load() != 0 || skipped.Load() != n {
		t.Fatalf("ran=%d skipped=%d, want ran=0 skipped=%d", ran.Load(), skipped.Load(), n)
	}
}

func TestPoolNoLostWakeupRace(t *testing.T) {
	pl := newPool(1)

	const (
		goroutines = 16
		perG       = 50
		total      = goroutines * perG
	)
	var (
		done atomic.Int32
		wg   sync.WaitGroup
	)
	wg.Add(total)

	var submitWG sync.WaitGroup
	for g := range goroutines {
		submitWG.Add(1)
		go func(id int) {
			defer submitWG.Done()
			prio := LowPriority
			if id%2 == 0 {
				prio = HighPriority
			}
			for range perG {
				if err := pl.submit(&poolJob{
					priority: prio,
					method: func() {
						defer wg.Done()
						done.Add(1)
					},
				}); err != nil {
					t.Errorf("submit failed: %v", err)
				}
			}
		}(g)
	}

	submitWG.Wait()
	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()

	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatalf("lost wakeup detected: only %d/%d tasks completed", done.Load(), total)
	}
}

func TestPoolPanicRecoveryAndInvalidPriority(t *testing.T) {
	defer SetPanicHandler(nil)

	var recovered atomic.Int32
	SetPanicHandler(func(any) { recovered.Add(1) })

	pl := newPool(1)
	if err := pl.submit(&poolJob{priority: 99, method: func() {}}); err == nil {
		t.Fatal("expected error for invalid priority")
	}

	done := make(chan struct{})
	if err := pl.submit(&poolJob{
		priority: HighPriority,
		method:   func() { panic("pool-boom") },
	}); err != nil {
		t.Fatalf("submit panic job failed: %v", err)
	}
	if err := pl.submit(&poolJob{
		priority: LowPriority,
		method:   func() { close(done) },
	}); err != nil {
		t.Fatalf("submit follow-up job failed: %v", err)
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("pool stalled after panic")
	}
	if recovered.Load() != 1 {
		t.Fatalf("recovered = %d, want 1", recovered.Load())
	}
}
