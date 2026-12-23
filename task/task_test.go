package task

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type testTask struct {
	id    string
	merge string
	group string
	val   int
}

func (t *testTask) UniqueId() string { return t.id }
func (t *testTask) MergeBy() string  { return t.merge }
func (t *testTask) GroupBy() string  { return t.group }

func cleanupGroups(t *testing.T, names ...string) {
	t.Helper()
	t.Cleanup(func() {
		StopTaskGroup()
		taskGroupMux.Lock()
		for _, name := range names {
			delete(taskGroupDic, name)
		}
		taskGroupMux.Unlock()
	})
}

func TestTaskDuplicateRegisterPanics(t *testing.T) {
	const name = "test-dup-register"
	cleanupGroups(t, name)

	RegisterTaskGroup(name, func(tasks ...Task) (map[string]any, error) {
		return nil, nil
	}, nil)

	defer func() {
		if r := recover(); r == nil {
			t.Fatal("duplicate RegisterTaskGroup did not panic")
		}
	}()
	RegisterTaskGroup(name, func(tasks ...Task) (map[string]any, error) {
		return nil, nil
	}, nil)
}

func TestTaskExecBatchAndAsync(t *testing.T) {
	const name = "test-basic"
	cleanupGroups(t, name)
	RegisterTaskGroup(name, func(tasks ...Task) (map[string]any, error) {
		out := make(map[string]any, len(tasks))
		for _, item := range tasks {
			tt := item.(*testTask)
			out[tt.UniqueId()] = tt.val * 2
		}
		return out, nil
	}, DefaultOption().WithBatchSize(4).WithMaxWorker(2).WithTimeRange(10))

	val, err := Exec(context.Background(), name, &testTask{id: "t1", val: 21})
	if err != nil || val != 42 {
		t.Fatalf("Exec = (%v, %v), want (42, nil)", val, err)
	}

	// Empty BatchExec must not deadlock.
	if res := BatchExec(context.Background(), name); len(res) != 0 {
		t.Fatalf("BatchExec(empty) = %v, want empty map", res)
	}

	res := BatchExec(context.Background(), name,
		&testTask{id: "b1", val: 1},
		nil,
		&testTask{id: "b2", val: 2},
		&testTask{id: "b3", val: 3},
	)
	if len(res) != 3 || res["b1"] != 2 || res["b2"] != 4 || res["b3"] != 6 {
		t.Fatalf("BatchExec = %v", res)
	}

	// Empty AsyncExec must be a safe no-op.
	AsyncExec(context.Background(), name)
}

func TestTaskMergeAndDynamicGrouping(t *testing.T) {
	const name = "test-merge-group"
	cleanupGroups(t, name)
	var (
		totalItems atomic.Int32
		gate       = make(chan struct{})
		firstHit   = make(chan struct{}, 1)
	)

	RegisterTaskGroup(name, func(tasks ...Task) (map[string]any, error) {
		totalItems.Add(int32(len(tasks)))
		grp := tasks[0].(*testTask).group
		for _, item := range tasks {
			if item.(*testTask).group != grp {
				return nil, fmt.Errorf("mixed groups: %s vs %s", grp, item.(*testTask).group)
			}
		}
		select {
		case firstHit <- struct{}{}:
		default:
		}
		<-gate
		out := make(map[string]any, len(tasks))
		for _, item := range tasks {
			tt := item.(*testTask)
			out[tt.UniqueId()] = tt.group + ":" + tt.merge
		}
		return out, nil
	}, DefaultOption().WithBatchSize(4).WithMaxWorker(4).WithTimeRange(15))

	const n = 10
	var wg sync.WaitGroup
	vals := make([]any, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			vals[idx], errs[idx] = Exec(context.Background(), name, &testTask{
				id:    fmt.Sprintf("req-%d", idx),
				merge: "u1",
				group: "shard-a",
			})
		}(i)
	}

	<-firstHit
	time.Sleep(20 * time.Millisecond)
	close(gate)
	wg.Wait()

	for i := 0; i < n; i++ {
		if errs[i] != nil || vals[i] != "shard-a:u1" {
			t.Fatalf("caller %d = (%v, %v)", i, vals[i], errs[i])
		}
	}
	if got := totalItems.Load(); got != 1 {
		t.Fatalf("merged underlying items = %d, want 1", got)
	}
}

func TestTaskLeftoverWaitsForWindow(t *testing.T) {
	const name = "test-leftover"
	cleanupGroups(t, name)
	var (
		mu    sync.Mutex
		sizes []int
	)
	RegisterTaskGroup(name, func(tasks ...Task) (map[string]any, error) {
		mu.Lock()
		sizes = append(sizes, len(tasks))
		mu.Unlock()
		out := make(map[string]any, len(tasks))
		for _, item := range tasks {
			out[item.UniqueId()] = true
		}
		return out, nil
	}, DefaultOption().WithBatchSize(4).WithMaxWorker(4).WithTimeRange(25))

	// Enqueue 5 grouped items: first 4 fire immediately, 5th waits for 6th or window.
	res := BatchExec(context.Background(), name,
		&testTask{id: "1", group: "g"},
		&testTask{id: "2", group: "g"},
		&testTask{id: "3", group: "g"},
		&testTask{id: "4", group: "g"},
		&testTask{id: "5", group: "g"},
	)
	if len(res) != 5 {
		t.Fatalf("len(res) = %d, want 5", len(res))
	}
	mu.Lock()
	defer mu.Unlock()
	if len(sizes) != 2 || sizes[0]+sizes[1] != 5 {
		t.Fatalf("batch sizes = %v, want 2 batches summing to 5", sizes)
	}
}

func TestTaskPanicUpdateZeroOptsAndGracefulStopRace(t *testing.T) {
	const panicName = "test-panic"
	cleanupGroups(t, panicName)
	RegisterTaskGroup(panicName, func(tasks ...Task) (map[string]any, error) {
		panic("task-handler-boom")
	}, DefaultOption().WithBatchSize(0).WithMaxWorker(0).WithTimeRange(0))

	if _, err := Exec(context.Background(), panicName, &testTask{id: "p1"}); err == nil || err.Error() != "task-handler-boom" {
		t.Fatalf("panic Exec = %v, want 'task-handler-boom'", err)
	}
	if err := UpdateTaskGroup(panicName, DefaultOption().WithBatchSize(-1).WithMaxWorker(0).WithTimeRange(-5)); err != nil {
		t.Fatalf("UpdateTaskGroup failed: %v", err)
	}
	StopTaskGroup()
	// Calling StopTaskGroup twice must not panic.
	StopTaskGroup()

	// Concurrent Exec + Stop race across 30 rounds.
	for round := 0; round < 30; round++ {
		name := fmt.Sprintf("test-stop-race-%d", round)
		cleanupGroups(t, name)
		RegisterTaskGroup(name, func(tasks ...Task) (map[string]any, error) {
			time.Sleep(time.Millisecond)
			out := make(map[string]any, len(tasks))
			for _, item := range tasks {
				out[item.UniqueId()] = item.UniqueId()
			}
			return out, nil
		}, DefaultOption().WithBatchSize(4).WithMaxWorker(4).WithTimeRange(5))

		var wg sync.WaitGroup
		for w := 0; w < 8; w++ {
			wg.Add(1)
			go func(wid int) {
				defer wg.Done()
				for j := 0; j < 15; j++ {
					id := fmt.Sprintf("w%d-j%d", wid, j)
					val, err := Exec(context.Background(), name, &testTask{
						id:    id,
						group: fmt.Sprintf("g%d", j%2),
					})
					if err != nil {
						if !errors.Is(err, ErrGroupStopped) {
							t.Errorf("unexpected err: %v", err)
						}
						continue
					}
					if val != id {
						t.Errorf("got %v, want %q", val, id)
					}
				}
			}(w)
		}

		time.Sleep(2 * time.Millisecond)
		StopTaskGroup()
		wg.Wait()

		if _, err := Exec(context.Background(), name, &testTask{id: "after"}); !errors.Is(err, ErrGroupStopped) {
			t.Fatalf("Exec after stop = %v, want ErrGroupStopped", err)
		}
	}
}

func TestTaskContextCancellation(t *testing.T) {
	const name = "test-ctx"
	gate := make(chan struct{})
	cleanupGroups(t, name)
	RegisterTaskGroup(name, func(tasks ...Task) (map[string]any, error) {
		<-gate
		return map[string]any{tasks[0].UniqueId(): "done"}, nil
	}, DefaultOption().WithBatchSize(1).WithMaxWorker(2))
	defer close(gate)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()
	if _, err := Exec(ctx, name, &testTask{id: "c1"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Exec canceled = %v, want DeadlineExceeded", err)
	}
}
