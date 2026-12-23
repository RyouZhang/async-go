package batch

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RyouZhang/async-go/v2"
)

type userTask struct {
	id    string
	merge string
	group string
	val   int
}

func (u *userTask) UniqueId() string { return u.id }
func (u *userTask) MergeBy() string  { return u.merge }
func (u *userTask) GroupBy() string  { return u.group }

func TestBatchExecAndSingleExec(t *testing.T) {
	if _, err := New[*userTask, int](nil, nil); !errors.Is(err, ErrInvalidHandler) {
		t.Fatalf("nil handler = %v, want ErrInvalidHandler", err)
	}

	g, err := New(func(tasks ...*userTask) (map[string]int, error) {
		out := make(map[string]int, len(tasks))
		for _, item := range tasks {
			out[item.UniqueId()] = item.val * 2
		}
		return out, nil
	}, DefaultOption().BatchSize(4).MaxWorker(2).TimeRange(10*time.Millisecond))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer g.Stop()

	val, err := g.Exec(&userTask{id: "t1", val: 21})
	if err != nil || val != 42 {
		t.Fatalf("Exec = (%d, %v), want (42, nil)", val, err)
	}

	if res := g.BatchExec(); len(res) != 0 {
		t.Fatalf("BatchExec(empty) = %v, want empty map", res)
	}

	res := g.BatchExec(
		&userTask{id: "b1", val: 1},
		&userTask{id: "b2", val: 2},
		&userTask{id: "b3", val: 3},
	)
	if len(res) != 3 {
		t.Fatalf("BatchExec len = %d, want 3", len(res))
	}
	for i, id := range []string{"b1", "b2", "b3"} {
		r := res[id]
		if r.Err != nil || r.Val != (i+1)*2 {
			t.Fatalf("res[%s] = %+v, want %d", id, r, (i+1)*2)
		}
	}
}

func TestBatchMergeAndDynamicGrouping(t *testing.T) {
	var (
		totalItems atomic.Int32
		gate       = make(chan struct{})
		firstHit   = make(chan struct{}, 1)
	)

	g, err := New(func(tasks ...*userTask) (map[string]string, error) {
		totalItems.Add(int32(len(tasks)))
		grp := tasks[0].group
		for _, item := range tasks {
			if item.group != grp {
				return nil, fmt.Errorf("mixed groups in one batch: %s vs %s", grp, item.group)
			}
		}
		select {
		case firstHit <- struct{}{}:
		default:
		}
		<-gate
		out := make(map[string]string, len(tasks))
		for _, item := range tasks {
			out[item.UniqueId()] = item.group + ":" + item.merge
		}
		return out, nil
	}, DefaultOption().BatchSize(4).MaxWorker(4).TimeRange(15*time.Millisecond).Priority(async.HighPriority))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer g.Stop()

	const n = 10
	var wg sync.WaitGroup
	results := make([]string, n)
	errs := make([]error, n)

	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = g.Exec(&userTask{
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

	for i := range n {
		if errs[i] != nil || results[i] != "shard-a:u1" {
			t.Fatalf("caller %d = (%q, %v)", i, results[i], errs[i])
		}
	}
	if got := totalItems.Load(); got != 1 {
		t.Fatalf("merged underlying items = %d, want 1", got)
	}
}

func TestBatchNonIdempotentWithoutMerge(t *testing.T) {
	var executed atomic.Int32

	g, err := New(func(tasks ...*userTask) (map[string]int, error) {
		executed.Add(int32(len(tasks)))
		out := make(map[string]int, len(tasks))
		for _, item := range tasks {
			out[item.UniqueId()] = item.val
		}
		return out, nil
	}, DefaultOption().BatchSize(4).MaxWorker(2).TimeRange(10*time.Millisecond))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer g.Stop()

	res := g.BatchExec(
		&userTask{id: "w1", group: "shard-0", val: 10},
		&userTask{id: "w2", group: "shard-0", val: 20},
		&userTask{id: "w3", group: "shard-0", val: 30},
	)
	if executed.Load() != 3 {
		t.Fatalf("non-merge writes executed = %d, want 3", executed.Load())
	}
	if res["w1"].Val != 10 || res["w2"].Val != 20 || res["w3"].Val != 30 {
		t.Fatalf("unexpected results: %+v", res)
	}
}

func TestBatchPanicSameIDAndGracefulStopRace(t *testing.T) {
	gPanic, err := New(func(tasks ...*userTask) (map[string]int, error) {
		panic("batch-handler-boom")
	}, DefaultOption().BatchSize(1).MaxWorker(2))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	_, err = gPanic.Exec(&userTask{id: "p1"})
	if err == nil || err.Error() != "batch-handler-boom" {
		t.Fatalf("panic Exec = %v, want 'batch-handler-boom'", err)
	}
	gPanic.Stop()

	// Two non-merged tasks with the same UniqueId in the same GroupBy partition
	// must split into separate batches so handler never sees colliding IDs.
	var batchCount atomic.Int32
	gSameID, err := New(func(tasks ...*userTask) (map[string]int, error) {
		batchCount.Add(1)
		seen := make(map[string]struct{}, len(tasks))
		out := make(map[string]int, len(tasks))
		for _, item := range tasks {
			if _, dup := seen[item.UniqueId()]; dup {
				return nil, fmt.Errorf("duplicate id %s in single batch", item.UniqueId())
			}
			seen[item.UniqueId()] = struct{}{}
			out[item.UniqueId()] = item.val
		}
		return out, nil
	}, DefaultOption().BatchSize(4).MaxWorker(2).TimeRange(10*time.Millisecond))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	var sameWG sync.WaitGroup
	var v1, v2 int
	var e1, e2 error
	sameWG.Add(2)
	go func() {
		defer sameWG.Done()
		v1, e1 = gSameID.Exec(&userTask{id: "same", group: "g1", val: 1})
	}()
	go func() {
		defer sameWG.Done()
		v2, e2 = gSameID.Exec(&userTask{id: "same", group: "g1", val: 2})
	}()
	sameWG.Wait()
	gSameID.Stop()
	if e1 != nil || e2 != nil || v1 != 1 || v2 != 2 {
		t.Fatalf("same-id Execs = (%d,%v) (%d,%v), want (1,nil) (2,nil)", v1, e1, v2, e2)
	}
	if batchCount.Load() != 2 {
		t.Fatalf("same-id batch count = %d, want 2", batchCount.Load())
	}

	for range 30 {
		g, err := New(func(tasks ...*userTask) (map[string]string, error) {
			time.Sleep(time.Millisecond)
			out := make(map[string]string, len(tasks))
			for _, item := range tasks {
				out[item.UniqueId()] = item.UniqueId()
			}
			return out, nil
		}, DefaultOption().BatchSize(4).MaxWorker(4).TimeRange(5*time.Millisecond))
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		var wg sync.WaitGroup
		for worker := range 8 {
			wg.Add(1)
			go func(wid int) {
				defer wg.Done()
				for j := range 15 {
					id := fmt.Sprintf("w%d-j%d", wid, j)
					val, err := g.Exec(&userTask{
						id:    id,
						group: fmt.Sprintf("g%d", j%2),
					})
					if err != nil {
						if !errors.Is(err, ErrGroupStopped) {
							t.Errorf("unexpected error: %v", err)
						}
						continue
					}
					if val != id {
						t.Errorf("got %q, want %q", val, id)
					}
				}
			}(worker)
		}

		time.Sleep(2 * time.Millisecond)
		g.Stop()
		wg.Wait()

		if _, err := g.Exec(&userTask{id: "after"}); !errors.Is(err, ErrGroupStopped) {
			t.Fatalf("Exec after Stop = %v, want ErrGroupStopped", err)
		}
	}
}

func TestBatchAsyncExecAndUpdate(t *testing.T) {
	var executed atomic.Int32
	done := make(chan struct{})

	g, err := New(func(tasks ...*userTask) (map[string]bool, error) {
		if executed.Add(int32(len(tasks))) >= 3 {
			select {
			case <-done:
			default:
				close(done)
			}
		}
		out := make(map[string]bool, len(tasks))
		for _, item := range tasks {
			out[item.UniqueId()] = true
		}
		return out, nil
	}, DefaultOption().BatchSize(2).MaxWorker(2).TimeRange(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer g.Stop()

	if err := g.AsyncExec(&userTask{id: "a1"}, &userTask{id: "a2"}, &userTask{id: "a3"}); err != nil {
		t.Fatalf("AsyncExec failed: %v", err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("AsyncExec did not finish")
	}

	g.Update(DefaultOption().BatchSize(16).MaxWorker(4).TimeRange(20 * time.Millisecond).Priority(async.HighPriority))
}
