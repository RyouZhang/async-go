package async

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCmdMergeDeduplication(t *testing.T) {
	if _, err := New[string]().Merge("empty"); !errors.Is(err, ErrEmpty) {
		t.Fatalf("Merge(empty) = %v, want ErrEmpty", err)
	}

	var calls atomic.Int32
	gate := make(chan struct{})
	const callers = 64

	var wg sync.WaitGroup
	results := make([]string, callers)
	errs := make([]error, callers)

	for i := range callers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = New(func() (string, error) {
				calls.Add(1)
				<-gate
				return "shared-value", nil
			}).Priority(HighPriority).Merge("hot-key")
		}(i)
	}

	time.Sleep(20 * time.Millisecond)
	close(gate)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("underlying calls = %d, want 1", got)
	}
	for i := range callers {
		if errs[i] != nil || results[i] != "shared-value" {
			t.Fatalf("caller %d = (%q, %v), want ('shared-value', nil)", i, results[i], errs[i])
		}
	}
}

func TestCmdMergeTypeIsolationAndNilResult(t *testing.T) {
	gate := make(chan struct{})
	var wg sync.WaitGroup
	var (
		intVal int
		intErr error
		strVal string
		strErr error
	)

	// Same raw key "123" across different return types int vs string must not collide.
	wg.Add(2)
	go func() {
		defer wg.Done()
		intVal, intErr = New(func() (int, error) {
			<-gate
			return 123, nil
		}).Merge("123")
	}()
	go func() {
		defer wg.Done()
		strVal, strErr = New(func() (string, error) {
			<-gate
			return "hello-123", nil
		}).Merge("123")
	}()

	time.Sleep(15 * time.Millisecond)
	close(gate)
	wg.Wait()

	if intErr != nil || intVal != 123 {
		t.Fatalf("int Merge = (%d, %v), want (123, nil)", intVal, intErr)
	}
	if strErr != nil || strVal != "hello-123" {
		t.Fatalf("string Merge = (%q, %v), want ('hello-123', nil)", strVal, strErr)
	}

	// Valid nil pointer return must not panic on type assertion.
	ptr, err := New(func() (*int, error) {
		return nil, nil
	}).Merge("nil-ptr")
	if err != nil || ptr != nil {
		t.Fatalf("nil ptr Merge = (%v, %v), want (nil, nil)", ptr, err)
	}
}

func TestCmdMergePanicRecovery(t *testing.T) {
	_, err := New(func() (int, error) {
		panic("merge-boom")
	}).Merge("panic-key")
	if err == nil || err.Error() != "merge-boom" {
		t.Fatalf("panic Merge err = %v, want 'merge-boom'", err)
	}

	// Key must be cleaned up after panic and reusable.
	val, err := New(func() (int, error) {
		return 100, nil
	}).Merge("panic-key")
	if err != nil || val != 100 {
		t.Fatalf("post-panic Merge = (%d, %v), want (100, nil)", val, err)
	}
}
