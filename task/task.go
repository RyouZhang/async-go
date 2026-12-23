package task

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

var (
	ErrGroupStopped = errors.New("task: group stopped")

	taskGroupDic map[string]*taskGroup
	taskGroupMux sync.RWMutex
)

func init() {
	taskGroupDic = make(map[string]*taskGroup)
}

type Task interface {
	UniqueId() string //must unique id
}
type MergeTask interface {
	MergeBy() string
}
type GroupTask interface {
	GroupBy() string
}

type Option struct {
	maxWorker int
	batchSize int
	timeRange int //ms
}

func DefaultOption() *Option {
	return &Option{maxWorker: 8, batchSize: 32, timeRange: 10}
}

func (opt *Option) WithMaxWorker(max int) *Option {
	opt.maxWorker = max
	return opt
}

func (opt *Option) WithBatchSize(batchSize int) *Option {
	opt.batchSize = batchSize
	return opt
}

// ms
func (opt *Option) WithTimeRange(timeRange int) *Option {
	opt.timeRange = timeRange
	return opt
}

func RegisterTaskGroup(taskGroup string, method func(...Task) (map[string]any, error), opt *Option) {
	def := DefaultOption()
	batchSize, maxWorker, timeRange := def.batchSize, def.maxWorker, def.timeRange
	if opt != nil {
		if opt.batchSize > 0 {
			batchSize = opt.batchSize
		}
		if opt.maxWorker > 0 {
			maxWorker = opt.maxWorker
		}
		if opt.timeRange > 0 {
			timeRange = opt.timeRange
		}
	}

	taskGroupMux.Lock()
	defer taskGroupMux.Unlock()

	if _, exists := taskGroupDic[taskGroup]; exists {
		panic(fmt.Sprintf("task: duplicate task group %q", taskGroup))
	}
	taskGroupDic[taskGroup] = newTaskGroup(taskGroup, batchSize, maxWorker, timeRange, method)
}

func UpdateTaskGroup(taskGroup string, opt *Option) error {
	if opt == nil {
		return nil
	}
	taskGroupMux.RLock()
	t, ok := taskGroupDic[taskGroup]
	taskGroupMux.RUnlock()
	if !ok {
		return fmt.Errorf("invalid task group:%s", taskGroup)
	}
	t.update(opt)
	return nil
}

func StopTaskGroup() {
	taskGroupMux.RLock()
	groups := make([]*taskGroup, 0, len(taskGroupDic))
	for _, tg := range taskGroupDic {
		groups = append(groups, tg)
	}
	taskGroupMux.RUnlock()

	for _, tg := range groups {
		tg.Stop()
	}
}

func Exec(ctx context.Context, taskGroup string, in Task) (any, error) {
	taskGroupMux.RLock()
	tg, ok := taskGroupDic[taskGroup]
	taskGroupMux.RUnlock()

	if !ok {
		return nil, fmt.Errorf("invalid task group %s", taskGroup)
	}
	if in == nil {
		return nil, errors.New("task: nil task")
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	items, err := tg.enqueue(in)
	if err != nil {
		return nil, err
	}

	it := items[0]
	if ctx != nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-it.done:
		}
	} else {
		<-it.done
	}
	if it.err != nil {
		return nil, it.err
	}
	return it.val, nil
}

func BatchExec(ctx context.Context, taskGroup string, in ...Task) map[string]any {
	taskGroupMux.RLock()
	tg, ok := taskGroupDic[taskGroup]
	taskGroupMux.RUnlock()

	if !ok {
		return nil
	}

	out := make(map[string]any, len(in))
	if len(in) == 0 {
		return out
	}

	valid := filterValidTasks(in)
	if len(valid) == 0 {
		return out
	}

	if ctx != nil && ctx.Err() != nil {
		ctxErr := ctx.Err()
		for _, t := range valid {
			out[t.UniqueId()] = ctxErr
		}
		return out
	}

	items, err := tg.enqueue(valid...)
	if err != nil {
		for _, t := range valid {
			out[t.UniqueId()] = err
		}
		return out
	}

	for i, it := range items {
		if ctx != nil {
			select {
			case <-ctx.Done():
				out[valid[i].UniqueId()] = ctx.Err()
				continue
			case <-it.done:
			}
		} else {
			<-it.done
		}
		if it.err != nil {
			out[valid[i].UniqueId()] = it.err
		} else {
			out[valid[i].UniqueId()] = it.val
		}
	}
	return out
}

func AsyncExec(ctx context.Context, taskGroup string, in ...Task) {
	taskGroupMux.RLock()
	tg, ok := taskGroupDic[taskGroup]
	taskGroupMux.RUnlock()

	if !ok || len(in) == 0 {
		return
	}
	if ctx != nil && ctx.Err() != nil {
		return
	}

	valid := filterValidTasks(in)
	if len(valid) == 0 {
		return
	}
	_, _ = tg.enqueue(valid...)
}

func filterValidTasks(in []Task) []Task {
	hasNil := false
	for _, t := range in {
		if t == nil {
			hasNil = true
			break
		}
	}
	if !hasNil {
		return in
	}
	valid := make([]Task, 0, len(in))
	for _, t := range in {
		if t != nil {
			valid = append(valid, t)
		}
	}
	return valid
}
