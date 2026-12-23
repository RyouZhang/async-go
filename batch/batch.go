package batch

import (
	"errors"
	"time"

	"github.com/RyouZhang/async-go/v2"
)

var (
	ErrInvalidHandler = errors.New("batch: handler must not be nil")
	ErrGroupStopped   = errors.New("batch: group stopped")
)

// Task is the required interface for all scheduled items.
type Task interface {
	UniqueId() string
}

// MergeTask is an optional interface for idempotent deduplication.
// In-flight tasks sharing a non-empty MergeBy key coalesce into a single execution.
type MergeTask interface {
	MergeBy() string
}

// GroupTask is an optional interface for dynamic partition batching.
// Tasks sharing a non-empty GroupBy key are batched up to batchSize or timeRange.
type GroupTask interface {
	GroupBy() string
}

// Handler processes a batch of typed tasks and returns results keyed by UniqueId().
type Handler[T Task, R any] func(tasks ...T) (map[string]R, error)

// Option configures batching, worker concurrency, flush window, and global pool priority.
type Option struct {
	batchSize int
	maxWorker int
	timeRange time.Duration
	priority  int
}

// DefaultOption returns defaults: batchSize=32, maxWorker=8, timeRange=10ms, priority=LowPriority.
func DefaultOption() *Option {
	return &Option{
		batchSize: 32,
		maxWorker: 8,
		timeRange: 10 * time.Millisecond,
		priority:  async.LowPriority,
	}
}

func (opt *Option) BatchSize(n int) *Option {
	if n > 0 {
		opt.batchSize = n
	}
	return opt
}

func (opt *Option) MaxWorker(n int) *Option {
	if n > 0 {
		opt.maxWorker = n
	}
	return opt
}

func (opt *Option) TimeRange(d time.Duration) *Option {
	if d > 0 {
		opt.timeRange = d
	}
	return opt
}

func (opt *Option) Priority(p int) *Option {
	switch {
	case p < async.LowPriority:
		opt.priority = async.LowPriority
	case p > async.HighPriority:
		opt.priority = async.HighPriority
	default:
		opt.priority = p
	}
	return opt
}

func normalizeOption(opt *Option) Option {
	def := DefaultOption()
	if opt == nil {
		return *def
	}
	res := *opt
	if res.batchSize <= 0 {
		res.batchSize = def.batchSize
	}
	if res.maxWorker <= 0 {
		res.maxWorker = def.maxWorker
	}
	if res.timeRange <= 0 {
		res.timeRange = def.timeRange
	}
	if res.priority != async.HighPriority && res.priority != async.LowPriority {
		res.priority = def.priority
	}
	return res
}

// New creates and starts a typed batch Group sharing async's global worker pool.
func New[T Task, R any](handler Handler[T, R], opt *Option) (*Group[T, R], error) {
	if handler == nil {
		return nil, ErrInvalidHandler
	}
	return newGroup(handler, normalizeOption(opt)), nil
}
