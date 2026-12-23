package async

import (
	"reflect"
	"runtime"
	"sync"
)

type mergeKey struct {
	typ reflect.Type
	key string
}

type mergeCall struct {
	done chan struct{}
	val  any
	err  error
}

type mergeShard struct {
	mu    sync.Mutex
	calls map[mergeKey]*mergeCall
}

type mergeTable struct {
	shards     []*mergeShard
	shardCount uint32
}

var (
	mergeOnce   sync.Once
	globalMerge *mergeTable
)

func getMerge() *mergeTable {
	mergeOnce.Do(func() {
		n := uint32(max(runtime.GOMAXPROCS(0)*8, 1))
		shards := make([]*mergeShard, n)
		for i := range shards {
			shards[i] = &mergeShard{calls: make(map[mergeKey]*mergeCall)}
		}
		globalMerge = &mergeTable{shards: shards, shardCount: n}
	})
	return globalMerge
}

func (m *mergeTable) shard(key string) *mergeShard {
	h := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return m.shards[h%m.shardCount]
}

func (m *mergeTable) exec(priority int, k mergeKey, method func() (any, error)) (any, error) {
	s := m.shard(k.key)
	s.mu.Lock()
	if c, ok := s.calls[k]; ok {
		s.mu.Unlock()
		<-c.done
		return c.val, c.err
	}

	c := &mergeCall{done: make(chan struct{})}
	s.calls[k] = c
	s.mu.Unlock()

	onFinish := func(val any, err error) {
		c.val = val
		c.err = err
		s.mu.Lock()
		if s.calls[k] == c {
			delete(s.calls, k)
		}
		s.mu.Unlock()
		close(c.done)
	}

	if err := getPool().submit(&poolJob{
		priority: priority,
		method: func() {
			val, err := method()
			onFinish(val, err)
		},
		onError: func(err error) {
			onFinish(nil, err)
		},
	}); err != nil {
		onFinish(nil, err)
		return nil, err
	}

	<-c.done
	return c.val, c.err
}
