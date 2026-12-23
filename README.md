# async-go v2

A lightweight, zero-dependency Go library for asynchronous concurrency patterns: typed `Cmd[T]` orchestration (`Run`, `Merge`, `All`, `Any`, `Parallel`), composable wrappers (`Safety`, `WithTimeout`, `WithRetry`), an internalized global priority pool, and micro-batching with idempotent merging & dynamic grouping (`batch/`).

## Installation

```bash
go get github.com/RyouZhang/async-go/v2
```

## Architecture

```text
async-go/ (package async)
├── pool.go       # Internal global priority pool (LowPriority / HighPriority)
├── merge.go      # Internal sharded merge table (GOMAXPROCS*8, type-isolated)
├── utils.go      # SetPanicHandler, Safety, WithTimeout, WithRetry
├── async.go      # Cmd[T]: Run, Merge, All, Any, Parallel
└── batch/        # Idempotent merge + dynamic GroupBy + count/time micro-batching
    ├── batch.go
    └── group.go
```

## Global Pool Configuration (`pool.go`)

All `Cmd[T]` primitives and `batch.Group` executions share an internal global worker pool with two priorities (`async.LowPriority` / `async.HighPriority`). Configuration is optional (defaults to `max(runtime.GOMAXPROCS(0)*256, 1024)` workers) and should be set at startup before first use:

```go
async.SetPoolOption(async.DefaultOption().SetMaxWorkers(512))
```

## Core Primitives (`async.go`)

```go
// Run: execute a single task asynchronously
val, err := async.New(fetchUser).Priority(async.HighPriority).Run()

// Merge: deduplicate concurrent calls sharing the same key & return type
user, err := async.New(func() (User, error) {
    return fetchUserFromDB("123")
}).Priority(async.HighPriority).Merge("user:123")

// All: all must succeed; fails fast on first error and skips queued siblings
vals, err := async.New(taskA, taskB, taskC).All()

// Any: first success wins and skips queued siblings; returns errors.Join if all fail
first, err := async.New(primary, replica).Any()

// Parallel: run all with sliding-window concurrency limit and collect []async.Result[T]
results := async.New(t1, t2, t3, t4).Parallel(2)
```

## Utilities (`utils.go`)

```go
// Global panic callback
async.SetPanicHandler(func(err any) {
    log.Println("recovered:", err)
})

// Synchronous panic-safe wrapper
val, err := async.Safety(func() (int, error) {
    return compute()
})

// Composable timeout & retry wrappers (safe inside Run/All/Any/Parallel/Merge)
res, err := async.New(
    async.WithRetry(async.WithTimeout(fetchUser, 500*time.Millisecond), 3, 100*time.Millisecond),
).Run()

results := async.New(
    async.WithTimeout(fn1, time.Second),
    async.WithTimeout(fn2, time.Second),
).Parallel(4)
```

## Micro-Batching (`batch/` sub-package)

Supports **idempotent merging** (`MergeTask`), **dynamic partition grouping** (`GroupTask`), **count/time window flushing** (`BatchSize` / `TimeRange`), and **bounded worker concurrency** (`MaxWorker`) backed by `async`'s shared global pool — with zero idle goroutines or timers.

| Interface | Method | Description |
|-----------|--------|-------------|
| `Task` | `UniqueId() string` | **Required.** Task identifier used to map handler results (`map[string]R`). |
| `MergeTask` | `MergeBy() string` | Optional. In-flight tasks sharing a non-empty key coalesce into one execution. |
| `GroupTask` | `GroupBy() string` | Optional. Tasks sharing a non-empty key are batched up to `BatchSize` or `TimeRange`. |

Defaults (`batch.DefaultOption()`): `BatchSize=32`, `MaxWorker=8`, `TimeRange=10ms`, `Priority=async.LowPriority`.

```go
import (
    "github.com/RyouZhang/async-go/v2"
    "github.com/RyouZhang/async-go/v2/batch"
)

g, err := batch.New(func(tasks ...*UserTask) (map[string]User, error) {
    return batchFetchUsers(tasks)
}, batch.DefaultOption().
    BatchSize(64).
    MaxWorker(4).
    TimeRange(10*time.Millisecond).
    Priority(async.HighPriority))
if err != nil {
    panic(err)
}
defer g.Stop() // stops accepting new tasks, flushes queued batches, and waits for completion

user, err := g.Exec(task1)
results   := g.BatchExec(task1, task2, task3) // map[string]async.Result[User]
_          = g.AsyncExec(task4)

// Update batching options at runtime
g.Update(batch.DefaultOption().BatchSize(128).MaxWorker(8))
```

## License

[MIT](LICENSE) — Copyright (c) 2017 Ryou Zhang
