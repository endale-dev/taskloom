# taskloom

A small in-memory job queue for Go. It runs jobs with a fixed number of workers and a bounded queue.

## Install

```sh
go get github.com/endale-dev/taskloom
```

Requires Go 1.22 or newer. No external dependencies.

## Use

```go
package main

import (
	"context"
	"fmt"

	"github.com/endale-dev/taskloom"
)

func main() {
	p, err := taskloom.New(taskloom.Config{Workers: 2, Capacity: 16})
	if err != nil {
		panic(err)
	}
	if err := p.Start(); err != nil {
		panic(err)
	}

	if err := p.Go(func(ctx context.Context) error {
		fmt.Println("hello")
		return nil
	}); err != nil {
		panic(err)
	}
	if err := p.Shutdown(context.Background()); err != nil {
		panic(err)
	}
}
```

Run the full example with `go run ./examples/basic`.

## API

- `Submit(Job)` and `Go(func(context.Context) error)` enqueue without blocking. They return `ErrQueueFull` when the queue is full.
- `SubmitWait(ctx, Job)` and `GoWait(ctx, func(context.Context) error)` wait for queue space, cancellation, or shutdown.
- `Wait(ctx)` waits until currently pending work finishes. New submissions can begin after it returns.
- `Shutdown(ctx)` stops new submissions and drains the queue. If its context expires, it cancels running jobs and drops work still in the queue. It waits for running jobs to return.
- `Close()` drains work without a deadline. It is safe to defer before `Start`.
- `Stats()` returns counters and an approximate live snapshot of queued and running jobs.

`Workers` defaults to `runtime.NumCPU()` and `Capacity` defaults to 64 when set to zero or less. `JobTimeout` is optional; a negative value makes `New` return `ErrInvalidConfig`. `StartContext` derives job contexts from a parent context. Cancelling that context cancels running jobs but does not close the processor.

Job errors and panics increment `Failed` and are passed to the optional `ErrorHandler`. The handler runs on a worker, so it should return promptly and must not wait on the same processor. Jobs should honor context cancellation, especially when using a shutdown deadline.

Accepted jobs live only in memory. There is no persistence, retry, or scheduling.

## Check

```sh
go test ./...
go test -race ./...
```

MIT licensed. See [LICENSE](LICENSE).
