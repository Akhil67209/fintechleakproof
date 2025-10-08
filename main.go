// fixed.go — fixed version using worker pool, context timeouts, db semaphore, graceful shutdown
package main

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"time"
)

type Message struct{ ID int }

type WorkerPool struct {
	jobs  chan Message
	wg    sync.WaitGroup
	dbSem chan struct{} // bound DB concurrency
	done   chan struct{}
}

func NewWorkerPool(workers, queueSize, dbConcurrency int) *WorkerPool {
	wp := &WorkerPool{
		jobs:  make(chan Message, queueSize),
		dbSem: make(chan struct{}, dbConcurrency),
		done:  make(chan struct{}), 
	}
	wp.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go wp.worker(i)
	}
	return wp
}

func (wp *WorkerPool) worker(id int) {
	defer wp.wg.Done()
	for m := range wp.jobs {
		// per-job timeout so long-running tasks don't hang forever
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		wp.process(ctx, m)
		cancel()
	}
}

func (wp *WorkerPool) process(ctx context.Context, m Message) {
	// quick check
	select {
	case <-ctx.Done():
		fmt.Println("[fixed] job canceled before start", m.ID)
		return
	default:
	}

	// Acquire DB semaphore (bounded DB concurrency)
	select {
	case wp.dbSem <- struct{}{}:
		// acquired
	case <-ctx.Done():
		fmt.Println("[fixed] db acquire canceled", m.ID)
		return
	}
	defer func() { <-wp.dbSem }()

	// Simulate DB call that respects ctx
	done := make(chan struct{})
	go func() {
		select {
		case <-time.After(300 * time.Millisecond): // pretend DB work
		case <-ctx.Done():
		}
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		fmt.Println("[fixed] job timed out during DB", m.ID)
		return
	}

	// If periodic work is needed, create ticker and ensure it's stopped.
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	// perform one quick periodic tick or exit, but always honor ctx
	select {
	case <-ticker.C:
		// light periodic task
	case <-ctx.Done():
		return
	default:
		// no long blocking here — worker returns quickly
	}
}

func (wp *WorkerPool) Submit(ctx context.Context, m Message) error {
	select {
	case wp.jobs <- m:
		return nil
	case <-ctx.Done():
		return ctx.Err() // backpressure: caller must handle failure to submit
	case <-wp.done:
        return fmt.Errorf("worker pool is stopped")
	}
}

func (wp *WorkerPool) Stop() {
	close(wp.done)
	close(wp.jobs)
	wp.wg.Wait()
}

func main() {
	wp := NewWorkerPool(20, 200, 5) // 20 workers, queue 200, DB concurrency 5

	// monitor goroutines
	stopMonitor := make(chan struct{})
	go func() {
		for {
			select {
			case <-stopMonitor:
				return
			default:
				fmt.Printf("[fixed] goroutines=%d\n", runtime.NumGoroutine())
				time.Sleep(500 * time.Millisecond)
			}
		}
	}()

	// producer that tries to submit messages with a timeout (backpressure)
	go func() {
		for i := 0; i < 1000; i++ {
			select {
		case <-wp.done:
			fmt.Println("[producer] pool is stopped, exiting producer")
			return
		default:
		}
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			err := wp.Submit(ctx, Message{ID: i})
			cancel()
			if err != nil {
				// submit failed under high load — caller can retry/drop as appropriate
				fmt.Println("[fixed] submit failed:", err)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	// run for a while then shutdown gracefully
	time.Sleep(20 * time.Second)
	wp.Stop()
	close(stopMonitor)
	time.Sleep(1 * time.Second)
	fmt.Println("fixed program finished")
}
