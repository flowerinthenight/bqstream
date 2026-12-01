package bqstream

import (
	"context"
	"io"
	"log"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeSink struct {
	mu     sync.Mutex
	puts   int
	closed bool
	late   int // puts observed after closeClient
	delay  time.Duration
}

func (f *fakeSink) put(_ context.Context, _ interface{}) error {
	if f.delay > 0 {
		time.Sleep(f.delay)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		f.late++
	}

	f.puts++
	return nil
}

func (f *fakeSink) close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func newTestStream(f *fakeSink, workers int) *BqStream {
	v := New("p", "r", "d", "t", WithLogger(log.New(io.Discard, "", 0)))
	v.put = f.put
	v.closeClient = f.close
	v.startWorkers(StartInput{StreamCount: workers})
	return v
}

// Every record queued before Close must be written, and the client must not be
// closed until the last write is done.
func TestCloseDrainsBeforeClosingClient(t *testing.T) {
	f := &fakeSink{delay: 5 * time.Millisecond}
	v := newTestStream(f, 2)

	const n = 50
	for i := 0; i < n; i++ {
		v.Add(i)
	}

	v.Close()

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.puts != n {
		t.Fatalf("puts = %d, want %d", f.puts, n)
	}

	if f.late != 0 {
		t.Fatalf("%d puts happened after client close", f.late)
	}

	if !f.closed {
		t.Fatal("client not closed")
	}
}

// Add racing with Close must neither panic (send on closed channel) nor trip
// the race detector. Run with -race.
func TestAddConcurrentWithClose(t *testing.T) {
	for iter := 0; iter < 200; iter++ {
		f := &fakeSink{}
		v := newTestStream(f, 2)

		var wg sync.WaitGroup
		var stop int32
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for atomic.LoadInt32(&stop) == 0 {
					v.Add(1)
				}
			}()
		}

		time.Sleep(time.Millisecond)
		v.Close()
		atomic.StoreInt32(&stop, 1)
		wg.Wait()

		f.mu.Lock()
		late := f.late
		f.mu.Unlock()
		if late != 0 {
			t.Fatalf("iter %d: %d puts after client close", iter, late)
		}
	}
}

func TestCloseIdempotentAndAddAfterClose(t *testing.T) {
	f := &fakeSink{}
	v := newTestStream(f, 1)
	v.Close()
	v.Close() // must not panic
	v.Add(1)  // dropped, must not panic
	if f.puts != 0 {
		t.Fatalf("puts = %d, want 0", f.puts)
	}
}

func TestCloseBeforeStart(t *testing.T) {
	v := New("p", "r", "d", "t", WithLogger(log.New(io.Discard, "", 0)))
	v.Close() // must not panic
	v.Add(1)  // must not panic
}
