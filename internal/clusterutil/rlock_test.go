package clusterutil

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// A reader waits until the writer unlocks, and then holds the mutex.
func TestRLockMutexWaitsForTheWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mutex sync.RWMutex
		mutex.Lock()
		start := time.Now()
		const hold = 20 * time.Millisecond
		time.AfterFunc(hold, mutex.Unlock)
		if err := RLockMutex(t.Context(), &mutex); err != nil {
			t.Fatal(err)
		}
		if waited := time.Since(start); waited < hold {
			t.Fatalf("the reader waited %v for a writer that held the mutex for %v", waited, hold)
		}
		if mutex.TryLock() {
			t.Fatal("RLockMutex returned without holding the mutex")
		}
		if !mutex.TryRLock() {
			t.Fatal("RLockMutex excludes another reader")
		}
		mutex.RUnlock()
		mutex.RUnlock()
		if !mutex.TryLock() {
			t.Fatal("RLockMutex took the mutex more than once")
		}
	})
}

// A context that ends, before the call or while a writer holds the mutex,
// leaves no reader behind.
func TestRLockMutexEndsWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mutex sync.RWMutex
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if err := RLockMutex(canceled, &mutex); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled reader of a free mutex returned %v", err)
		}
		if !mutex.TryLock() {
			t.Fatal("canceled reader kept the free mutex")
		}
		expiring, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		if err := RLockMutex(expiring, &mutex); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("reader behind a writer returned %v", err)
		}
		mutex.Unlock()
		if !mutex.TryLock() {
			t.Fatal("expired reader took the mutex")
		}
	})
}
