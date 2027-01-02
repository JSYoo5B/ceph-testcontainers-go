package clusterutil

import "sync"

// LockWaiters returns how many callers of LockMutex wait for mutex now. A test
// that holds mutex uses it to learn that an operation is queued.
func LockWaiters(mutex *sync.Mutex) int {
	lockQueues.mu.Lock()
	defer lockQueues.mu.Unlock()
	return len(lockQueues.waiting[mutex])
}
