package queue

import (
	"container/list"
	"fmt"
	"sync"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// BasicQueueManager implements the QueueManager interface using a simple FIFO queue
type BasicQueueManager struct {
	// Queue implementation using doubly linked list
	queue *list.List

	// Configuration
	maxSize        int
	defaultTimeout time.Duration

	// Statistics
	totalEnqueued  int64
	totalDequeued  int64
	totalExpired   int64
	totalWaitTime  time.Duration

	// Synchronization
	mu sync.RWMutex
}

// NewBasicQueueManager creates a new basic queue manager
func NewBasicQueueManager(maxSize int, defaultTimeout time.Duration) *BasicQueueManager {
	return &BasicQueueManager{
		queue:          list.New(),
		maxSize:        maxSize,
		defaultTimeout: defaultTimeout,
	}
}

// Enqueue adds a connection request to the queue
func (qm *BasicQueueManager) Enqueue(req interfaces.ConnectionRequest) error {
	qm.mu.Lock()
	defer qm.mu.Unlock()

	if qm.queue.Len() >= qm.maxSize {
		return fmt.Errorf("queue is full")
	}

	// Set timeout if not specified
	if req.TimeoutChan == nil {
		req.TimeoutChan = make(chan error, 1)
	}

	// Add timestamp if not set
	if req.Timestamp.IsZero() {
		req.Timestamp = time.Now()
	}

	qm.queue.PushBack(req)
	qm.totalEnqueued++

	return nil
}

// Dequeue removes and returns the next connection request from the queue
func (qm *BasicQueueManager) Dequeue() (interfaces.ConnectionRequest, error) {
	qm.mu.Lock()
	defer qm.mu.Unlock()

	if qm.queue.Len() == 0 {
		return interfaces.ConnectionRequest{}, fmt.Errorf("queue is empty")
	}

	element := qm.queue.Front()
	req := element.Value.(interfaces.ConnectionRequest)
	qm.queue.Remove(element)

	qm.totalDequeued++

	// Calculate wait time
	waitTime := time.Since(req.Timestamp)
	qm.totalWaitTime += waitTime

	return req, nil
}

// Length returns the current queue length
func (qm *BasicQueueManager) Length() int {
	qm.mu.RLock()
	defer qm.mu.RUnlock()
	return qm.queue.Len()
}

// IsFull checks if the queue is full
func (qm *BasicQueueManager) IsFull() bool {
	qm.mu.RLock()
	defer qm.mu.RUnlock()
	return qm.queue.Len() >= qm.maxSize
}

// IsEmpty checks if the queue is empty
func (qm *BasicQueueManager) IsEmpty() bool {
	qm.mu.RLock()
	defer qm.mu.RUnlock()
	return qm.queue.Len() == 0
}

// CleanupExpired removes expired requests from the queue
func (qm *BasicQueueManager) CleanupExpired() int {
	qm.mu.Lock()
	defer qm.mu.Unlock()

	now := time.Now()
	expiredCount := 0

	// Iterate through the queue and remove expired items
	for element := qm.queue.Front(); element != nil; {
		req := element.Value.(interfaces.ConnectionRequest)
		next := element.Next()

		// Check if the request has expired
		if now.Sub(req.Timestamp) > qm.defaultTimeout {
			qm.queue.Remove(element)
			expiredCount++
			qm.totalExpired++

			// Notify the request that it has expired
			if req.TimeoutChan != nil {
				select {
				case req.TimeoutChan <- fmt.Errorf("request expired"):
				default:
				}
			}
		}

		element = next
	}

	return expiredCount
}

// SetMaxSize updates the maximum queue size
func (qm *BasicQueueManager) SetMaxSize(maxSize int) {
	qm.mu.Lock()
	defer qm.mu.Unlock()
	qm.maxSize = maxSize
}

// GetMaxSize returns the current maximum queue size
func (qm *BasicQueueManager) GetMaxSize() int {
	qm.mu.RLock()
	defer qm.mu.RUnlock()
	return qm.maxSize
}

// SetDefaultTimeout updates the default timeout for queue items
func (qm *BasicQueueManager) SetDefaultTimeout(timeout time.Duration) {
	qm.mu.Lock()
	defer qm.mu.Unlock()
	qm.defaultTimeout = timeout
}

// GetStats returns queue statistics
func (qm *BasicQueueManager) GetStats() interfaces.QueueStats {
	qm.mu.RLock()
	defer qm.mu.RUnlock()

	var averageWaitTime time.Duration
	if qm.totalDequeued > 0 {
		averageWaitTime = qm.totalWaitTime / time.Duration(qm.totalDequeued)
	}

	return interfaces.QueueStats{
		CurrentSize:     qm.queue.Len(),
		MaxSize:         qm.maxSize,
		TotalEnqueued:   qm.totalEnqueued,
		TotalDequeued:   qm.totalDequeued,
		TotalExpired:    qm.totalExpired,
		AverageWaitTime: averageWaitTime,
	}
}

// PriorityQueueManager implements a priority-based queue manager
type PriorityQueueManager struct {
	*BasicQueueManager
	
	// Priority levels
	highPriorityQueue   *list.List
	mediumPriorityQueue *list.List
	lowPriorityQueue    *list.List
}

// NewPriorityQueueManager creates a new priority queue manager
func NewPriorityQueueManager(maxSize int, defaultTimeout time.Duration) *PriorityQueueManager {
	return &PriorityQueueManager{
		BasicQueueManager:   NewBasicQueueManager(maxSize, defaultTimeout),
		highPriorityQueue:   list.New(),
		mediumPriorityQueue: list.New(),
		lowPriorityQueue:    list.New(),
	}
}

// EnqueueWithPriority adds a connection request to the queue with specified priority
func (pqm *PriorityQueueManager) EnqueueWithPriority(req interfaces.ConnectionRequest, priority Priority) error {
	pqm.mu.Lock()
	defer pqm.mu.Unlock()

	totalLength := pqm.highPriorityQueue.Len() + pqm.mediumPriorityQueue.Len() + pqm.lowPriorityQueue.Len()
	if totalLength >= pqm.maxSize {
		return fmt.Errorf("queue is full")
	}

	// Set timeout if not specified
	if req.TimeoutChan == nil {
		req.TimeoutChan = make(chan error, 1)
	}

	// Add timestamp if not set
	if req.Timestamp.IsZero() {
		req.Timestamp = time.Now()
	}

	switch priority {
	case PriorityHigh:
		pqm.highPriorityQueue.PushBack(req)
	case PriorityMedium:
		pqm.mediumPriorityQueue.PushBack(req)
	case PriorityLow:
		pqm.lowPriorityQueue.PushBack(req)
	default:
		pqm.mediumPriorityQueue.PushBack(req)
	}

	pqm.totalEnqueued++
	return nil
}

// Dequeue removes and returns the next connection request from the highest priority queue
func (pqm *PriorityQueueManager) Dequeue() (interfaces.ConnectionRequest, error) {
	pqm.mu.Lock()
	defer pqm.mu.Unlock()

	var element *list.Element
	var queue *list.List

	// Check high priority queue first
	if pqm.highPriorityQueue.Len() > 0 {
		queue = pqm.highPriorityQueue
		element = queue.Front()
	} else if pqm.mediumPriorityQueue.Len() > 0 {
		queue = pqm.mediumPriorityQueue
		element = queue.Front()
	} else if pqm.lowPriorityQueue.Len() > 0 {
		queue = pqm.lowPriorityQueue
		element = queue.Front()
	}

	if element == nil {
		return interfaces.ConnectionRequest{}, fmt.Errorf("queue is empty")
	}

	req := element.Value.(interfaces.ConnectionRequest)
	queue.Remove(element)

	pqm.totalDequeued++

	// Calculate wait time
	waitTime := time.Since(req.Timestamp)
	pqm.totalWaitTime += waitTime

	return req, nil
}

// Length returns the total length of all priority queues
func (pqm *PriorityQueueManager) Length() int {
	pqm.mu.RLock()
	defer pqm.mu.RUnlock()
	return pqm.highPriorityQueue.Len() + pqm.mediumPriorityQueue.Len() + pqm.lowPriorityQueue.Len()
}

// Priority represents queue priority levels
type Priority int

const (
	PriorityLow Priority = iota
	PriorityMedium
	PriorityHigh
)