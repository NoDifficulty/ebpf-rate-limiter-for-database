package interfaces

import (
	"time"
)

// QueueManager interface for managing connection request queues
type QueueManager interface {
	// Enqueue adds a connection request to the queue
	Enqueue(req ConnectionRequest) error

	// Dequeue removes and returns the next connection request from the queue
	Dequeue() (ConnectionRequest, error)

	// Length returns the current queue length
	Length() int

	// IsFull checks if the queue is full
	IsFull() bool

	// IsEmpty checks if the queue is empty
	IsEmpty() bool

	// CleanupExpired removes expired requests from the queue
	CleanupExpired() int

	// SetMaxSize updates the maximum queue size
	SetMaxSize(maxSize int)

	// GetMaxSize returns the current maximum queue size
	GetMaxSize() int

	// SetDefaultTimeout updates the default timeout for queue items
	SetDefaultTimeout(timeout time.Duration)

	// GetStats returns queue statistics
	GetStats() QueueStats
}

// QueueStats represents queue statistics
type QueueStats struct {
	CurrentSize    int
	MaxSize        int
	TotalEnqueued  int64
	TotalDequeued  int64
	TotalExpired   int64
	AverageWaitTime time.Duration
}