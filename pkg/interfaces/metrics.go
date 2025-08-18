package interfaces

import (
	"time"
)

// MetricsCollector interface for collecting and exposing metrics
type MetricsCollector interface {
	// RecordConnection records a new connection
	RecordConnection(protocol, host, status string)

	// RecordConnectionDuration records connection duration
	RecordConnectionDuration(protocol, host string, duration time.Duration)

	// RecordQueueWaitTime records queue wait time
	RecordQueueWaitTime(protocol, host string, waitTime time.Duration)

	// UpdateActiveConnections updates active connection count
	UpdateActiveConnections(protocol, host string, count int)

	// UpdateQueuedConnections updates queued connection count
	UpdateQueuedConnections(protocol, host string, count int)

	// UpdateResourceUsage updates resource usage metrics
	UpdateResourceUsage(cpuUsage, memoryUsage float64)

	// RecordError records an error occurrence
	RecordError(errorType, protocol, host string)

	// GetMetrics returns current metrics data
	GetMetrics() MetricsData

	// Start begins metrics collection
	Start() error

	// Stop stops metrics collection
	Stop() error
}

// MetricsData represents collected metrics
type MetricsData struct {
	ActiveConnections   map[string]int
	QueuedConnections   map[string]int
	TotalConnections    map[string]int64
	RejectedConnections map[string]int64
	CPUUsage            float64
	MemoryUsage         float64
	ErrorCounts         map[string]int64
	Timestamp           time.Time
}