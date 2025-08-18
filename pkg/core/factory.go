package core

import (
	"fmt"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/config"
	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
	"github.com/ebpf-ratelimit/db-limiter/pkg/metrics"
	"github.com/ebpf-ratelimit/db-limiter/pkg/queue"
)

// Factory creates instances of core components
type Factory struct {
	config *config.Config
}

// NewFactory creates a new factory with the given configuration
func NewFactory(cfg *config.Config) *Factory {
	return &Factory{config: cfg}
}

// CreateConnectionManager creates a connection manager based on configuration
func (f *Factory) CreateConnectionManager() interfaces.ConnectionManager {
	maxConnections := f.config.ResourceMonitor.Thresholds.MaxConnections
	return NewBasicConnectionManager(maxConnections)
}

// CreateQueueManager creates a queue manager based on configuration
func (f *Factory) CreateQueueManager() interfaces.QueueManager {
	maxSize := f.config.Queue.MaxSize
	defaultTimeout := f.config.Queue.DefaultTimeout
	return queue.NewBasicQueueManager(maxSize, defaultTimeout)
}

// CreatePriorityQueueManager creates a priority queue manager based on configuration
func (f *Factory) CreatePriorityQueueManager() interfaces.QueueManager {
	maxSize := f.config.Queue.MaxSize
	defaultTimeout := f.config.Queue.DefaultTimeout
	return queue.NewPriorityQueueManager(maxSize, defaultTimeout)
}

// CreateMetricsCollector creates a metrics collector based on configuration
func (f *Factory) CreateMetricsCollector() interfaces.MetricsCollector {
	if !f.config.Metrics.Enabled {
		return &NoOpMetricsCollector{}
	}

	port := f.config.Metrics.Port
	path := f.config.Metrics.Path
	
	if port == 0 {
		port = f.config.Server.ListenAddress
		// Extract port from listen address if it contains one
		// For simplicity, we'll use the metrics port from config or default
		port = 8080
	}

	if path == "" {
		path = "/metrics"
	}

	return metrics.NewPrometheusCollector(port, path)
}

// CreateDatabaseRateLimiter creates a fully configured database rate limiter
func (f *Factory) CreateDatabaseRateLimiter() (*DatabaseRateLimiter, error) {
	// Create the main rate limiter
	limiter := NewDatabaseRateLimiter(f.config)

	// Set up connection manager
	connManager := f.CreateConnectionManager()
	limiter.SetConnectionManager(connManager)

	// Set up queue manager
	queueManager := f.CreateQueueManager()
	limiter.SetQueueManager(queueManager)

	// Set up metrics collector
	metricsCollector := f.CreateMetricsCollector()
	limiter.SetMetricsCollector(metricsCollector)

	// Resource monitor will be set up separately based on the specific implementation needed

	return limiter, nil
}

// NoOpMetricsCollector is a no-operation metrics collector for when metrics are disabled
type NoOpMetricsCollector struct{}

// RecordConnection does nothing
func (n *NoOpMetricsCollector) RecordConnection(protocol, host, status string) {}

// RecordConnectionDuration does nothing
func (n *NoOpMetricsCollector) RecordConnectionDuration(protocol, host string, duration time.Duration) {}

// RecordQueueWaitTime does nothing
func (n *NoOpMetricsCollector) RecordQueueWaitTime(protocol, host string, waitTime time.Duration) {}

// UpdateActiveConnections does nothing
func (n *NoOpMetricsCollector) UpdateActiveConnections(protocol, host string, count int) {}

// UpdateQueuedConnections does nothing
func (n *NoOpMetricsCollector) UpdateQueuedConnections(protocol, host string, count int) {}

// UpdateResourceUsage does nothing
func (n *NoOpMetricsCollector) UpdateResourceUsage(cpuUsage, memoryUsage float64) {}

// RecordError does nothing
func (n *NoOpMetricsCollector) RecordError(errorType, protocol, host string) {}

// GetMetrics returns empty metrics data
func (n *NoOpMetricsCollector) GetMetrics() interfaces.MetricsData {
	return interfaces.MetricsData{
		ActiveConnections:   make(map[string]int),
		QueuedConnections:   make(map[string]int),
		TotalConnections:    make(map[string]int64),
		RejectedConnections: make(map[string]int64),
		ErrorCounts:         make(map[string]int64),
		Timestamp:           time.Now(),
	}
}

// Start does nothing
func (n *NoOpMetricsCollector) Start() error {
	return nil
}

// Stop does nothing
func (n *NoOpMetricsCollector) Stop() error {
	return nil
}