package metrics

import (
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// PrometheusCollector implements the MetricsCollector interface using Prometheus
type PrometheusCollector struct {
	// Connection metrics
	activeConnections   *prometheus.GaugeVec
	queuedConnections   *prometheus.GaugeVec
	totalConnections    *prometheus.CounterVec
	rejectedConnections *prometheus.CounterVec

	// Resource metrics
	cpuUsage    prometheus.Gauge
	memoryUsage prometheus.Gauge

	// Performance metrics
	connectionDuration *prometheus.HistogramVec
	queueWaitTime     *prometheus.HistogramVec

	// Error metrics
	errorCount *prometheus.CounterVec

	// Configuration
	registry *prometheus.Registry
	server   *http.Server
	port     int
	path     string

	// State management
	running bool
	mu      sync.RWMutex

	// Cached metrics data
	metricsData interfaces.MetricsData
}

// NewPrometheusCollector creates a new Prometheus metrics collector
func NewPrometheusCollector(port int, path string) *PrometheusCollector {
	registry := prometheus.NewRegistry()

	collector := &PrometheusCollector{
		registry: registry,
		port:     port,
		path:     path,
		metricsData: interfaces.MetricsData{
			ActiveConnections:   make(map[string]int),
			QueuedConnections:   make(map[string]int),
			TotalConnections:    make(map[string]int64),
			RejectedConnections: make(map[string]int64),
			ErrorCounts:         make(map[string]int64),
		},
	}

	collector.initializeMetrics()
	collector.registerMetrics()

	return collector
}

// initializeMetrics creates all Prometheus metrics
func (c *PrometheusCollector) initializeMetrics() {
	c.activeConnections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "database_limiter_active_connections",
			Help: "Number of active database connections",
		},
		[]string{"database_type", "host"},
	)

	c.queuedConnections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "database_limiter_queued_connections",
			Help: "Number of queued database connections",
		},
		[]string{"database_type", "host"},
	)

	c.totalConnections = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "database_limiter_total_connections",
			Help: "Total number of database connection attempts",
		},
		[]string{"database_type", "host", "status"},
	)

	c.rejectedConnections = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "database_limiter_rejected_connections",
			Help: "Number of rejected database connections",
		},
		[]string{"database_type", "host", "reason"},
	)

	c.cpuUsage = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "database_limiter_cpu_usage_percent",
			Help: "CPU usage percentage",
		},
	)

	c.memoryUsage = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "database_limiter_memory_usage_percent",
			Help: "Memory usage percentage",
		},
	)

	c.connectionDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "database_limiter_connection_duration_seconds",
			Help:    "Duration of database connections",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"database_type", "host"},
	)

	c.queueWaitTime = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "database_limiter_queue_wait_time_seconds",
			Help:    "Time spent waiting in connection queue",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"database_type", "host"},
	)

	c.errorCount = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "database_limiter_errors_total",
			Help: "Total number of errors",
		},
		[]string{"error_type", "database_type", "host"},
	)
}

// registerMetrics registers all metrics with the Prometheus registry
func (c *PrometheusCollector) registerMetrics() {
	c.registry.MustRegister(
		c.activeConnections,
		c.queuedConnections,
		c.totalConnections,
		c.rejectedConnections,
		c.cpuUsage,
		c.memoryUsage,
		c.connectionDuration,
		c.queueWaitTime,
		c.errorCount,
	)
}

// Start begins metrics collection and starts the HTTP server
func (c *PrometheusCollector) Start() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.running {
		return nil
	}

	// Create HTTP server for metrics endpoint
	mux := http.NewServeMux()
	mux.Handle(c.path, promhttp.HandlerFor(c.registry, promhttp.HandlerOpts{}))

	c.server = &http.Server{
		Addr:    fmt.Sprintf(":%d", c.port),
		Handler: mux,
	}

	// Start server in background
	go func() {
		if err := c.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			// Log error but don't stop the collector
			fmt.Printf("Metrics server error: %v\n", err)
		}
	}()

	c.running = true
	return nil
}

// Stop stops metrics collection and shuts down the HTTP server
func (c *PrometheusCollector) Stop() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.running {
		return nil
	}

	if c.server != nil {
		if err := c.server.Close(); err != nil {
			return err
		}
	}

	c.running = false
	return nil
}

// RecordConnection records a new connection
func (c *PrometheusCollector) RecordConnection(protocol, host, status string) {
	c.totalConnections.WithLabelValues(protocol, host, status).Inc()

	// Update cached data
	c.mu.Lock()
	key := fmt.Sprintf("%s_%s_%s", protocol, host, status)
	c.metricsData.TotalConnections[key]++
	c.mu.Unlock()
}

// RecordConnectionDuration records connection duration
func (c *PrometheusCollector) RecordConnectionDuration(protocol, host string, duration time.Duration) {
	c.connectionDuration.WithLabelValues(protocol, host).Observe(duration.Seconds())
}

// RecordQueueWaitTime records queue wait time
func (c *PrometheusCollector) RecordQueueWaitTime(protocol, host string, waitTime time.Duration) {
	c.queueWaitTime.WithLabelValues(protocol, host).Observe(waitTime.Seconds())
}

// UpdateActiveConnections updates active connection count
func (c *PrometheusCollector) UpdateActiveConnections(protocol, host string, count int) {
	c.activeConnections.WithLabelValues(protocol, host).Set(float64(count))

	// Update cached data
	c.mu.Lock()
	key := fmt.Sprintf("%s_%s", protocol, host)
	c.metricsData.ActiveConnections[key] = count
	c.mu.Unlock()
}

// UpdateQueuedConnections updates queued connection count
func (c *PrometheusCollector) UpdateQueuedConnections(protocol, host string, count int) {
	c.queuedConnections.WithLabelValues(protocol, host).Set(float64(count))

	// Update cached data
	c.mu.Lock()
	key := fmt.Sprintf("%s_%s", protocol, host)
	c.metricsData.QueuedConnections[key] = count
	c.mu.Unlock()
}

// UpdateResourceUsage updates resource usage metrics
func (c *PrometheusCollector) UpdateResourceUsage(cpuUsage, memoryUsage float64) {
	c.cpuUsage.Set(cpuUsage)
	c.memoryUsage.Set(memoryUsage)

	// Update cached data
	c.mu.Lock()
	c.metricsData.CPUUsage = cpuUsage
	c.metricsData.MemoryUsage = memoryUsage
	c.mu.Unlock()
}

// RecordError records an error occurrence
func (c *PrometheusCollector) RecordError(errorType, protocol, host string) {
	c.errorCount.WithLabelValues(errorType, protocol, host).Inc()

	// Update cached data
	c.mu.Lock()
	key := fmt.Sprintf("%s_%s_%s", errorType, protocol, host)
	c.metricsData.ErrorCounts[key]++
	c.mu.Unlock()
}

// GetMetrics returns current metrics data
func (c *PrometheusCollector) GetMetrics() interfaces.MetricsData {
	c.mu.RLock()
	defer c.mu.RUnlock()

	// Create a copy of the metrics data
	data := interfaces.MetricsData{
		ActiveConnections:   make(map[string]int),
		QueuedConnections:   make(map[string]int),
		TotalConnections:    make(map[string]int64),
		RejectedConnections: make(map[string]int64),
		ErrorCounts:         make(map[string]int64),
		CPUUsage:            c.metricsData.CPUUsage,
		MemoryUsage:         c.metricsData.MemoryUsage,
		Timestamp:           time.Now(),
	}

	// Copy maps
	for k, v := range c.metricsData.ActiveConnections {
		data.ActiveConnections[k] = v
	}
	for k, v := range c.metricsData.QueuedConnections {
		data.QueuedConnections[k] = v
	}
	for k, v := range c.metricsData.TotalConnections {
		data.TotalConnections[k] = v
	}
	for k, v := range c.metricsData.RejectedConnections {
		data.RejectedConnections[k] = v
	}
	for k, v := range c.metricsData.ErrorCounts {
		data.ErrorCounts[k] = v
	}

	return data
}

// IsRunning returns whether the metrics collector is running
func (c *PrometheusCollector) IsRunning() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.running
}

// GetRegistry returns the Prometheus registry
func (c *PrometheusCollector) GetRegistry() *prometheus.Registry {
	return c.registry
}