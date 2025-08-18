package core

import (
	"context"
	"sync"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/config"
	"github.com/ebpf-ratelimit/db-limiter/pkg/ebpf"
	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// DatabaseRateLimiter is the main controller for the database rate limiting system
type DatabaseRateLimiter struct {
	// eBPF program management
	ebpfManager *ebpf.EBPFManager

	// Resource monitoring
	resourceMonitor interfaces.ResourceMonitor

	// Protocol handlers mapping
	protocolHandlers map[string]interfaces.DatabaseProtocol

	// Connection management
	connectionManager interfaces.ConnectionManager

	// Queue management
	queueManager interfaces.QueueManager

	// Metrics collection
	metricsCollector interfaces.MetricsCollector

	// Configuration
	config *config.Config

	// Context and cancellation
	ctx    context.Context
	cancel context.CancelFunc

	// Synchronization
	wg sync.WaitGroup
	mu sync.RWMutex

	// Control flags
	running bool
	started bool
}

// NewDatabaseRateLimiter creates a new database rate limiter instance
func NewDatabaseRateLimiter(cfg *config.Config) *DatabaseRateLimiter {
	ctx, cancel := context.WithCancel(context.Background())

	return &DatabaseRateLimiter{
		ebpfManager:      ebpf.NewEBPFManager(),
		protocolHandlers: make(map[string]interfaces.DatabaseProtocol),
		config:           cfg,
		ctx:              ctx,
		cancel:           cancel,
	}
}

// SetResourceMonitor sets the resource monitor implementation
func (drl *DatabaseRateLimiter) SetResourceMonitor(monitor interfaces.ResourceMonitor) {
	drl.mu.Lock()
	defer drl.mu.Unlock()
	drl.resourceMonitor = monitor
}

// SetConnectionManager sets the connection manager implementation
func (drl *DatabaseRateLimiter) SetConnectionManager(manager interfaces.ConnectionManager) {
	drl.mu.Lock()
	defer drl.mu.Unlock()
	drl.connectionManager = manager
}

// SetQueueManager sets the queue manager implementation
func (drl *DatabaseRateLimiter) SetQueueManager(manager interfaces.QueueManager) {
	drl.mu.Lock()
	defer drl.mu.Unlock()
	drl.queueManager = manager
}

// SetMetricsCollector sets the metrics collector implementation
func (drl *DatabaseRateLimiter) SetMetricsCollector(collector interfaces.MetricsCollector) {
	drl.mu.Lock()
	defer drl.mu.Unlock()
	drl.metricsCollector = collector
}

// RegisterProtocolHandler registers a database protocol handler
func (drl *DatabaseRateLimiter) RegisterProtocolHandler(protocol interfaces.DatabaseProtocol) {
	drl.mu.Lock()
	defer drl.mu.Unlock()
	drl.protocolHandlers[protocol.Name()] = protocol
}

// Start initializes and starts the rate limiter
func (drl *DatabaseRateLimiter) Start() error {
	drl.mu.Lock()
	defer drl.mu.Unlock()

	if drl.started {
		return nil
	}

	// Validate required components
	if err := drl.validateComponents(); err != nil {
		return err
	}

	// Load eBPF programs
	if err := drl.loadEBPFPrograms(); err != nil {
		return err
	}

	// Start resource monitoring
	if err := drl.resourceMonitor.Start(drl.ctx); err != nil {
		return err
	}

	// Start metrics collection
	if err := drl.metricsCollector.Start(); err != nil {
		return err
	}

	// Start background workers
	drl.startWorkers()

	drl.running = true
	drl.started = true

	return nil
}

// Stop gracefully stops the rate limiter
func (drl *DatabaseRateLimiter) Stop() error {
	drl.mu.Lock()
	defer drl.mu.Unlock()

	if !drl.running {
		return nil
	}

	// Cancel context to stop all workers
	drl.cancel()

	// Wait for all workers to finish
	drl.wg.Wait()

	// Stop components
	if drl.resourceMonitor != nil {
		drl.resourceMonitor.Stop()
	}

	if drl.metricsCollector != nil {
		drl.metricsCollector.Stop()
	}

	// Close eBPF resources
	if drl.ebpfManager != nil {
		drl.ebpfManager.Close()
	}

	drl.running = false
	return nil
}

// GetStatus returns the current status of the rate limiter
func (drl *DatabaseRateLimiter) GetStatus() Status {
	drl.mu.RLock()
	defer drl.mu.RUnlock()

	return Status{
		Running:            drl.running,
		ActiveConnections:  drl.getActiveConnections(),
		QueuedConnections:  drl.getQueuedConnections(),
		EBPFProgramsLoaded: drl.ebpfManager.IsLoaded(),
		RegisteredProtocols: len(drl.protocolHandlers),
	}
}

// GetMetrics returns current metrics
func (drl *DatabaseRateLimiter) GetMetrics() interfaces.MetricsData {
	if drl.metricsCollector == nil {
		return interfaces.MetricsData{}
	}
	return drl.metricsCollector.GetMetrics()
}

// UpdateConfig updates the rate limiter configuration
func (drl *DatabaseRateLimiter) UpdateConfig(newConfig *config.Config) error {
	drl.mu.Lock()
	defer drl.mu.Unlock()

	drl.config = newConfig

	// Update eBPF configuration
	if drl.ebpfManager != nil {
		return drl.ebpfManager.UpdateConfig(newConfig)
	}

	return nil
}

// validateComponents ensures all required components are set
func (drl *DatabaseRateLimiter) validateComponents() error {
	if drl.resourceMonitor == nil {
		return NewValidationError("resource monitor not set")
	}
	if drl.connectionManager == nil {
		return NewValidationError("connection manager not set")
	}
	if drl.queueManager == nil {
		return NewValidationError("queue manager not set")
	}
	if drl.metricsCollector == nil {
		return NewValidationError("metrics collector not set")
	}
	return nil
}

// loadEBPFPrograms loads and attaches eBPF programs
func (drl *DatabaseRateLimiter) loadEBPFPrograms() error {
	if drl.config.EBPF.Programs == nil || len(drl.config.EBPF.Programs) == 0 {
		return NewValidationError("no eBPF programs configured")
	}

	objectFiles := make(map[string]string)
	for _, prog := range drl.config.EBPF.Programs {
		objectFiles[prog.Name] = prog.Path
	}

	if err := drl.ebpfManager.LoadPrograms(objectFiles); err != nil {
		return err
	}

	// Attach programs to interfaces
	for _, prog := range drl.config.EBPF.Programs {
		if prog.Interface != "" {
			if err := drl.ebpfManager.AttachProgram(prog.Name, prog.Interface, prog.Type); err != nil {
				return err
			}
		}
	}

	return nil
}

// startWorkers starts background worker goroutines
func (drl *DatabaseRateLimiter) startWorkers() {
	// Start resource monitoring worker
	drl.wg.Add(1)
	go drl.resourceMonitorWorker()

	// Start queue cleanup worker
	drl.wg.Add(1)
	go drl.queueCleanupWorker()

	// Start metrics update worker
	drl.wg.Add(1)
	go drl.metricsUpdateWorker()
}

// resourceMonitorWorker periodically updates connection limits based on resource usage
func (drl *DatabaseRateLimiter) resourceMonitorWorker() {
	defer drl.wg.Done()

	ticker := time.NewTicker(drl.config.ResourceMonitor.UpdateInterval)
	defer ticker.Stop()

	for {
		select {
		case <-drl.ctx.Done():
			return
		case <-ticker.C:
			if maxConn, err := drl.resourceMonitor.CalculateMaxConnections(); err == nil {
				drl.connectionManager.SetMaxConnections(maxConn)
			}
		}
	}
}

// queueCleanupWorker periodically cleans up expired queue entries
func (drl *DatabaseRateLimiter) queueCleanupWorker() {
	defer drl.wg.Done()

	ticker := time.NewTicker(drl.config.Queue.CleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-drl.ctx.Done():
			return
		case <-ticker.C:
			drl.queueManager.CleanupExpired()
		}
	}
}

// metricsUpdateWorker periodically updates metrics
func (drl *DatabaseRateLimiter) metricsUpdateWorker() {
	defer drl.wg.Done()

	ticker := time.NewTicker(15 * time.Second) // Fixed interval for metrics
	defer ticker.Stop()

	for {
		select {
		case <-drl.ctx.Done():
			return
		case <-ticker.C:
			drl.updateMetrics()
		}
	}
}

// updateMetrics updates all metrics
func (drl *DatabaseRateLimiter) updateMetrics() {
	// Update resource metrics
	if cpuUsage, err := drl.resourceMonitor.GetCPUUsage(); err == nil {
		if memUsage, err := drl.resourceMonitor.GetMemoryUsage(); err == nil {
			drl.metricsCollector.UpdateResourceUsage(cpuUsage, memUsage)
		}
	}

	// Update connection metrics
	for protocol := range drl.protocolHandlers {
		activeCount := drl.connectionManager.GetActiveConnections()
		queuedCount := drl.queueManager.Length()
		
		drl.metricsCollector.UpdateActiveConnections(protocol, "localhost", activeCount)
		drl.metricsCollector.UpdateQueuedConnections(protocol, "localhost", queuedCount)
	}
}

// getActiveConnections returns the current number of active connections
func (drl *DatabaseRateLimiter) getActiveConnections() int {
	if drl.connectionManager == nil {
		return 0
	}
	return drl.connectionManager.GetActiveConnections()
}

// getQueuedConnections returns the current number of queued connections
func (drl *DatabaseRateLimiter) getQueuedConnections() int {
	if drl.queueManager == nil {
		return 0
	}
	return drl.queueManager.Length()
}