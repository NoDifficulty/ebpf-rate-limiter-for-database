package mongodb

import (
	"context"
	"net"
	"sync"
	"time"
)

// HealthChecker monitors the health of mongos instances
type HealthChecker struct {
	checkInterval time.Duration
	checkTimeout  time.Duration
	running       bool
	stopChan      chan struct{}
	mu            sync.RWMutex
}

// NewHealthChecker creates a new health checker
func NewHealthChecker(interval, timeout time.Duration) *HealthChecker {
	return &HealthChecker{
		checkInterval: interval,
		checkTimeout:  timeout,
		stopChan:      make(chan struct{}),
	}
}

// Start begins health checking for mongos instances
func (hc *HealthChecker) Start(ctx context.Context, mongosTrackers map[string]*MongosConnectionTracker) error {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	
	if hc.running {
		return nil
	}
	
	hc.running = true
	
	go hc.healthCheckLoop(ctx, mongosTrackers)
	
	return nil
}

// Stop stops the health checker
func (hc *HealthChecker) Stop() error {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	
	if !hc.running {
		return nil
	}
	
	close(hc.stopChan)
	hc.running = false
	
	return nil
}

// healthCheckLoop runs the health check loop
func (hc *HealthChecker) healthCheckLoop(ctx context.Context, mongosTrackers map[string]*MongosConnectionTracker) {
	ticker := time.NewTicker(hc.checkInterval)
	defer ticker.Stop()
	
	for {
		select {
		case <-ctx.Done():
			return
		case <-hc.stopChan:
			return
		case <-ticker.C:
			hc.performHealthChecks(mongosTrackers)
		}
	}
}

// performHealthChecks checks the health of all mongos instances
func (hc *HealthChecker) performHealthChecks(mongosTrackers map[string]*MongosConnectionTracker) {
	for _, tracker := range mongosTrackers {
		go hc.checkMongosHealth(tracker)
	}
}

// checkMongosHealth checks the health of a single mongos instance
func (hc *HealthChecker) checkMongosHealth(tracker *MongosConnectionTracker) {
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	
	// Simple TCP connection check
	address := net.JoinHostPort(tracker.Host, string(rune(tracker.Port)))
	
	conn, err := net.DialTimeout("tcp", address, hc.checkTimeout)
	if err != nil {
		tracker.IsHealthy = false
		tracker.LastHealthCheck = time.Now()
		return
	}
	
	conn.Close()
	tracker.IsHealthy = true
	tracker.LastHealthCheck = time.Now()
}

// IsHealthy returns whether a mongos instance is healthy
func (hc *HealthChecker) IsHealthy(mongosID string, mongosTrackers map[string]*MongosConnectionTracker) bool {
	if tracker, exists := mongosTrackers[mongosID]; exists {
		tracker.mu.RLock()
		defer tracker.mu.RUnlock()
		return tracker.IsHealthy
	}
	return false
}