package redis

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

// HealthChecker monitors the health of Redis cluster nodes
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

// Start begins health checking for Redis nodes
func (hc *HealthChecker) Start(ctx context.Context, nodeTrackers map[string]*NodeConnectionTracker) error {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	
	if hc.running {
		return nil
	}
	
	hc.running = true
	
	go hc.healthCheckLoop(ctx, nodeTrackers)
	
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
func (hc *HealthChecker) healthCheckLoop(ctx context.Context, nodeTrackers map[string]*NodeConnectionTracker) {
	ticker := time.NewTicker(hc.checkInterval)
	defer ticker.Stop()
	
	for {
		select {
		case <-ctx.Done():
			return
		case <-hc.stopChan:
			return
		case <-ticker.C:
			hc.performHealthChecks(nodeTrackers)
		}
	}
}

// performHealthChecks checks the health of all Redis nodes
func (hc *HealthChecker) performHealthChecks(nodeTrackers map[string]*NodeConnectionTracker) {
	var wg sync.WaitGroup
	
	for _, tracker := range nodeTrackers {
		wg.Add(1)
		go func(t *NodeConnectionTracker) {
			defer wg.Done()
			hc.checkNodeHealth(t)
		}(tracker)
	}
	
	wg.Wait()
}

// checkNodeHealth checks the health of a single Redis node
func (hc *HealthChecker) checkNodeHealth(tracker *NodeConnectionTracker) {
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	
	// Perform TCP connection check
	address := net.JoinHostPort(tracker.Host, fmt.Sprintf("%d", tracker.Port))
	
	conn, err := net.DialTimeout("tcp", address, hc.checkTimeout)
	if err != nil {
		hc.markNodeUnhealthy(tracker, fmt.Sprintf("TCP connection failed: %v", err))
		return
	}
	defer conn.Close()
	
	// Send PING command
	_, err = conn.Write([]byte("*1\r\n$4\r\nPING\r\n"))
	if err != nil {
		hc.markNodeUnhealthy(tracker, fmt.Sprintf("Failed to send PING: %v", err))
		return
	}
	
	// Set read timeout
	conn.SetReadDeadline(time.Now().Add(hc.checkTimeout))
	
	// Read response
	buffer := make([]byte, 1024)
	n, err := conn.Read(buffer)
	if err != nil {
		hc.markNodeUnhealthy(tracker, fmt.Sprintf("Failed to read PING response: %v", err))
		return
	}
	
	response := string(buffer[:n])
	
	// Check for PONG response
	if strings.Contains(response, "+PONG") {
		hc.markNodeHealthy(tracker)
	} else if strings.Contains(response, "-NOAUTH") {
		// Node is up but requires authentication
		hc.markNodeHealthy(tracker)
	} else {
		hc.markNodeUnhealthy(tracker, fmt.Sprintf("Unexpected PING response: %s", response))
	}
}

// markNodeHealthy marks a node as healthy
func (hc *HealthChecker) markNodeHealthy(tracker *NodeConnectionTracker) {
	wasUnhealthy := !tracker.IsHealthy
	tracker.IsHealthy = true
	tracker.FailureCount = 0
	tracker.LastHealthCheck = time.Now()
	
	if wasUnhealthy {
		// Log recovery
		fmt.Printf("Redis node %s:%d recovered\n", tracker.Host, tracker.Port)
	}
}

// markNodeUnhealthy marks a node as unhealthy
func (hc *HealthChecker) markNodeUnhealthy(tracker *NodeConnectionTracker, reason string) {
	tracker.FailureCount++
	tracker.LastHealthCheck = time.Now()
	
	// Only mark as unhealthy after multiple failures to avoid flapping
	if tracker.FailureCount >= 3 {
		wasHealthy := tracker.IsHealthy
		tracker.IsHealthy = false
		
		if wasHealthy {
			// Log failure
			fmt.Printf("Redis node %s:%d marked unhealthy: %s (failures: %d)\n", 
				tracker.Host, tracker.Port, reason, tracker.FailureCount)
		}
	}
}

// IsHealthy returns whether a node is healthy
func (hc *HealthChecker) IsHealthy(nodeID string, nodeTrackers map[string]*NodeConnectionTracker) bool {
	if tracker, exists := nodeTrackers[nodeID]; exists {
		tracker.mu.RLock()
		defer tracker.mu.RUnlock()
		return tracker.IsHealthy
	}
	return false
}

// GetHealthStats returns health statistics for all nodes
func (hc *HealthChecker) GetHealthStats(nodeTrackers map[string]*NodeConnectionTracker) map[string]*HealthStats {
	stats := make(map[string]*HealthStats)
	
	for nodeID, tracker := range nodeTrackers {
		tracker.mu.RLock()
		stats[nodeID] = &HealthStats{
			NodeID:          nodeID,
			IsHealthy:       tracker.IsHealthy,
			FailureCount:    tracker.FailureCount,
			LastHealthCheck: tracker.LastHealthCheck,
			Uptime:          hc.calculateUptime(tracker),
		}
		tracker.mu.RUnlock()
	}
	
	return stats
}

// calculateUptime calculates node uptime based on health checks
func (hc *HealthChecker) calculateUptime(tracker *NodeConnectionTracker) time.Duration {
	// This is a simplified calculation
	// In practice, you'd want to track state changes more precisely
	if tracker.IsHealthy {
		return time.Since(tracker.LastHealthCheck)
	}
	return 0
}

// HealthStats represents health statistics for a node
type HealthStats struct {
	NodeID          string        `json:"node_id"`
	IsHealthy       bool          `json:"is_healthy"`
	FailureCount    int           `json:"failure_count"`
	LastHealthCheck time.Time     `json:"last_health_check"`
	Uptime          time.Duration `json:"uptime"`
}

// ClusterHealthChecker provides additional cluster-specific health checks
type ClusterHealthChecker struct {
	*HealthChecker
	clusterManager *ClusterManager
}

// NewClusterHealthChecker creates a cluster-aware health checker
func NewClusterHealthChecker(interval, timeout time.Duration, clusterManager *ClusterManager) *ClusterHealthChecker {
	return &ClusterHealthChecker{
		HealthChecker:  NewHealthChecker(interval, timeout),
		clusterManager: clusterManager,
	}
}

// performClusterHealthCheck performs cluster-specific health checks
func (chc *ClusterHealthChecker) performClusterHealthCheck(tracker *NodeConnectionTracker) {
	// Basic health check first
	chc.checkNodeHealth(tracker)
	
	if !tracker.IsHealthy {
		return
	}
	
	// Additional cluster-specific checks
	chc.checkClusterState(tracker)
	chc.checkSlotCoverage(tracker)
}

// checkClusterState checks if the node reports cluster state as OK
func (chc *ClusterHealthChecker) checkClusterState(tracker *NodeConnectionTracker) {
	address := net.JoinHostPort(tracker.Host, fmt.Sprintf("%d", tracker.Port))
	
	conn, err := net.DialTimeout("tcp", address, chc.checkTimeout)
	if err != nil {
		return
	}
	defer conn.Close()
	
	// Send CLUSTER INFO command
	_, err = conn.Write([]byte("*2\r\n$7\r\nCLUSTER\r\n$4\r\nINFO\r\n"))
	if err != nil {
		return
	}
	
	conn.SetReadDeadline(time.Now().Add(chc.checkTimeout))
	
	buffer := make([]byte, 4096)
	n, err := conn.Read(buffer)
	if err != nil {
		return
	}
	
	response := string(buffer[:n])
	
	// Parse cluster info
	lines := strings.Split(response, "\r\n")
	for _, line := range lines {
		if strings.HasPrefix(line, "cluster_state:") {
			state := strings.TrimPrefix(line, "cluster_state:")
			if state != "ok" {
				tracker.mu.Lock()
				tracker.IsHealthy = false
				tracker.mu.Unlock()
				fmt.Printf("Redis node %s:%d cluster state is %s\n", tracker.Host, tracker.Port, state)
			}
			break
		}
	}
}

// checkSlotCoverage checks if the node has its expected slot assignments
func (chc *ClusterHealthChecker) checkSlotCoverage(tracker *NodeConnectionTracker) {
	address := net.JoinHostPort(tracker.Host, fmt.Sprintf("%d", tracker.Port))
	
	conn, err := net.DialTimeout("tcp", address, chc.checkTimeout)
	if err != nil {
		return
	}
	defer conn.Close()
	
	// Send CLUSTER NODES command
	_, err = conn.Write([]byte("*2\r\n$7\r\nCLUSTER\r\n$5\r\nNODES\r\n"))
	if err != nil {
		return
	}
	
	conn.SetReadDeadline(time.Now().Add(chc.checkTimeout))
	
	buffer := make([]byte, 8192)
	n, err := conn.Read(buffer)
	if err != nil {
		return
	}
	
	response := string(buffer[:n])
	
	// Parse cluster nodes output to get topology information
	if chc.clusterManager != nil {
		chc.parseAndUpdateTopology(response)
	}
}

// parseAndUpdateTopology parses CLUSTER NODES output and updates topology
func (chc *ClusterHealthChecker) parseAndUpdateTopology(nodesOutput string) {
	nodes := make(map[string]*NodeInfo)
	
	lines := strings.Split(nodesOutput, "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "$") || strings.HasPrefix(line, "+") {
			continue
		}
		
		fields := strings.Fields(line)
		if len(fields) < 8 {
			continue
		}
		
		nodeID := fields[0]
		hostPort := fields[1]
		flags := strings.Split(fields[2], ",")
		
		// Parse host:port
		parts := strings.Split(hostPort, ":")
		if len(parts) < 2 {
			continue
		}
		
		host := parts[0]
		port := 6379 // default
		if len(parts) > 1 {
			fmt.Sscanf(parts[1], "%d", &port)
		}
		
		// Parse slot ranges
		var slots []SlotRange
		for i := 8; i < len(fields); i++ {
			slotField := fields[i]
			if strings.Contains(slotField, "-") {
				// Slot range
				rangeParts := strings.Split(slotField, "-")
				if len(rangeParts) == 2 {
					var start, end int
					fmt.Sscanf(rangeParts[0], "%d", &start)
					fmt.Sscanf(rangeParts[1], "%d", &end)
					slots = append(slots, SlotRange{Start: start, End: end})
				}
			} else {
				// Single slot
				var slot int
				if fmt.Sscanf(slotField, "%d", &slot) == 1 {
					slots = append(slots, SlotRange{Start: slot, End: slot})
				}
			}
		}
		
		nodes[nodeID] = &NodeInfo{
			ID:       nodeID,
			Host:     host,
			Port:     port,
			Flags:    flags,
			Slots:    slots,
			LastSeen: time.Now(),
		}
	}
	
	// Update cluster topology
	if len(nodes) > 0 {
		chc.clusterManager.UpdateTopology(nodes)
	}
}