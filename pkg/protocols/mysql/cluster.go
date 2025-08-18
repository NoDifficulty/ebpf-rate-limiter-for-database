package mysql

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// ClusterManager manages MySQL cluster nodes and their health
type ClusterManager struct {
	// Configuration
	config *ClusterConfig
	
	// Node management
	nodes     map[string]*NodeInfo
	nodesMu   sync.RWMutex
	
	// Health monitoring
	healthChecker *HealthChecker
	
	// Connection tracking
	connections map[string]*ConnectionInfo
	connMu      sync.RWMutex
	
	// Statistics
	stats      *ClusterStats
	statsMu    sync.RWMutex
	
	// Context for shutdown
	ctx    context.Context
	cancel context.CancelFunc
	
	// Channels
	healthUpdates chan *HealthUpdate
	
	// Synchronization
	started bool
	mu      sync.Mutex
}

// ConnectionInfo tracks individual connections
type ConnectionInfo struct {
	ID        string    `json:"id"`
	ClientIP  string    `json:"client_ip"`
	NodeID    string    `json:"node_id"`
	Database  string    `json:"database,omitempty"`
	User      string    `json:"user,omitempty"`
	StartTime time.Time `json:"start_time"`
	LastSeen  time.Time `json:"last_seen"`
	QueryCount int64    `json:"query_count"`
}

// HealthUpdate represents a health status update
type HealthUpdate struct {
	NodeID    string     `json:"node_id"`
	Status    NodeStatus `json:"status"`
	Latency   time.Duration `json:"latency"`
	Error     error      `json:"error,omitempty"`
	Timestamp time.Time  `json:"timestamp"`
}

// NewClusterManager creates a new MySQL cluster manager
func NewClusterManager(config *ClusterConfig) *ClusterManager {
	if config == nil {
		config = DefaultClusterConfig()
	}

	ctx, cancel := context.WithCancel(context.Background())

	cm := &ClusterManager{
		config:        config,
		nodes:         make(map[string]*NodeInfo),
		connections:   make(map[string]*ConnectionInfo),
		healthUpdates: make(chan *HealthUpdate, 100),
		ctx:           ctx,
		cancel:        cancel,
		stats: &ClusterStats{
			NodeStats:   make(map[string]*NodeStats),
			LastUpdated: time.Now(),
		},
	}

	// Initialize nodes from configuration
	cm.initializeNodes()

	// Create health checker
	cm.healthChecker = NewHealthChecker(cm, config)

	return cm
}

// DefaultClusterConfig returns default cluster configuration
func DefaultClusterConfig() *ClusterConfig {
	return &ClusterConfig{
		Nodes: []NodeConfig{
			{
				Host:           "localhost",
				Port:           3306,
				Role:           NodeRoleMaster,
				MaxConnections: 1000,
				Priority:       1,
				Weight:         1.0,
				Enabled:        true,
				ReadOnly:       false,
			},
		},
		MaxTotalConnections:     10000,
		MaxConnPerNode:          1000,
		EnableClusterMode:       true,
		HealthCheckInterval:     30 * time.Second,
		HealthCheckTimeout:      5 * time.Second,
		MaxFailures:             3,
		ConnectionPooling:       true,
		PoolSize:                100,
		IdleTimeout:             5 * time.Minute,
		ConnectTimeout:          10 * time.Second,
		ReadTimeout:             30 * time.Second,
		WriteTimeout:            30 * time.Second,
		RateLimitingEnabled:     true,
		DefaultRateLimit:        1000,
		BurstLimit:              2000,
		ReadWriteSplit:          true,
		PreferLocalRead:         false,
		AutoFailover:            true,
		FailoverTimeout:         30 * time.Second,
		ReplicationLagThreshold: 5 * time.Second,
	}
}

// Start starts the cluster manager
func (cm *ClusterManager) Start(ctx context.Context) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if cm.started {
		return fmt.Errorf("cluster manager already started")
	}

	// Start health checker
	if err := cm.healthChecker.Start(ctx); err != nil {
		return fmt.Errorf("failed to start health checker: %w", err)
	}

	// Start health update processor
	go cm.processHealthUpdates()

	// Start statistics updater
	go cm.updateStatistics()

	cm.started = true
	return nil
}

// Stop stops the cluster manager
func (cm *ClusterManager) Stop() error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if !cm.started {
		return nil
	}

	cm.cancel()

	// Stop health checker
	if err := cm.healthChecker.Stop(); err != nil {
		return fmt.Errorf("failed to stop health checker: %w", err)
	}

	cm.started = false
	return nil
}

// initializeNodes initializes cluster nodes from configuration
func (cm *ClusterManager) initializeNodes() {
	cm.nodesMu.Lock()
	defer cm.nodesMu.Unlock()

	for _, nodeConfig := range cm.config.Nodes {
		nodeID := fmt.Sprintf("%s:%d", nodeConfig.Host, nodeConfig.Port)
		
		nodeInfo := &NodeInfo{
			ID:                nodeID,
			Config:            &nodeConfig,
			Status:            NodeStatusOffline,
			LastSeen:          time.Time{},
			ActiveConnections: 0,
			TotalConnections:  0,
			FailureCount:      0,
			LastFailure:       time.Time{},
			Latency:           0,
			ReplicationLag:    0,
			Variables:         make(map[string]string),
			IsHealthy:         false,
		}

		cm.nodes[nodeID] = nodeInfo
	}
}

// GetHealthyNodes returns a list of healthy nodes
func (cm *ClusterManager) GetHealthyNodes() []*NodeInfo {
	cm.nodesMu.RLock()
	defer cm.nodesMu.RUnlock()

	var healthyNodes []*NodeInfo
	for _, node := range cm.nodes {
		if node.IsHealthy && node.Config.Enabled {
			healthyNodes = append(healthyNodes, node)
		}
	}

	return healthyNodes
}

// GetNodesByRole returns nodes with the specified role
func (cm *ClusterManager) GetNodesByRole(role NodeRole) []*NodeInfo {
	cm.nodesMu.RLock()
	defer cm.nodesMu.RUnlock()

	var nodes []*NodeInfo
	for _, node := range cm.nodes {
		if node.Config.Role == role && node.Config.Enabled {
			nodes = append(nodes, node)
		}
	}

	return nodes
}

// GetMasterNodes returns all master nodes
func (cm *ClusterManager) GetMasterNodes() []*NodeInfo {
	return cm.GetNodesByRole(NodeRoleMaster)
}

// GetSlaveNodes returns all slave nodes
func (cm *ClusterManager) GetSlaveNodes() []*NodeInfo {
	return cm.GetNodesByRole(NodeRoleSlave)
}

// GetReadOnlyNodes returns all read-only nodes
func (cm *ClusterManager) GetReadOnlyNodes() []*NodeInfo {
	return cm.GetNodesByRole(NodeRoleReadOnly)
}

// GetNodeByID returns a node by its ID
func (cm *ClusterManager) GetNodeByID(nodeID string) (*NodeInfo, bool) {
	cm.nodesMu.RLock()
	defer cm.nodesMu.RUnlock()

	node, exists := cm.nodes[nodeID]
	return node, exists
}

// CanAcceptConnection checks if the cluster can accept a new connection
func (cm *ClusterManager) CanAcceptConnection(clientAddr net.Addr, preferredNode string) (bool, string, error) {
	cm.nodesMu.RLock()
	defer cm.nodesMu.RUnlock()

	// Check global connection limit
	cm.statsMu.RLock()
	totalConnections := cm.stats.TotalConnections
	cm.statsMu.RUnlock()

	if totalConnections >= cm.config.MaxTotalConnections {
		return false, "", fmt.Errorf("global connection limit reached: %d/%d", 
			totalConnections, cm.config.MaxTotalConnections)
	}

	// If preferred node specified, check it first
	if preferredNode != "" {
		if node, exists := cm.nodes[preferredNode]; exists {
			if node.IsHealthy && node.ActiveConnections < node.Config.MaxConnections {
				return true, preferredNode, nil
			}
		}
	}

	// Find available node
	healthyNodes := cm.GetHealthyNodes()
	if len(healthyNodes) == 0 {
		return false, "", fmt.Errorf("no healthy nodes available")
	}

	// Find node with available capacity
	for _, node := range healthyNodes {
		if node.ActiveConnections < node.Config.MaxConnections {
			return true, node.ID, nil
		}
	}

	return false, "", fmt.Errorf("all nodes at capacity")
}

// RegisterConnection registers a new connection
func (cm *ClusterManager) RegisterConnection(conn interfaces.Connection, nodeID string) error {
	cm.connMu.Lock()
	defer cm.connMu.Unlock()

	connInfo := &ConnectionInfo{
		ID:        conn.ID,
		ClientIP:  conn.ClientAddr.String(),
		NodeID:    nodeID,
		StartTime: time.Now(),
		LastSeen:  time.Now(),
	}

	cm.connections[conn.ID] = connInfo

	// Update node statistics
	cm.nodesMu.Lock()
	if node, exists := cm.nodes[nodeID]; exists {
		node.ActiveConnections++
		node.TotalConnections++
	}
	cm.nodesMu.Unlock()

	return nil
}

// UnregisterConnection unregisters a connection
func (cm *ClusterManager) UnregisterConnection(connID string, nodeID string) error {
	cm.connMu.Lock()
	delete(cm.connections, connID)
	cm.connMu.Unlock()

	// Update node statistics
	cm.nodesMu.Lock()
	if node, exists := cm.nodes[nodeID]; exists {
		if node.ActiveConnections > 0 {
			node.ActiveConnections--
		}
	}
	cm.nodesMu.Unlock()

	return nil
}

// UpdateConnectionActivity updates connection activity
func (cm *ClusterManager) UpdateConnectionActivity(connID string) {
	cm.connMu.Lock()
	defer cm.connMu.Unlock()

	if conn, exists := cm.connections[connID]; exists {
		conn.LastSeen = time.Now()
		conn.QueryCount++
	}
}

// GetClusterStats returns current cluster statistics
func (cm *ClusterManager) GetClusterStats() *ClusterStats {
	cm.statsMu.RLock()
	defer cm.statsMu.RUnlock()

	// Create a copy of stats to avoid race conditions
	stats := &ClusterStats{
		TotalNodes:       cm.stats.TotalNodes,
		HealthyNodes:     cm.stats.HealthyNodes,
		MasterNodes:      cm.stats.MasterNodes,
		SlaveNodes:       cm.stats.SlaveNodes,
		TotalConnections: cm.stats.TotalConnections,
		TotalQueries:     cm.stats.TotalQueries,
		QueriesPerSecond: cm.stats.QueriesPerSecond,
		AverageLatency:   cm.stats.AverageLatency,
		NodeStats:        make(map[string]*NodeStats),
		LastUpdated:      cm.stats.LastUpdated,
	}

	// Copy node stats
	for nodeID, nodeStats := range cm.stats.NodeStats {
		stats.NodeStats[nodeID] = &NodeStats{
			NodeID:            nodeStats.NodeID,
			Role:              nodeStats.Role,
			Status:            nodeStats.Status,
			ActiveConnections: nodeStats.ActiveConnections,
			MaxConnections:    nodeStats.MaxConnections,
			TotalQueries:      nodeStats.TotalQueries,
			QueriesPerSecond:  nodeStats.QueriesPerSecond,
			Latency:           nodeStats.Latency,
			ReplicationLag:    nodeStats.ReplicationLag,
			ErrorCount:        nodeStats.ErrorCount,
			LastError:         nodeStats.LastError,
			IsHealthy:         nodeStats.IsHealthy,
			Load:              nodeStats.Load,
			CPUUsage:          nodeStats.CPUUsage,
			MemoryUsage:       nodeStats.MemoryUsage,
		}
	}

	return stats
}

// UpdateNodeHealth updates the health status of a node
func (cm *ClusterManager) UpdateNodeHealth(nodeID string, status NodeStatus, latency time.Duration, err error) {
	update := &HealthUpdate{
		NodeID:    nodeID,
		Status:    status,
		Latency:   latency,
		Error:     err,
		Timestamp: time.Now(),
	}

	select {
	case cm.healthUpdates <- update:
	default:
		// Channel full, skip update
	}
}

// processHealthUpdates processes health updates
func (cm *ClusterManager) processHealthUpdates() {
	for {
		select {
		case <-cm.ctx.Done():
			return
		case update := <-cm.healthUpdates:
			cm.handleHealthUpdate(update)
		}
	}
}

// handleHealthUpdate handles a single health update
func (cm *ClusterManager) handleHealthUpdate(update *HealthUpdate) {
	cm.nodesMu.Lock()
	defer cm.nodesMu.Unlock()

	node, exists := cm.nodes[update.NodeID]
	if !exists {
		return
	}

	// Update node status
	node.Status = update.Status
	node.LastSeen = update.Timestamp
	node.Latency = update.Latency

	if update.Error != nil {
		node.FailureCount++
		node.LastFailure = update.Timestamp
		node.IsHealthy = false
	} else {
		// Reset failure count on successful health check
		if node.FailureCount > 0 {
			node.FailureCount = 0
		}
		node.IsHealthy = (update.Status == NodeStatusOnline)
	}

	// Check if node should be marked as unhealthy
	if node.FailureCount >= cm.config.MaxFailures {
		node.IsHealthy = false
		node.Status = NodeStatusOffline
	}
}

// updateStatistics periodically updates cluster statistics
func (cm *ClusterManager) updateStatistics() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-cm.ctx.Done():
			return
		case <-ticker.C:
			cm.calculateStatistics()
		}
	}
}

// calculateStatistics calculates and updates cluster statistics
func (cm *ClusterManager) calculateStatistics() {
	cm.nodesMu.RLock()
	cm.connMu.RLock()

	totalNodes := len(cm.nodes)
	healthyNodes := 0
	masterNodes := 0
	slaveNodes := 0
	totalConnections := 0
	var totalLatency time.Duration
	latencyCount := 0

	nodeStats := make(map[string]*NodeStats)

	for nodeID, node := range cm.nodes {
		if node.IsHealthy {
			healthyNodes++
		}

		switch node.Config.Role {
		case NodeRoleMaster:
			masterNodes++
		case NodeRoleSlave:
			slaveNodes++
		}

		totalConnections += node.ActiveConnections

		if node.Latency > 0 {
			totalLatency += node.Latency
			latencyCount++
		}

		// Calculate node load
		load := float64(node.ActiveConnections) / float64(node.Config.MaxConnections)

		nodeStats[nodeID] = &NodeStats{
			NodeID:            nodeID,
			Role:              node.Config.Role,
			Status:            node.Status,
			ActiveConnections: node.ActiveConnections,
			MaxConnections:    node.Config.MaxConnections,
			TotalQueries:      node.TotalConnections,
			Latency:           node.Latency,
			ReplicationLag:    node.ReplicationLag,
			IsHealthy:         node.IsHealthy,
			Load:              load,
		}
	}

	cm.nodesMu.RUnlock()
	cm.connMu.RUnlock()

	// Calculate average latency
	var averageLatency time.Duration
	if latencyCount > 0 {
		averageLatency = totalLatency / time.Duration(latencyCount)
	}

	// Update statistics
	cm.statsMu.Lock()
	cm.stats.TotalNodes = totalNodes
	cm.stats.HealthyNodes = healthyNodes
	cm.stats.MasterNodes = masterNodes
	cm.stats.SlaveNodes = slaveNodes
	cm.stats.TotalConnections = totalConnections
	cm.stats.AverageLatency = averageLatency
	cm.stats.NodeStats = nodeStats
	cm.stats.LastUpdated = time.Now()
	cm.statsMu.Unlock()
}

// GetBestNode returns the best node for a given criteria
func (cm *ClusterManager) GetBestNode(criteria NodeSelectionCriteria) (*NodeInfo, error) {
	healthyNodes := cm.GetHealthyNodes()
	if len(healthyNodes) == 0 {
		return nil, fmt.Errorf("no healthy nodes available")
	}

	var bestNode *NodeInfo
	var bestScore float64

	for _, node := range healthyNodes {
		score := cm.calculateNodeScore(node, criteria)
		if bestNode == nil || score > bestScore {
			bestNode = node
			bestScore = score
		}
	}

	if bestNode == nil {
		return nil, fmt.Errorf("no suitable node found")
	}

	return bestNode, nil
}

// NodeSelectionCriteria defines criteria for node selection
type NodeSelectionCriteria struct {
	PreferRole        NodeRole
	MaxLatency        time.Duration
	MaxLoad           float64
	PreferLocal       bool
	ClientIP          string
	QueryType         QueryType
	RequireReadWrite  bool
}

// calculateNodeScore calculates a score for node selection
func (cm *ClusterManager) calculateNodeScore(node *NodeInfo, criteria NodeSelectionCriteria) float64 {
	score := 1.0

	// Role preference
	if criteria.PreferRole != "" && node.Config.Role == criteria.PreferRole {
		score += 2.0
	}

	// Latency factor
	if criteria.MaxLatency > 0 && node.Latency <= criteria.MaxLatency {
		score += 1.0
	} else if node.Latency > criteria.MaxLatency {
		score -= 1.0
	}

	// Load factor
	load := float64(node.ActiveConnections) / float64(node.Config.MaxConnections)
	if criteria.MaxLoad > 0 && load <= criteria.MaxLoad {
		score += 1.0
	} else if load > 0.8 {
		score -= 1.0
	}

	// Weight factor
	score *= node.Config.Weight

	// Priority factor
	score += float64(node.Config.Priority) * 0.1

	// Read-write requirement
	if criteria.RequireReadWrite && node.Config.ReadOnly {
		score = 0
	}

	return score
}

// getTotalActiveConnections returns the total number of active connections
func (cm *ClusterManager) getTotalActiveConnections() int {
	cm.nodesMu.RLock()
	defer cm.nodesMu.RUnlock()

	total := 0
	for _, node := range cm.nodes {
		total += node.ActiveConnections
	}
	return total
}