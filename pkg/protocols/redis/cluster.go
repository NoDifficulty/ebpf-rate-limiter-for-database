package redis

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// ClusterManager manages Redis cluster connections and topology
type ClusterManager struct {
	// Configuration
	config *ClusterConfig
	
	// Topology information
	topology *ClusterTopology
	
	// Connection tracking per node
	nodeConnections map[string]*NodeConnectionTracker
	
	// Total connection tracking
	totalConnections map[string]*ConnectionTracker
	
	// Synchronization
	mu sync.RWMutex
	
	// Health monitoring
	healthChecker *HealthChecker
	
	// Rate limiting policies
	rateLimitPolicies map[string]*RateLimitPolicy
	
	// Slot to node mapping cache
	slotCache map[int]string
	slotCacheMu sync.RWMutex
}

// ClusterConfig represents Redis cluster configuration
type ClusterConfig struct {
	// Node configuration
	Nodes               []NodeConfig      `json:"nodes"`
	MaxTotalConnections int               `json:"max_total_connections"`
	MaxConnPerNode      int               `json:"max_conn_per_node"`
	
	// Cluster behavior
	EnableClusterMode   bool              `json:"enable_cluster_mode"`
	SlotRefreshInterval time.Duration     `json:"slot_refresh_interval"`
	MaxRedirections     int               `json:"max_redirections"`
	
	// Connection pooling
	ConnectionPooling   bool              `json:"connection_pooling"`
	PoolSize            int               `json:"pool_size"`
	IdleTimeout         time.Duration     `json:"idle_timeout"`
	ConnectTimeout      time.Duration     `json:"connect_timeout"`
	
	// Health monitoring
	HealthCheckInterval time.Duration     `json:"health_check_interval"`
	HealthCheckTimeout  time.Duration     `json:"health_check_timeout"`
	MaxFailures         int               `json:"max_failures"`
	
	// Rate limiting
	RateLimitingEnabled bool              `json:"rate_limiting_enabled"`
	DefaultRateLimit    int               `json:"default_rate_limit"`
	BurstLimit          int               `json:"burst_limit"`
	
	// Replication
	ReadFromReplicas    bool              `json:"read_from_replicas"`
	ReplicaReadOnly     bool              `json:"replica_read_only"`
}

// NodeConfig represents configuration for a Redis cluster node
type NodeConfig struct {
	Host               string            `json:"host"`
	Port               int               `json:"port"`
	MaxConnections     int               `json:"max_connections"`
	Role               NodeRole          `json:"role"`
	Priority           int               `json:"priority"`
	Tags               map[string]string `json:"tags"`
	Enabled            bool              `json:"enabled"`
	Weight             float64           `json:"weight"`
}

// NodeConnectionTracker tracks connections for a specific node
type NodeConnectionTracker struct {
	NodeID             string            `json:"node_id"`
	Host               string            `json:"host"`
	Port               int               `json:"port"`
	Role               NodeRole          `json:"role"`
	MaxConnections     int               `json:"max_connections"`
	ActiveConnections  map[string]*ConnectionInfo `json:"active_connections"`
	QueuedRequests     int               `json:"queued_requests"`
	TotalRequests      int64             `json:"total_requests"`
	RejectedRequests   int64             `json:"rejected_requests"`
	RedirectedRequests int64             `json:"redirected_requests"`
	LastHealthCheck    time.Time         `json:"last_health_check"`
	IsHealthy          bool              `json:"is_healthy"`
	FailureCount       int               `json:"failure_count"`
	SlotRanges         []SlotRange       `json:"slot_ranges"`
	mu                 sync.RWMutex
}

// ConnectionTracker tracks overall connection statistics per client
type ConnectionTracker struct {
	ClientAddr         net.Addr          `json:"client_addr"`
	ConnectionCount    int               `json:"connection_count"`
	LastActivity       time.Time         `json:"last_activity"`
	RateLimitTokens    int               `json:"rate_limit_tokens"`
	LastTokenRefill    time.Time         `json:"last_token_refill"`
	PreferredNodes     []string          `json:"preferred_nodes"`
	CommandStats       map[CommandType]int64 `json:"command_stats"`
}

// ConnectionInfo represents information about a single connection
type ConnectionInfo struct {
	ID                 string            `json:"id"`
	ClientAddr         net.Addr          `json:"client_addr"`
	NodeAddr           net.Addr          `json:"node_addr"`
	StartTime          time.Time         `json:"start_time"`
	LastActivity       time.Time         `json:"last_activity"`
	IsAuthenticated    bool              `json:"is_authenticated"`
	Username           string            `json:"username"`
	Database           int               `json:"database"`
	IsReadOnly         bool              `json:"is_readonly"`
	ConnectionState    *ConnectionState  `json:"connection_state"`
	CommandCount       int64             `json:"command_count"`
	BytesRead          int64             `json:"bytes_read"`
	BytesWritten       int64             `json:"bytes_written"`
}

// RateLimitPolicy represents rate limiting policy for connections
type RateLimitPolicy struct {
	MaxConnections     int               `json:"max_connections"`
	RateLimit          int               `json:"rate_limit"`        // commands per second
	BurstLimit         int               `json:"burst_limit"`
	WindowSize         time.Duration     `json:"window_size"`
	ClientPatterns     []string          `json:"client_patterns"`   // IP patterns or CIDR
	CommandPatterns    []string          `json:"command_patterns"`  // command name patterns
	KeyPatterns        []string          `json:"key_patterns"`      // key name patterns
	Priority           int               `json:"priority"`          // higher number = higher priority
	NodeRestrictions   []string          `json:"node_restrictions"` // limit to specific nodes
}

// NewClusterManager creates a new Redis cluster manager
func NewClusterManager(config *ClusterConfig) *ClusterManager {
	cm := &ClusterManager{
		config:            config,
		topology:          &ClusterTopology{
			Nodes:        make(map[string]*NodeInfo),
			SlotMap:      make(map[int]string),
			MasterNodes:  make([]string, 0),
			ReplicaNodes: make([]string, 0),
		},
		nodeConnections:   make(map[string]*NodeConnectionTracker),
		totalConnections:  make(map[string]*ConnectionTracker),
		rateLimitPolicies: make(map[string]*RateLimitPolicy),
		slotCache:         make(map[int]string),
	}
	
	// Initialize node trackers
	for _, nodeConfig := range config.Nodes {
		if nodeConfig.Enabled {
			nodeID := fmt.Sprintf("%s:%d", nodeConfig.Host, nodeConfig.Port)
			cm.nodeConnections[nodeID] = &NodeConnectionTracker{
				NodeID:            nodeID,
				Host:              nodeConfig.Host,
				Port:              nodeConfig.Port,
				Role:              nodeConfig.Role,
				MaxConnections:    nodeConfig.MaxConnections,
				ActiveConnections: make(map[string]*ConnectionInfo),
				IsHealthy:         true,
				SlotRanges:        make([]SlotRange, 0),
			}
		}
	}
	
	// Initialize health checker
	cm.healthChecker = NewHealthChecker(config.HealthCheckInterval, config.HealthCheckTimeout)
	
	return cm
}

// CanAcceptConnection checks if a new connection can be accepted
func (cm *ClusterManager) CanAcceptConnection(clientAddr net.Addr, key string) (bool, string, error) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	
	// Check total connection limit
	totalActive := cm.getTotalActiveConnections()
	if totalActive >= cm.config.MaxTotalConnections {
		return false, "", fmt.Errorf("maximum total connections reached: %d", cm.config.MaxTotalConnections)
	}
	
	// Determine target node based on key (if provided)
	var targetNode string
	var err error
	
	if key != "" && cm.config.EnableClusterMode {
		targetNode, err = cm.getNodeForKey(key)
		if err != nil {
			return false, "", fmt.Errorf("failed to route key: %w", err)
		}
	} else {
		// Select node using load balancing
		targetNode, err = cm.selectNode(clientAddr)
		if err != nil {
			return false, "", err
		}
	}
	
	// Check node-specific limits
	nodeTracker, exists := cm.nodeConnections[targetNode]
	if !exists {
		return false, "", fmt.Errorf("node not found: %s", targetNode)
	}
	
	nodeTracker.mu.RLock()
	defer nodeTracker.mu.RUnlock()
	
	if !nodeTracker.IsHealthy {
		return false, "", fmt.Errorf("node is unhealthy: %s", targetNode)
	}
	
	if len(nodeTracker.ActiveConnections) >= nodeTracker.MaxConnections {
		return false, "", fmt.Errorf("maximum connections reached for node %s: %d", targetNode, nodeTracker.MaxConnections)
	}
	
	// Check rate limiting
	if cm.config.RateLimitingEnabled {
		allowed, err := cm.checkRateLimit(clientAddr)
		if err != nil {
			return false, "", err
		}
		if !allowed {
			return false, "", fmt.Errorf("rate limit exceeded for client: %s", clientAddr.String())
		}
	}
	
	return true, targetNode, nil
}

// RegisterConnection registers a new connection
func (cm *ClusterManager) RegisterConnection(conn interfaces.Connection, targetNode string) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	
	nodeTracker, exists := cm.nodeConnections[targetNode]
	if !exists {
		return fmt.Errorf("node not found: %s", targetNode)
	}
	
	nodeTracker.mu.Lock()
	defer nodeTracker.mu.Unlock()
	
	// Create connection info
	connInfo := &ConnectionInfo{
		ID:              conn.ID,
		ClientAddr:      conn.ClientAddr,
		NodeAddr:        conn.ServerAddr,
		StartTime:       conn.StartTime,
		LastActivity:    time.Now(),
		IsAuthenticated: false,
		Database:        0,
		IsReadOnly:      false,
		ConnectionState: &ConnectionState{
			Database:        0,
			ProtocolVersion: 2,
		},
	}
	
	nodeTracker.ActiveConnections[conn.ID] = connInfo
	nodeTracker.TotalRequests++
	
	// Update client connection tracking
	clientKey := conn.ClientAddr.String()
	if tracker, exists := cm.totalConnections[clientKey]; exists {
		tracker.ConnectionCount++
		tracker.LastActivity = time.Now()
		tracker.PreferredNodes = append(tracker.PreferredNodes, targetNode)
	} else {
		cm.totalConnections[clientKey] = &ConnectionTracker{
			ClientAddr:      conn.ClientAddr,
			ConnectionCount: 1,
			LastActivity:    time.Now(),
			RateLimitTokens: cm.config.DefaultRateLimit,
			LastTokenRefill: time.Now(),
			PreferredNodes:  []string{targetNode},
			CommandStats:    make(map[CommandType]int64),
		}
	}
	
	return nil
}

// UnregisterConnection removes a connection
func (cm *ClusterManager) UnregisterConnection(connID string, targetNode string) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	
	nodeTracker, exists := cm.nodeConnections[targetNode]
	if !exists {
		return fmt.Errorf("node not found: %s", targetNode)
	}
	
	nodeTracker.mu.Lock()
	defer nodeTracker.mu.Unlock()
	
	connInfo, exists := nodeTracker.ActiveConnections[connID]
	if !exists {
		return fmt.Errorf("connection not found: %s", connID)
	}
	
	delete(nodeTracker.ActiveConnections, connID)
	
	// Update client connection tracking
	clientKey := connInfo.ClientAddr.String()
	if tracker, exists := cm.totalConnections[clientKey]; exists {
		tracker.ConnectionCount--
		if tracker.ConnectionCount <= 0 {
			delete(cm.totalConnections, clientKey)
		}
	}
	
	return nil
}

// getNodeForKey determines which node should handle a key
func (cm *ClusterManager) getNodeForKey(key string) (string, error) {
	if !cm.config.EnableClusterMode {
		return cm.selectNode(nil)
	}
	
	slot := CalculateSlot(key)
	
	// Check slot cache first
	cm.slotCacheMu.RLock()
	if nodeID, exists := cm.slotCache[slot]; exists {
		cm.slotCacheMu.RUnlock()
		return nodeID, nil
	}
	cm.slotCacheMu.RUnlock()
	
	// Find node from topology
	if nodeID, exists := cm.topology.SlotMap[slot]; exists {
		// Update cache
		cm.slotCacheMu.Lock()
		cm.slotCache[slot] = nodeID
		cm.slotCacheMu.Unlock()
		return nodeID, nil
	}
	
	// If not found, try to find any healthy master node
	for nodeID, nodeTracker := range cm.nodeConnections {
		nodeTracker.mu.RLock()
		isHealthy := nodeTracker.IsHealthy
		role := nodeTracker.Role
		nodeTracker.mu.RUnlock()
		
		if isHealthy && role == NodeRoleMaster {
			return nodeID, nil
		}
	}
	
	return "", fmt.Errorf("no healthy master node available for slot %d", slot)
}

// selectNode selects a node using load balancing
func (cm *ClusterManager) selectNode(clientAddr net.Addr) (string, error) {
	var bestNode string
	var bestScore float64 = -1
	
	for nodeID, tracker := range cm.nodeConnections {
		tracker.mu.RLock()
		if !tracker.IsHealthy {
			tracker.mu.RUnlock()
			continue
		}
		
		// Calculate score based on current load
		loadFactor := float64(len(tracker.ActiveConnections)) / float64(tracker.MaxConnections)
		score := 1.0 - loadFactor // Lower load = higher score
		
		// Bonus for master nodes if cluster mode is enabled
		if cm.config.EnableClusterMode && tracker.Role == NodeRoleMaster {
			score += 0.1
		}
		
		tracker.mu.RUnlock()
		
		if score > bestScore {
			bestScore = score
			bestNode = nodeID
		}
	}
	
	if bestNode == "" {
		return "", fmt.Errorf("no healthy nodes available")
	}
	
	return bestNode, nil
}

// checkRateLimit checks if the client is within rate limits
func (cm *ClusterManager) checkRateLimit(clientAddr net.Addr) (bool, error) {
	clientKey := clientAddr.String()
	
	tracker, exists := cm.totalConnections[clientKey]
	if !exists {
		return true, nil // New client, allow
	}
	
	now := time.Now()
	
	// Refill tokens based on time elapsed
	elapsed := now.Sub(tracker.LastTokenRefill)
	tokensToAdd := int(elapsed.Seconds()) * cm.config.DefaultRateLimit
	tracker.RateLimitTokens += tokensToAdd
	
	if tracker.RateLimitTokens > cm.config.BurstLimit {
		tracker.RateLimitTokens = cm.config.BurstLimit
	}
	
	tracker.LastTokenRefill = now
	
	// Check if we have tokens available
	if tracker.RateLimitTokens > 0 {
		tracker.RateLimitTokens--
		return true, nil
	}
	
	return false, nil
}

// getTotalActiveConnections returns the total number of active connections
func (cm *ClusterManager) getTotalActiveConnections() int {
	total := 0
	for _, tracker := range cm.nodeConnections {
		tracker.mu.RLock()
		total += len(tracker.ActiveConnections)
		tracker.mu.RUnlock()
	}
	return total
}

// UpdateTopology updates the cluster topology
func (cm *ClusterManager) UpdateTopology(nodes map[string]*NodeInfo) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	
	// Update topology
	cm.topology.Nodes = nodes
	cm.topology.LastUpdated = time.Now()
	
	// Clear and rebuild slot map
	cm.topology.SlotMap = make(map[int]string)
	cm.topology.MasterNodes = make([]string, 0)
	cm.topology.ReplicaNodes = make([]string, 0)
	
	for nodeID, nodeInfo := range nodes {
		// Categorize nodes by role
		role, _, _ := ParseNodeFlags(nodeInfo.Flags)
		if role == NodeRoleMaster {
			cm.topology.MasterNodes = append(cm.topology.MasterNodes, nodeID)
		} else if role == NodeRoleReplica {
			cm.topology.ReplicaNodes = append(cm.topology.ReplicaNodes, nodeID)
		}
		
		// Update slot mappings
		for _, slotRange := range nodeInfo.Slots {
			for slot := slotRange.Start; slot <= slotRange.End; slot++ {
				cm.topology.SlotMap[slot] = nodeID
			}
		}
		
		// Update node tracker if it exists
		if tracker, exists := cm.nodeConnections[nodeID]; exists {
			tracker.mu.Lock()
			tracker.SlotRanges = nodeInfo.Slots
			tracker.mu.Unlock()
		}
	}
	
	// Clear slot cache to force refresh
	cm.slotCacheMu.Lock()
	cm.slotCache = make(map[int]string)
	cm.slotCacheMu.Unlock()
	
	return nil
}

// HandleRedirection handles MOVED/ASK cluster redirections
func (cm *ClusterManager) HandleRedirection(redirection *ClusterRedirection) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	
	switch redirection.Type {
	case "MOVED":
		// Update slot mapping permanently
		nodeID := fmt.Sprintf("%s:%d", redirection.Host, redirection.Port)
		cm.topology.SlotMap[redirection.Slot] = nodeID
		
		// Update slot cache
		cm.slotCacheMu.Lock()
		cm.slotCache[redirection.Slot] = nodeID
		cm.slotCacheMu.Unlock()
		
	case "ASK":
		// Temporary redirection, don't update permanent mappings
		// Just clear the cache entry to force fresh lookup
		cm.slotCacheMu.Lock()
		delete(cm.slotCache, redirection.Slot)
		cm.slotCacheMu.Unlock()
	}
	
	return nil
}

// GetClusterStats returns cluster statistics
func (cm *ClusterManager) GetClusterStats() *ClusterStats {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	
	stats := &ClusterStats{
		TotalConnections:    cm.getTotalActiveConnections(),
		MaxTotalConnections: cm.config.MaxTotalConnections,
		NodeStats:           make(map[string]*NodeStats),
		HealthyNodes:        0,
		TotalNodes:          len(cm.nodeConnections),
		MasterNodes:         len(cm.topology.MasterNodes),
		ReplicaNodes:        len(cm.topology.ReplicaNodes),
		SlotsAssigned:       len(cm.topology.SlotMap),
	}
	
	for nodeID, tracker := range cm.nodeConnections {
		tracker.mu.RLock()
		nodeStats := &NodeStats{
			NodeID:             nodeID,
			ActiveConnections:  len(tracker.ActiveConnections),
			MaxConnections:     tracker.MaxConnections,
			TotalRequests:      tracker.TotalRequests,
			RejectedRequests:   tracker.RejectedRequests,
			RedirectedRequests: tracker.RedirectedRequests,
			IsHealthy:          tracker.IsHealthy,
			Role:               tracker.Role,
			FailureCount:       tracker.FailureCount,
			LastHealthCheck:    tracker.LastHealthCheck,
			SlotCount:          len(tracker.SlotRanges),
		}
		stats.NodeStats[nodeID] = nodeStats
		
		if tracker.IsHealthy {
			stats.HealthyNodes++
		}
		tracker.mu.RUnlock()
	}
	
	return stats
}

// ClusterStats represents cluster statistics
type ClusterStats struct {
	TotalConnections    int                        `json:"total_connections"`
	MaxTotalConnections int                        `json:"max_total_connections"`
	NodeStats           map[string]*NodeStats      `json:"node_stats"`
	HealthyNodes        int                        `json:"healthy_nodes"`
	TotalNodes          int                        `json:"total_nodes"`
	MasterNodes         int                        `json:"master_nodes"`
	ReplicaNodes        int                        `json:"replica_nodes"`
	SlotsAssigned       int                        `json:"slots_assigned"`
}

// NodeStats represents statistics for a single node
type NodeStats struct {
	NodeID             string    `json:"node_id"`
	ActiveConnections  int       `json:"active_connections"`
	MaxConnections     int       `json:"max_connections"`
	TotalRequests      int64     `json:"total_requests"`
	RejectedRequests   int64     `json:"rejected_requests"`
	RedirectedRequests int64     `json:"redirected_requests"`
	IsHealthy          bool      `json:"is_healthy"`
	Role               NodeRole  `json:"role"`
	FailureCount       int       `json:"failure_count"`
	LastHealthCheck    time.Time `json:"last_health_check"`
	SlotCount          int       `json:"slot_count"`
}

// Start starts the cluster manager
func (cm *ClusterManager) Start(ctx context.Context) error {
	// Start health checker
	return cm.healthChecker.Start(ctx, cm.nodeConnections)
}

// Stop stops the cluster manager
func (cm *ClusterManager) Stop() error {
	return cm.healthChecker.Stop()
}

// GetNodeByID returns node information by ID
func (cm *ClusterManager) GetNodeByID(nodeID string) (*NodeConnectionTracker, bool) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	
	tracker, exists := cm.nodeConnections[nodeID]
	return tracker, exists
}

// GetHealthyMasterNodes returns a list of healthy master nodes
func (cm *ClusterManager) GetHealthyMasterNodes() []string {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	
	var healthyMasters []string
	for nodeID, tracker := range cm.nodeConnections {
		tracker.mu.RLock()
		if tracker.IsHealthy && tracker.Role == NodeRoleMaster {
			healthyMasters = append(healthyMasters, nodeID)
		}
		tracker.mu.RUnlock()
	}
	
	return healthyMasters
}

// GetHealthyReplicaNodes returns a list of healthy replica nodes
func (cm *ClusterManager) GetHealthyReplicaNodes() []string {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	
	var healthyReplicas []string
	for nodeID, tracker := range cm.nodeConnections {
		tracker.mu.RLock()
		if tracker.IsHealthy && tracker.Role == NodeRoleReplica {
			healthyReplicas = append(healthyReplicas, nodeID)
		}
		tracker.mu.RUnlock()
	}
	
	return healthyReplicas
}