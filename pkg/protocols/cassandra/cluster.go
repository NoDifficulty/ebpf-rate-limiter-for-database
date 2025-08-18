package cassandra

import (
	"context"
	"crypto/rand"
	"fmt"
	"hash/fnv"
	"math"
	"math/big"
	"math/rand"
	"net"
	"sort"
	"sync"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// ClusterManager manages Cassandra cluster nodes and topology
type ClusterManager struct {
	config           *ClusterConfig
	nodes            map[string]*ClusterNode
	tokenRing        *TokenRing
	nodeSelector     *NodeSelector
	connectionPool   *ConnectionPool
	healthChecker    *ClusterHealthChecker
	mu               sync.RWMutex
	ctx              context.Context
	cancel           context.CancelFunc
}

// ClusterNode represents a node in the Cassandra cluster
type ClusterNode struct {
	Config              *NodeConfig
	ID                  string
	Host                string
	Port                int
	Role                NodeRole
	IsHealthy           bool
	LastHealthCheck     time.Time
	ActiveConnections   int
	MaxConnections      int
	TotalQueries        int64
	FailureCount        int
	TokenRanges         []TokenRange
	Token               int64
	Datacenter          string
	Rack                string
	IsCoordinator       bool
	IsSeed              bool
	LastContactTime     time.Time
	AverageLatency      time.Duration
	Load                float64
	CPUUsage            float64
	MemoryUsage         float64
	DiskUsage           float64
	NetworkUtilization  float64
	mu                  sync.RWMutex
}

// TokenRing manages the consistent hash ring for token-aware routing
type TokenRing struct {
	tokens     []int64
	tokenNodes map[int64]string
	replication int
	mu         sync.RWMutex
}

// NodeSelector implements various node selection strategies
type NodeSelector struct {
	strategy           RoutingStrategy
	loadBalancingMode  LoadBalancingMode
	datacenterAware    bool
	rackAware          bool
	localDatacenter    string
	roundRobinCounter  int64
	mu                 sync.RWMutex
}

// ConnectionPool manages connection pooling for cluster nodes
type ConnectionPool struct {
	pools          map[string]*NodeConnectionPool
	maxConnections int
	poolSize       int
	idleTimeout    time.Duration
	mu             sync.RWMutex
}

// NodeConnectionPool represents a connection pool for a specific node
type NodeConnectionPool struct {
	nodeID         string
	connections    []interfaces.Connection
	activeCount    int
	maxConnections int
	lastUsed       time.Time
	mu             sync.RWMutex
}

// ClusterHealthChecker monitors cluster health
type ClusterHealthChecker struct {
	interval       time.Duration
	timeout        time.Duration
	maxFailures    int
	clusterManager *ClusterManager
	mu             sync.RWMutex
}

// ClusterStats represents cluster statistics
type ClusterStats struct {
	TotalNodes       int                    `json:"total_nodes"`
	HealthyNodes     int                    `json:"healthy_nodes"`
	UnhealthyNodes   int                    `json:"unhealthy_nodes"`
	TotalConnections int                    `json:"total_connections"`
	Coordinators     int                    `json:"coordinators"`
	Seeds            int                    `json:"seeds"`
	Datacenters      map[string]int         `json:"datacenters"`
	NodeStats        map[string]*NodeStats  `json:"node_stats"`
	TokenDistribution map[string][]TokenRange `json:"token_distribution"`
	LoadDistribution map[string]float64     `json:"load_distribution"`
}

// NodeStats represents statistics for a specific node
type NodeStats struct {
	NodeID            string        `json:"node_id"`
	Host              string        `json:"host"`
	Port              int           `json:"port"`
	Role              NodeRole      `json:"role"`
	IsHealthy         bool          `json:"is_healthy"`
	ActiveConnections int           `json:"active_connections"`
	MaxConnections    int           `json:"max_connections"`
	TotalQueries      int64         `json:"total_queries"`
	FailureCount      int           `json:"failure_count"`
	LastHealthCheck   time.Time     `json:"last_health_check"`
	AverageLatency    time.Duration `json:"average_latency"`
	Load              float64       `json:"load"`
	CPUUsage          float64       `json:"cpu_usage"`
	MemoryUsage       float64       `json:"memory_usage"`
	Datacenter        string        `json:"datacenter"`
	Rack              string        `json:"rack"`
	TokenCount        int           `json:"token_count"`
}

// NewClusterManager creates a new Cassandra cluster manager
func NewClusterManager(config *ClusterConfig) *ClusterManager {
	if config == nil {
		config = DefaultClusterConfig()
	}

	ctx, cancel := context.WithCancel(context.Background())

	cm := &ClusterManager{
		config:         config,
		nodes:          make(map[string]*ClusterNode),
		tokenRing:      NewTokenRing(config.ReplicationFactor),
		nodeSelector:   NewNodeSelector(RoutingStrategyTokenAware, LoadBalancingModeAdaptive),
		connectionPool: NewConnectionPool(config.MaxConnPerNode, config.PoolSize, config.IdleTimeout),
		ctx:            ctx,
		cancel:         cancel,
	}

	cm.healthChecker = NewClusterHealthChecker(
		config.HealthCheckInterval,
		config.HealthCheckTimeout,
		config.MaxFailures,
		cm,
	)

	// Initialize nodes from configuration
	cm.initializeNodes()

	return cm
}

// NewTokenRing creates a new token ring
func NewTokenRing(replication int) *TokenRing {
	return &TokenRing{
		tokens:      make([]int64, 0),
		tokenNodes:  make(map[int64]string),
		replication: replication,
	}
}

// NewNodeSelector creates a new node selector
func NewNodeSelector(strategy RoutingStrategy, loadBalancing LoadBalancingMode) *NodeSelector {
	return &NodeSelector{
		strategy:          strategy,
		loadBalancingMode: loadBalancing,
		datacenterAware:   true,
		rackAware:         false,
		localDatacenter:   "datacenter1",
	}
}

// NewConnectionPool creates a new connection pool
func NewConnectionPool(maxConnections, poolSize int, idleTimeout time.Duration) *ConnectionPool {
	return &ConnectionPool{
		pools:          make(map[string]*NodeConnectionPool),
		maxConnections: maxConnections,
		poolSize:       poolSize,
		idleTimeout:    idleTimeout,
	}
}

// NewClusterHealthChecker creates a new cluster health checker
func NewClusterHealthChecker(interval, timeout time.Duration, maxFailures int, cm *ClusterManager) *ClusterHealthChecker {
	return &ClusterHealthChecker{
		interval:       interval,
		timeout:        timeout,
		maxFailures:    maxFailures,
		clusterManager: cm,
	}
}

// Start starts the cluster manager
func (cm *ClusterManager) Start(ctx context.Context) error {
	cm.ctx = ctx

	// Start health checker
	if err := cm.healthChecker.Start(ctx); err != nil {
		return fmt.Errorf("failed to start health checker: %w", err)
	}

	// Initialize token ring
	cm.initializeTokenRing()

	// Start periodic tasks
	go cm.runPeriodicTasks()

	return nil
}

// Stop stops the cluster manager
func (cm *ClusterManager) Stop() error {
	cm.cancel()

	// Stop health checker
	if err := cm.healthChecker.Stop(); err != nil {
		return fmt.Errorf("failed to stop health checker: %w", err)
	}

	return nil
}

// initializeNodes initializes cluster nodes from configuration
func (cm *ClusterManager) initializeNodes() {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	for _, nodeConfig := range cm.config.Nodes {
		node := &ClusterNode{
			Config:            &nodeConfig,
			ID:                nodeConfig.GetNodeID(),
			Host:              nodeConfig.Host,
			Port:              nodeConfig.Port,
			Role:              nodeConfig.Role,
			MaxConnections:    nodeConfig.MaxConnections,
			TokenRanges:       nodeConfig.TokenRanges,
			Token:             nodeConfig.Token,
			Datacenter:        nodeConfig.Datacenter,
			Rack:              nodeConfig.Rack,
			IsCoordinator:     nodeConfig.IsCoordinator,
			IsSeed:            nodeConfig.IsSeed,
			IsHealthy:         nodeConfig.Enabled,
			LastHealthCheck:   time.Now(),
			LastContactTime:   time.Now(),
		}

		// Generate token if not specified
		if node.Token == 0 {
			node.Token = cm.generateToken(node.ID)
		}

		cm.nodes[node.ID] = node

		// Create connection pool for node
		cm.connectionPool.createNodePool(node.ID, nodeConfig.MaxConnections)
	}
}

// initializeTokenRing initializes the token ring with node tokens
func (cm *ClusterManager) initializeTokenRing() {
	cm.tokenRing.mu.Lock()
	defer cm.tokenRing.mu.Unlock()

	// Clear existing tokens
	cm.tokenRing.tokens = cm.tokenRing.tokens[:0]
	cm.tokenRing.tokenNodes = make(map[int64]string)

	cm.mu.RLock()
	// Add tokens for each node
	for nodeID, node := range cm.nodes {
		if node.IsHealthy {
			cm.tokenRing.tokens = append(cm.tokenRing.tokens, node.Token)
			cm.tokenRing.tokenNodes[node.Token] = nodeID

			// Add tokens for token ranges
			for _, tokenRange := range node.TokenRanges {
				// Add multiple tokens within the range for better distribution
				steps := int64(10) // Number of virtual tokens per range
				step := (tokenRange.End - tokenRange.Start) / steps
				for i := int64(0); i < steps; i++ {
					token := tokenRange.Start + (i * step)
					cm.tokenRing.tokens = append(cm.tokenRing.tokens, token)
					cm.tokenRing.tokenNodes[token] = nodeID
				}
			}
		}
	}
	cm.mu.RUnlock()

	// Sort tokens for binary search
	sort.Slice(cm.tokenRing.tokens, func(i, j int) bool {
		return cm.tokenRing.tokens[i] < cm.tokenRing.tokens[j]
	})
}

// generateToken generates a token for a node based on its ID
func (cm *ClusterManager) generateToken(nodeID string) int64 {
	h := fnv.New64a()
	h.Write([]byte(nodeID))
	hash := h.Sum64()
	
	// Convert to signed int64 and ensure it's in valid range
	token := int64(hash)
	if token < 0 {
		token = -token
	}
	
	// Ensure token is within Cassandra's token range
	return token % (1 << 63)
}

// SelectNode selects the best node for a connection or query
func (cm *ClusterManager) SelectNode(ctx context.Context, clientAddr net.Addr, query *CQLQuery) (string, error) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	if len(cm.nodes) == 0 {
		return "", fmt.Errorf("no nodes available")
	}

	// Get healthy nodes
	healthyNodes := cm.getHealthyNodes()
	if len(healthyNodes) == 0 {
		return "", fmt.Errorf("no healthy nodes available")
	}

	// Select node based on strategy
	return cm.nodeSelector.SelectNode(healthyNodes, clientAddr, query)
}

// SelectNodeForToken selects the appropriate node for a given token
func (cm *ClusterManager) SelectNodeForToken(token int64) (string, error) {
	cm.tokenRing.mu.RLock()
	defer cm.tokenRing.mu.RUnlock()

	if len(cm.tokenRing.tokens) == 0 {
		return "", fmt.Errorf("no tokens in ring")
	}

	// Find the first token >= target token
	idx := sort.Search(len(cm.tokenRing.tokens), func(i int) bool {
		return cm.tokenRing.tokens[i] >= token
	})

	// Wrap around if necessary
	if idx >= len(cm.tokenRing.tokens) {
		idx = 0
	}

	ringToken := cm.tokenRing.tokens[idx]
	nodeID, exists := cm.tokenRing.tokenNodes[ringToken]
	if !exists {
		return "", fmt.Errorf("no node found for token %d", ringToken)
	}

	return nodeID, nil
}

// SelectReplicaNodes selects replica nodes for a given token
func (cm *ClusterManager) SelectReplicaNodes(token int64, replicationFactor int) ([]string, error) {
	cm.tokenRing.mu.RLock()
	defer cm.tokenRing.mu.RUnlock()

	if len(cm.tokenRing.tokens) == 0 {
		return nil, fmt.Errorf("no tokens in ring")
	}

	replicas := make([]string, 0, replicationFactor)
	seenDatacenters := make(map[string]bool)

	// Find starting position
	startIdx := sort.Search(len(cm.tokenRing.tokens), func(i int) bool {
		return cm.tokenRing.tokens[i] >= token
	})

	// Collect replicas
	for i := 0; i < len(cm.tokenRing.tokens) && len(replicas) < replicationFactor; i++ {
		idx := (startIdx + i) % len(cm.tokenRing.tokens)
		ringToken := cm.tokenRing.tokens[idx]
		nodeID := cm.tokenRing.tokenNodes[ringToken]

		cm.mu.RLock()
		node, exists := cm.nodes[nodeID]
		cm.mu.RUnlock()

		if !exists || !node.IsHealthy {
			continue
		}

		// For datacenter-aware replication, ensure replicas are distributed
		if cm.nodeSelector.datacenterAware {
			if seenDatacenters[node.Datacenter] && len(seenDatacenters) < replicationFactor {
				continue
			}
			seenDatacenters[node.Datacenter] = true
		}

		// Avoid duplicates
		found := false
		for _, existing := range replicas {
			if existing == nodeID {
				found = true
				break
			}
		}

		if !found {
			replicas = append(replicas, nodeID)
		}
	}

	if len(replicas) == 0 {
		return nil, fmt.Errorf("no healthy replicas found")
	}

	return replicas, nil
}

// CanAcceptConnection checks if a node can accept a new connection
func (cm *ClusterManager) CanAcceptConnection(clientAddr net.Addr, nodeID string) (bool, string, error) {
	cm.mu.RLock()
	node, exists := cm.nodes[nodeID]
	cm.mu.RUnlock()

	if !exists {
		return false, "", fmt.Errorf("node %s not found", nodeID)
	}

	node.mu.RLock()
	canAccept := node.IsHealthy && node.ActiveConnections < node.MaxConnections
	node.mu.RUnlock()

	if !canAccept {
		// Try to find alternative node
		alternativeNode, err := cm.SelectNode(context.Background(), clientAddr, nil)
		if err != nil {
			return false, "", fmt.Errorf("no alternative node available: %w", err)
		}
		return true, alternativeNode, nil
	}

	return true, nodeID, nil
}

// RegisterConnection registers a new connection to a node
func (cm *ClusterManager) RegisterConnection(conn interfaces.Connection, nodeID string) error {
	cm.mu.RLock()
	node, exists := cm.nodes[nodeID]
	cm.mu.RUnlock()

	if !exists {
		return fmt.Errorf("node %s not found", nodeID)
	}

	node.mu.Lock()
	node.ActiveConnections++
	node.LastContactTime = time.Now()
	node.mu.Unlock()

	// Add to connection pool
	return cm.connectionPool.addConnection(nodeID, conn)
}

// UnregisterConnection unregisters a connection from a node
func (cm *ClusterManager) UnregisterConnection(connID, nodeID string) error {
	cm.mu.RLock()
	node, exists := cm.nodes[nodeID]
	cm.mu.RUnlock()

	if !exists {
		return fmt.Errorf("node %s not found", nodeID)
	}

	node.mu.Lock()
	if node.ActiveConnections > 0 {
		node.ActiveConnections--
	}
	node.mu.Unlock()

	// Remove from connection pool
	return cm.connectionPool.removeConnection(nodeID, connID)
}

// GetClusterStats returns comprehensive cluster statistics
func (cm *ClusterManager) GetClusterStats() *ClusterStats {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	stats := &ClusterStats{
		NodeStats:         make(map[string]*NodeStats),
		Datacenters:       make(map[string]int),
		TokenDistribution: make(map[string][]TokenRange),
		LoadDistribution:  make(map[string]float64),
	}

	totalConnections := 0
	healthyCount := 0
	coordinatorCount := 0
	seedCount := 0

	for nodeID, node := range cm.nodes {
		node.mu.RLock()
		
		nodeStats := &NodeStats{
			NodeID:            nodeID,
			Host:              node.Host,
			Port:              node.Port,
			Role:              node.Role,
			IsHealthy:         node.IsHealthy,
			ActiveConnections: node.ActiveConnections,
			MaxConnections:    node.MaxConnections,
			TotalQueries:      node.TotalQueries,
			FailureCount:      node.FailureCount,
			LastHealthCheck:   node.LastHealthCheck,
			AverageLatency:    node.AverageLatency,
			Load:              node.Load,
			CPUUsage:          node.CPUUsage,
			MemoryUsage:       node.MemoryUsage,
			Datacenter:        node.Datacenter,
			Rack:              node.Rack,
			TokenCount:        len(node.TokenRanges),
		}

		stats.NodeStats[nodeID] = nodeStats
		stats.TokenDistribution[nodeID] = node.TokenRanges
		stats.LoadDistribution[nodeID] = node.Load

		totalConnections += node.ActiveConnections
		stats.Datacenters[node.Datacenter]++

		if node.IsHealthy {
			healthyCount++
		}
		if node.IsCoordinator {
			coordinatorCount++
		}
		if node.IsSeed {
			seedCount++
		}

		node.mu.RUnlock()
	}

	stats.TotalNodes = len(cm.nodes)
	stats.HealthyNodes = healthyCount
	stats.UnhealthyNodes = stats.TotalNodes - healthyCount
	stats.TotalConnections = totalConnections
	stats.Coordinators = coordinatorCount
	stats.Seeds = seedCount

	return stats
}

// getTotalActiveConnections returns the total number of active connections
func (cm *ClusterManager) getTotalActiveConnections() int {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	total := 0
	for _, node := range cm.nodes {
		node.mu.RLock()
		total += node.ActiveConnections
		node.mu.RUnlock()
	}
	return total
}

// getHealthyNodes returns a list of healthy nodes
func (cm *ClusterManager) getHealthyNodes() []*ClusterNode {
	healthyNodes := make([]*ClusterNode, 0)
	for _, node := range cm.nodes {
		node.mu.RLock()
		if node.IsHealthy {
			healthyNodes = append(healthyNodes, node)
		}
		node.mu.RUnlock()
	}
	return healthyNodes
}

// runPeriodicTasks runs periodic maintenance tasks
func (cm *ClusterManager) runPeriodicTasks() {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-cm.ctx.Done():
			return
		case <-ticker.C:
			cm.performMaintenance()
		}
	}
}

// performMaintenance performs periodic maintenance tasks
func (cm *ClusterManager) performMaintenance() {
	// Update token ring
	cm.initializeTokenRing()

	// Clean up idle connections
	cm.connectionPool.cleanupIdleConnections()

	// Update node metrics
	cm.updateNodeMetrics()
}

// updateNodeMetrics updates node performance metrics
func (cm *ClusterManager) updateNodeMetrics() {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	for _, node := range cm.nodes {
		node.mu.Lock()
		
		// Calculate load based on connections and queries
		connectionLoad := float64(node.ActiveConnections) / float64(node.MaxConnections)
		queryLoad := math.Min(float64(node.TotalQueries)/1000.0, 1.0) // Normalize query count
		
		// Combine different load factors
		node.Load = (connectionLoad * 0.6) + (queryLoad * 0.4)
		
		// Simulate CPU and memory usage (in production, these would come from actual monitoring)
		if node.IsHealthy {
			node.CPUUsage = 0.1 + (rand.Float64() * 0.3) + (node.Load * 0.4)
			node.MemoryUsage = 0.2 + (rand.Float64() * 0.2) + (node.Load * 0.3)
		} else {
			node.CPUUsage = 0.0
			node.MemoryUsage = 0.0
		}
		
		node.mu.Unlock()
	}
}

// SelectNode implements node selection based on strategy
func (ns *NodeSelector) SelectNode(nodes []*ClusterNode, clientAddr net.Addr, query *CQLQuery) (string, error) {
	if len(nodes) == 0 {
		return "", fmt.Errorf("no nodes available")
	}

	switch ns.strategy {
	case RoutingStrategyTokenAware:
		return ns.selectTokenAwareNode(nodes, query)
	case RoutingStrategyDatacenterAware:
		return ns.selectDatacenterAwareNode(nodes)
	case RoutingStrategyRackAware:
		return ns.selectRackAwareNode(nodes)
	case RoutingStrategyLeastConnections:
		return ns.selectLeastConnectionsNode(nodes)
	case RoutingStrategyWeightedRoundRobin:
		return ns.selectWeightedRoundRobinNode(nodes)
	case RoutingStrategyLatencyBased:
		return ns.selectLatencyBasedNode(nodes)
	default:
		return ns.selectRoundRobinNode(nodes)
	}
}

// selectTokenAwareNode selects node based on token awareness
func (ns *NodeSelector) selectTokenAwareNode(nodes []*ClusterNode, query *CQLQuery) (string, error) {
	if query != nil && query.Keyspace != "" && query.Table != "" {
		// Calculate token for the query
		token := ns.calculateQueryToken(query)
		
		// Find the node responsible for this token
		for _, node := range nodes {
			if ns.nodeOwnsToken(node, token) {
				return node.ID, nil
			}
		}
	}
	
	// Fallback to least connections
	return ns.selectLeastConnectionsNode(nodes)
}

// selectDatacenterAwareNode selects node from local datacenter
func (ns *NodeSelector) selectDatacenterAwareNode(nodes []*ClusterNode) (string, error) {
	// First try local datacenter
	localNodes := make([]*ClusterNode, 0)
	for _, node := range nodes {
		if node.Datacenter == ns.localDatacenter {
			localNodes = append(localNodes, node)
		}
	}
	
	if len(localNodes) > 0 {
		return ns.selectLeastConnectionsNode(localNodes)
	}
	
	// Fallback to any datacenter
	return ns.selectLeastConnectionsNode(nodes)
}

// selectRackAwareNode selects node with rack awareness
func (ns *NodeSelector) selectRackAwareNode(nodes []*ClusterNode) (string, error) {
	// Group nodes by rack and select from different racks
	rackNodes := make(map[string][]*ClusterNode)
	for _, node := range nodes {
		rackNodes[node.Rack] = append(rackNodes[node.Rack], node)
	}
	
	// Select rack with least load
	var bestRack string
	var minLoad float64 = math.MaxFloat64
	
	for rack, rackNodeList := range rackNodes {
		totalLoad := 0.0
		for _, node := range rackNodeList {
			totalLoad += node.Load
		}
		avgLoad := totalLoad / float64(len(rackNodeList))
		
		if avgLoad < minLoad {
			minLoad = avgLoad
			bestRack = rack
		}
	}
	
	if bestRack != "" && len(rackNodes[bestRack]) > 0 {
		return ns.selectLeastConnectionsNode(rackNodes[bestRack])
	}
	
	return ns.selectLeastConnectionsNode(nodes)
}

// selectLeastConnectionsNode selects node with least connections
func (ns *NodeSelector) selectLeastConnectionsNode(nodes []*ClusterNode) (string, error) {
	var bestNode *ClusterNode
	minConnections := int(math.MaxInt32)
	
	for _, node := range nodes {
		node.mu.RLock()
		connections := node.ActiveConnections
		load := node.Load
		node.mu.RUnlock()
		
		// Consider both connections and overall load
		score := connections + int(load*100)
		if score < minConnections {
			minConnections = score
			bestNode = node
		}
	}
	
	if bestNode == nil {
		return "", fmt.Errorf("no suitable node found")
	}
	
	return bestNode.ID, nil
}

// selectWeightedRoundRobinNode selects node using weighted round robin
func (ns *NodeSelector) selectWeightedRoundRobinNode(nodes []*ClusterNode) (string, error) {
	if len(nodes) == 0 {
		return "", fmt.Errorf("no nodes available")
	}
	
	// Calculate total weight
	totalWeight := 0.0
	for _, node := range nodes {
		if node.Config != nil {
			totalWeight += node.Config.Weight
		}
	}
	
	if totalWeight == 0 {
		return ns.selectRoundRobinNode(nodes)
	}
	
	// Generate random number
	randNum, _ := rand.Int(rand.Reader, big.NewInt(int64(totalWeight*1000)))
	target := float64(randNum.Int64()) / 1000.0
	
	// Select node based on weight
	current := 0.0
	for _, node := range nodes {
		if node.Config != nil {
			current += node.Config.Weight
			if current >= target {
				return node.ID, nil
			}
		}
	}
	
	// Fallback to first node
	return nodes[0].ID, nil
}

// selectLatencyBasedNode selects node with lowest latency
func (ns *NodeSelector) selectLatencyBasedNode(nodes []*ClusterNode) (string, error) {
	var bestNode *ClusterNode
	minLatency := time.Duration(math.MaxInt64)
	
	for _, node := range nodes {
		node.mu.RLock()
		latency := node.AverageLatency
		node.mu.RUnlock()
		
		if latency > 0 && latency < minLatency {
			minLatency = latency
			bestNode = node
		}
	}
	
	if bestNode == nil {
		return ns.selectLeastConnectionsNode(nodes)
	}
	
	return bestNode.ID, nil
}

// selectRoundRobinNode selects node using round robin
func (ns *NodeSelector) selectRoundRobinNode(nodes []*ClusterNode) (string, error) {
	ns.mu.Lock()
	defer ns.mu.Unlock()
	
	if len(nodes) == 0 {
		return "", fmt.Errorf("no nodes available")
	}
	
	index := int(ns.roundRobinCounter) % len(nodes)
	ns.roundRobinCounter++
	
	return nodes[index].ID, nil
}

// calculateQueryToken calculates token for a query
func (ns *NodeSelector) calculateQueryToken(query *CQLQuery) int64 {
	// Simple hash-based token calculation
	// In production, this would use proper Cassandra partitioning logic
	data := query.Keyspace + "." + query.Table
	h := fnv.New64a()
	h.Write([]byte(data))
	return int64(h.Sum64())
}

// nodeOwnsToken checks if a node owns a specific token
func (ns *NodeSelector) nodeOwnsToken(node *ClusterNode, token int64) bool {
	// Check if token falls within node's token ranges
	for _, tokenRange := range node.TokenRanges {
		if token >= tokenRange.Start && token <= tokenRange.End {
			return true
		}
	}
	
	// Also check primary token
	if node.Token == token {
		return true
	}
	
	return false
}

// Connection pool methods

// createNodePool creates a connection pool for a node
func (cp *ConnectionPool) createNodePool(nodeID string, maxConnections int) {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	
	cp.pools[nodeID] = &NodeConnectionPool{
		nodeID:         nodeID,
		connections:    make([]interfaces.Connection, 0, cp.poolSize),
		maxConnections: maxConnections,
		lastUsed:       time.Now(),
	}
}

// addConnection adds a connection to the pool
func (cp *ConnectionPool) addConnection(nodeID string, conn interfaces.Connection) error {
	cp.mu.RLock()
	pool, exists := cp.pools[nodeID]
	cp.mu.RUnlock()
	
	if !exists {
		return fmt.Errorf("no pool found for node %s", nodeID)
	}
	
	pool.mu.Lock()
	defer pool.mu.Unlock()
	
	if pool.activeCount >= pool.maxConnections {
		return fmt.Errorf("connection limit reached for node %s", nodeID)
	}
	
	pool.connections = append(pool.connections, conn)
	pool.activeCount++
	pool.lastUsed = time.Now()
	
	return nil
}

// removeConnection removes a connection from the pool
func (cp *ConnectionPool) removeConnection(nodeID, connID string) error {
	cp.mu.RLock()
	pool, exists := cp.pools[nodeID]
	cp.mu.RUnlock()
	
	if !exists {
		return fmt.Errorf("no pool found for node %s", nodeID)
	}
	
	pool.mu.Lock()
	defer pool.mu.Unlock()
	
	// Find and remove connection
	for i, conn := range pool.connections {
		if conn.ID == connID {
			pool.connections = append(pool.connections[:i], pool.connections[i+1:]...)
			if pool.activeCount > 0 {
				pool.activeCount--
			}
			break
		}
	}
	
	return nil
}

// cleanupIdleConnections removes idle connections
func (cp *ConnectionPool) cleanupIdleConnections() {
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	
	now := time.Now()
	for _, pool := range cp.pools {
		pool.mu.Lock()
		
		// Remove idle connections
		activeConnections := make([]interfaces.Connection, 0)
		for _, conn := range pool.connections {
			if now.Sub(conn.LastActivity) < cp.idleTimeout {
				activeConnections = append(activeConnections, conn)
			}
		}
		
		pool.connections = activeConnections
		pool.activeCount = len(activeConnections)
		
		pool.mu.Unlock()
	}
}

// Health checker methods

// Start starts the health checker
func (chc *ClusterHealthChecker) Start(ctx context.Context) error {
	go chc.runHealthChecks(ctx)
	return nil
}

// Stop stops the health checker
func (chc *ClusterHealthChecker) Stop() error {
	return nil
}

// runHealthChecks runs periodic health checks
func (chc *ClusterHealthChecker) runHealthChecks(ctx context.Context) {
	ticker := time.NewTicker(chc.interval)
	defer ticker.Stop()
	
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			chc.performHealthChecks()
		}
	}
}

// performHealthChecks performs health checks on all nodes
func (chc *ClusterHealthChecker) performHealthChecks() {
	chc.clusterManager.mu.RLock()
	nodes := make([]*ClusterNode, 0, len(chc.clusterManager.nodes))
	for _, node := range chc.clusterManager.nodes {
		nodes = append(nodes, node)
	}
	chc.clusterManager.mu.RUnlock()
	
	for _, node := range nodes {
		go chc.checkNodeHealth(node)
	}
}

// checkNodeHealth checks the health of a specific node
func (chc *ClusterHealthChecker) checkNodeHealth(node *ClusterNode) {
	ctx, cancel := context.WithTimeout(context.Background(), chc.timeout)
	defer cancel()
	
	healthy := chc.pingNode(ctx, node)
	
	node.mu.Lock()
	previouslyHealthy := node.IsHealthy
	node.LastHealthCheck = time.Now()
	
	if healthy {
		node.IsHealthy = true
		node.FailureCount = 0
	} else {
		node.FailureCount++
		if node.FailureCount >= chc.maxFailures {
			node.IsHealthy = false
		}
	}
	
	// Log health status changes
	if previouslyHealthy != node.IsHealthy {
		if node.IsHealthy {
			fmt.Printf("Node %s is now healthy\n", node.ID)
		} else {
			fmt.Printf("Node %s is now unhealthy (failures: %d)\n", node.ID, node.FailureCount)
		}
	}
	
	node.mu.Unlock()
}

// pingNode performs a simple connectivity check to a node
func (chc *ClusterHealthChecker) pingNode(ctx context.Context, node *ClusterNode) bool {
	// Simple TCP connection test
	dialer := &net.Dialer{
		Timeout: chc.timeout,
	}
	
	addr := fmt.Sprintf("%s:%d", node.Host, node.Port)
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return false
	}
	defer conn.Close()
	
	return true
}