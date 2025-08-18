package cassandra

import (
	"context"
	"fmt"
	"hash/fnv"
	"net"
	"sync"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// ConnectionRouter handles routing of Cassandra connections and queries
type ConnectionRouter struct {
	clusterManager   *ClusterManager
	routingPolicy    *RoutingPolicy
	affinityMap      map[string]*ClientAffinity
	routingStats     *RoutingStats
	loadBalancer     *LoadBalancer
	tokenRouter      *TokenRouter
	consistencyRouter *ConsistencyRouter
	mu               sync.RWMutex
}

// ClientAffinity represents client affinity information
type ClientAffinity struct {
	ClientIP        string        `json:"client_ip"`
	PreferredNode   string        `json:"preferred_node"`
	LastUsed        time.Time     `json:"last_used"`
	ExpiresAt       time.Time     `json:"expires_at"`
	ConnectionCount int           `json:"connection_count"`
	SuccessCount    int           `json:"success_count"`
	FailureCount    int           `json:"failure_count"`
}

// RoutingDecision represents a routing decision
type RoutingDecision struct {
	TargetNode        string        `json:"target_node"`
	Strategy          string        `json:"strategy"`
	Reason            string        `json:"reason"`
	Confidence        float64       `json:"confidence"`
	AlternativeNodes  []string      `json:"alternative_nodes,omitempty"`
	TokenInfo         *TokenInfo    `json:"token_info,omitempty"`
	ConsistencyInfo   *ConsistencyInfo `json:"consistency_info,omitempty"`
	LoadInfo          *LoadInfo     `json:"load_info,omitempty"`
}

// TokenInfo represents token-based routing information
type TokenInfo struct {
	Token          int64    `json:"token"`
	TokenRange     *TokenRange `json:"token_range"`
	ReplicaNodes   []string `json:"replica_nodes"`
	PrimaryNode    string   `json:"primary_node"`
	IsTokenAware   bool     `json:"is_token_aware"`
}

// ConsistencyInfo represents consistency-level routing information
type ConsistencyInfo struct {
	Level               ConsistencyLevel `json:"level"`
	RequiredReplicas    int             `json:"required_replicas"`
	AvailableReplicas   int             `json:"available_replicas"`
	LocalReplicas       int             `json:"local_replicas"`
	RemoteReplicas      int             `json:"remote_replicas"`
	CanSatisfy          bool            `json:"can_satisfy"`
}

// LoadInfo represents load balancing information
type LoadInfo struct {
	NodeLoad          float64 `json:"node_load"`
	AvailableCapacity float64 `json:"available_capacity"`
	ConnectionRatio   float64 `json:"connection_ratio"`
	LatencyScore      float64 `json:"latency_score"`
	OverallScore      float64 `json:"overall_score"`
}

// RoutingStats represents routing statistics
type RoutingStats struct {
	TotalRoutingDecisions    int64                  `json:"total_routing_decisions"`
	RoutesByStrategy         map[string]int64       `json:"routes_by_strategy"`
	RoutesByNode             map[string]int64       `json:"routes_by_node"`
	AffinityHits             int64                  `json:"affinity_hits"`
	AffinityMisses           int64                  `json:"affinity_misses"`
	TokenAwareRoutes         int64                  `json:"token_aware_routes"`
	ConsistencyFailures      int64                  `json:"consistency_failures"`
	LoadBalancingDecisions   int64                  `json:"load_balancing_decisions"`
	FailoverEvents           int64                  `json:"failover_events"`
	AverageRoutingLatency    time.Duration          `json:"average_routing_latency"`
	RoutingLatencyHistogram  map[string]int64       `json:"routing_latency_histogram"`
	mu                       sync.RWMutex
}

// LoadBalancer handles load balancing decisions
type LoadBalancer struct {
	mode              LoadBalancingMode
	roundRobinCounter int64
	weightedNodes     []*WeightedNode
	mu                sync.RWMutex
}

// WeightedNode represents a node with weight information
type WeightedNode struct {
	NodeID    string
	Weight    float64
	Load      float64
	LastUsed  time.Time
}

// TokenRouter handles token-aware routing
type TokenRouter struct {
	clusterManager *ClusterManager
	tokenCache     map[string]int64
	cacheTimeout   time.Duration
	mu             sync.RWMutex
}

// ConsistencyRouter handles consistency-level aware routing
type ConsistencyRouter struct {
	clusterManager *ClusterManager
	replicationMap map[string][]string // keyspace -> replica nodes
	mu             sync.RWMutex
}

// NewConnectionRouter creates a new connection router
func NewConnectionRouter(clusterManager *ClusterManager, routingPolicy *RoutingPolicy) *ConnectionRouter {
	if routingPolicy == nil {
		routingPolicy = DefaultRoutingPolicy()
	}

	router := &ConnectionRouter{
		clusterManager:    clusterManager,
		routingPolicy:     routingPolicy,
		affinityMap:       make(map[string]*ClientAffinity),
		routingStats:      NewRoutingStats(),
		loadBalancer:      NewLoadBalancer(routingPolicy.LoadBalancing),
		tokenRouter:       NewTokenRouter(clusterManager),
		consistencyRouter: NewConsistencyRouter(clusterManager),
	}

	// Start periodic cleanup
	go router.runPeriodicTasks()

	return router
}

// NewRoutingStats creates new routing statistics
func NewRoutingStats() *RoutingStats {
	return &RoutingStats{
		RoutesByStrategy:        make(map[string]int64),
		RoutesByNode:            make(map[string]int64),
		RoutingLatencyHistogram: make(map[string]int64),
	}
}

// NewLoadBalancer creates a new load balancer
func NewLoadBalancer(mode LoadBalancingMode) *LoadBalancer {
	return &LoadBalancer{
		mode:          mode,
		weightedNodes: make([]*WeightedNode, 0),
	}
}

// NewTokenRouter creates a new token router
func NewTokenRouter(clusterManager *ClusterManager) *TokenRouter {
	return &TokenRouter{
		clusterManager: clusterManager,
		tokenCache:     make(map[string]int64),
		cacheTimeout:   5 * time.Minute,
	}
}

// NewConsistencyRouter creates a new consistency router
func NewConsistencyRouter(clusterManager *ClusterManager) *ConsistencyRouter {
	return &ConsistencyRouter{
		clusterManager: clusterManager,
		replicationMap: make(map[string][]string),
	}
}

// RouteConnection routes a new connection to an appropriate node
func (cr *ConnectionRouter) RouteConnection(ctx context.Context, clientAddr net.Addr, connRequest *interfaces.ConnectionRequest) (*RoutingDecision, error) {
	startTime := time.Now()
	defer func() {
		latency := time.Since(startTime)
		cr.recordRoutingLatency(latency)
	}()

	clientIP := extractClientIP(clientAddr)

	// Check client affinity first
	if cr.routingPolicy.Strategy == RoutingStrategyClientAffinity || 
	   (cr.routingPolicy.Strategy != RoutingStrategyClientAffinity && cr.hasValidAffinity(clientIP)) {
		if decision := cr.routeWithAffinity(clientIP); decision != nil {
			cr.recordRoutingDecision(decision)
			return decision, nil
		}
	}

	// Route based on strategy
	decision, err := cr.routeByStrategy(ctx, clientAddr, nil)
	if err != nil {
		return nil, err
	}

	// Update affinity for successful routing
	if decision.TargetNode != "" {
		cr.updateAffinity(clientIP, decision.TargetNode)
	}

	cr.recordRoutingDecision(decision)
	return decision, nil
}

// RouteQuery routes a query to an appropriate node
func (cr *ConnectionRouter) RouteQuery(ctx context.Context, clientAddr net.Addr, command *CassandraFrame) (*RoutingDecision, error) {
	startTime := time.Now()
	defer func() {
		latency := time.Since(startTime)
		cr.recordRoutingLatency(latency)
	}()

	// Extract query information
	var query *CQLQuery
	if command.Query != nil {
		query = command.Query
	}

	// Route based on strategy
	decision, err := cr.routeByStrategy(ctx, clientAddr, query)
	if err != nil {
		return nil, err
	}

	// Add query-specific routing information
	if query != nil {
		decision = cr.enhanceDecisionWithQueryInfo(decision, query, command.ConsistencyLevel)
	}

	cr.recordRoutingDecision(decision)
	return decision, nil
}

// routeByStrategy routes based on the configured strategy
func (cr *ConnectionRouter) routeByStrategy(ctx context.Context, clientAddr net.Addr, query *CQLQuery) (*RoutingDecision, error) {
	switch cr.routingPolicy.Strategy {
	case RoutingStrategyTokenAware:
		return cr.routeTokenAware(query)
	case RoutingStrategyDatacenterAware:
		return cr.routeDatacenterAware()
	case RoutingStrategyRackAware:
		return cr.routeRackAware()
	case RoutingStrategyConsistencyLevel:
		return cr.routeByConsistencyLevel(query)
	case RoutingStrategyQueryType:
		return cr.routeByQueryType(query)
	case RoutingStrategyKeyspace:
		return cr.routeByKeyspace(query)
	case RoutingStrategyLatencyBased:
		return cr.routeByLatency()
	case RoutingStrategyLeastConnections:
		return cr.routeByLeastConnections()
	case RoutingStrategyWeightedRoundRobin:
		return cr.routeWeightedRoundRobin()
	default:
		return cr.routeRoundRobin()
	}
}

// routeTokenAware implements token-aware routing
func (cr *ConnectionRouter) routeTokenAware(query *CQLQuery) (*RoutingDecision, error) {
	if query == nil || query.Keyspace == "" {
		// Fallback to load balancing for non-token queries
		return cr.routeByLoadBalancing()
	}

	// Calculate token for the query
	token := cr.tokenRouter.calculateQueryToken(query)
	
	// Find primary node for the token
	primaryNode, err := cr.clusterManager.SelectNodeForToken(token)
	if err != nil {
		return cr.routeByLoadBalancing()
	}

	// Get replica nodes
	replicaNodes, err := cr.clusterManager.SelectReplicaNodes(token, 3) // RF=3
	if err != nil {
		replicaNodes = []string{primaryNode}
	}

	// Check if primary node is healthy
	if cr.isNodeHealthy(primaryNode) {
		return &RoutingDecision{
			TargetNode:       primaryNode,
			Strategy:         "token_aware",
			Reason:           fmt.Sprintf("token-aware routing for token %d", token),
			Confidence:       0.95,
			AlternativeNodes: replicaNodes[1:], // Exclude primary from alternatives
			TokenInfo: &TokenInfo{
				Token:        token,
				ReplicaNodes: replicaNodes,
				PrimaryNode:  primaryNode,
				IsTokenAware: true,
			},
		}, nil
	}

	// Try replica nodes if primary is unhealthy
	for _, replicaNode := range replicaNodes {
		if cr.isNodeHealthy(replicaNode) {
			return &RoutingDecision{
				TargetNode:       replicaNode,
				Strategy:         "token_aware_replica",
				Reason:           fmt.Sprintf("token-aware routing to replica, primary %s unhealthy", primaryNode),
				Confidence:       0.85,
				AlternativeNodes: removeFromSlice(replicaNodes, replicaNode),
				TokenInfo: &TokenInfo{
					Token:        token,
					ReplicaNodes: replicaNodes,
					PrimaryNode:  primaryNode,
					IsTokenAware: true,
				},
			}, nil
		}
	}

	// Fallback to any healthy node
	return cr.routeByLoadBalancing()
}

// routeDatacenterAware implements datacenter-aware routing
func (cr *ConnectionRouter) routeDatacenterAware() (*RoutingDecision, error) {
	localDC := cr.routingPolicy.LocalDatacenter
	
	// Get nodes from local datacenter
	localNodes := cr.getNodesByDatacenter(localDC)
	if len(localNodes) > 0 {
		node := cr.loadBalancer.selectNode(localNodes)
		return &RoutingDecision{
			TargetNode: node,
			Strategy:   "datacenter_aware",
			Reason:     fmt.Sprintf("selected node from local datacenter %s", localDC),
			Confidence: 0.9,
		}, nil
	}

	// Fallback to any datacenter
	return cr.routeByLoadBalancing()
}

// routeRackAware implements rack-aware routing
func (cr *ConnectionRouter) routeRackAware() (*RoutingDecision, error) {
	// Group nodes by rack and select from different racks for better distribution
	rackNodes := cr.getNodesByRack()
	
	if len(rackNodes) == 0 {
		return cr.routeByLoadBalancing()
	}

	// Select the rack with the lowest load
	var bestRack string
	var bestNodes []string
	minLoad := float64(1.0)

	for rack, nodes := range rackNodes {
		avgLoad := cr.calculateRackLoad(nodes)
		if avgLoad < minLoad {
			minLoad = avgLoad
			bestRack = rack
			bestNodes = nodes
		}
	}

	if len(bestNodes) > 0 {
		node := cr.loadBalancer.selectNode(bestNodes)
		return &RoutingDecision{
			TargetNode: node,
			Strategy:   "rack_aware",
			Reason:     fmt.Sprintf("selected node from rack %s with lowest load", bestRack),
			Confidence: 0.85,
		}, nil
	}

	return cr.routeByLoadBalancing()
}

// routeByConsistencyLevel routes based on consistency level requirements
func (cr *ConnectionRouter) routeByConsistencyLevel(query *CQLQuery) (*RoutingDecision, error) {
	if query == nil {
		return cr.routeByLoadBalancing()
	}

	// For now, route based on read vs write operations
	if query.Type.IsReadQuery() {
		// For reads, any replica can serve
		return cr.routeToReadReplica(query.Keyspace)
	} else {
		// For writes, prefer coordinator nodes
		return cr.routeToCoordinator(query.Keyspace)
	}
}

// routeByQueryType routes based on the type of query
func (cr *ConnectionRouter) routeByQueryType(query *CQLQuery) (*RoutingDecision, error) {
	if query == nil {
		return cr.routeByLoadBalancing()
	}

	var nodePreference string
	var reason string

	switch {
	case query.Type.IsReadQuery():
		nodePreference = "read_replica"
		reason = "routing read query to replica"
	case query.Type.IsWriteQuery():
		nodePreference = "coordinator"
		reason = "routing write query to coordinator"
	case query.Type.IsDDLQuery():
		nodePreference = "coordinator"
		reason = "routing DDL query to coordinator"
	default:
		return cr.routeByLoadBalancing()
	}

	// Select appropriate node based on preference
	node, err := cr.selectNodeByPreference(nodePreference)
	if err != nil {
		return cr.routeByLoadBalancing()
	}

	return &RoutingDecision{
		TargetNode: node,
		Strategy:   "query_type",
		Reason:     reason,
		Confidence: 0.8,
	}, nil
}

// routeByKeyspace routes based on keyspace
func (cr *ConnectionRouter) routeByKeyspace(query *CQLQuery) (*RoutingDecision, error) {
	if query == nil || query.Keyspace == "" {
		return cr.routeByLoadBalancing()
	}

	// Get nodes that have data for this keyspace
	keyspaceNodes := cr.getNodesForKeyspace(query.Keyspace)
	if len(keyspaceNodes) == 0 {
		return cr.routeByLoadBalancing()
	}

	node := cr.loadBalancer.selectNode(keyspaceNodes)
	return &RoutingDecision{
		TargetNode: node,
		Strategy:   "keyspace",
		Reason:     fmt.Sprintf("routing to node with keyspace %s", query.Keyspace),
		Confidence: 0.75,
	}, nil
}

// routeByLatency routes to the node with lowest latency
func (cr *ConnectionRouter) routeByLatency() (*RoutingDecision, error) {
	nodes := cr.getHealthyNodes()
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no healthy nodes available")
	}

	// Find node with lowest latency
	var bestNode string
	var minLatency time.Duration = time.Hour // Initialize with high value

	for _, nodeID := range nodes {
		latency := cr.getNodeLatency(nodeID)
		if latency > 0 && latency < minLatency {
			minLatency = latency
			bestNode = nodeID
		}
	}

	if bestNode == "" {
		return cr.routeByLoadBalancing()
	}

	return &RoutingDecision{
		TargetNode: bestNode,
		Strategy:   "latency_based",
		Reason:     fmt.Sprintf("selected node with lowest latency (%v)", minLatency),
		Confidence: 0.85,
		LoadInfo: &LoadInfo{
			LatencyScore: float64(minLatency.Milliseconds()),
		},
	}, nil
}

// routeByLeastConnections routes to the node with least connections
func (cr *ConnectionRouter) routeByLeastConnections() (*RoutingDecision, error) {
	nodes := cr.getHealthyNodes()
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no healthy nodes available")
	}

	// Find node with least connections
	var bestNode string
	minConnections := int(^uint(0) >> 1) // Max int

	for _, nodeID := range nodes {
		connections := cr.getNodeConnections(nodeID)
		if connections < minConnections {
			minConnections = connections
			bestNode = nodeID
		}
	}

	if bestNode == "" {
		return cr.routeByLoadBalancing()
	}

	return &RoutingDecision{
		TargetNode: bestNode,
		Strategy:   "least_connections",
		Reason:     fmt.Sprintf("selected node with least connections (%d)", minConnections),
		Confidence: 0.8,
		LoadInfo: &LoadInfo{
			ConnectionRatio: float64(minConnections),
		},
	}, nil
}

// routeWeightedRoundRobin implements weighted round-robin routing
func (cr *ConnectionRouter) routeWeightedRoundRobin() (*RoutingDecision, error) {
	node := cr.loadBalancer.selectWeightedNode()
	if node == "" {
		return cr.routeRoundRobin()
	}

	return &RoutingDecision{
		TargetNode: node,
		Strategy:   "weighted_round_robin",
		Reason:     "weighted round-robin selection",
		Confidence: 0.7,
	}, nil
}

// routeRoundRobin implements simple round-robin routing
func (cr *ConnectionRouter) routeRoundRobin() (*RoutingDecision, error) {
	nodes := cr.getHealthyNodes()
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no healthy nodes available")
	}

	cr.loadBalancer.mu.Lock()
	index := int(cr.loadBalancer.roundRobinCounter) % len(nodes)
	cr.loadBalancer.roundRobinCounter++
	cr.loadBalancer.mu.Unlock()

	return &RoutingDecision{
		TargetNode: nodes[index],
		Strategy:   "round_robin",
		Reason:     "round-robin selection",
		Confidence: 0.6,
	}, nil
}

// routeByLoadBalancing implements general load balancing
func (cr *ConnectionRouter) routeByLoadBalancing() (*RoutingDecision, error) {
	switch cr.routingPolicy.LoadBalancing {
	case LoadBalancingModeLeastConnections:
		return cr.routeByLeastConnections()
	case LoadBalancingModeWeighted:
		return cr.routeWeightedRoundRobin()
	case LoadBalancingModeAdaptive:
		return cr.routeAdaptive()
	case LoadBalancingModeTokenAware:
		return cr.routeByLoadBalancing() // Fallback
	default:
		return cr.routeRoundRobin()
	}
}

// routeAdaptive implements adaptive load balancing
func (cr *ConnectionRouter) routeAdaptive() (*RoutingDecision, error) {
	nodes := cr.getHealthyNodes()
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no healthy nodes available")
	}

	// Calculate adaptive score for each node
	var bestNode string
	var bestScore float64

	for _, nodeID := range nodes {
		score := cr.calculateAdaptiveScore(nodeID)
		if score > bestScore {
			bestScore = score
			bestNode = nodeID
		}
	}

	if bestNode == "" {
		return cr.routeRoundRobin()
	}

	return &RoutingDecision{
		TargetNode: bestNode,
		Strategy:   "adaptive",
		Reason:     fmt.Sprintf("adaptive selection with score %.2f", bestScore),
		Confidence: 0.9,
		LoadInfo: &LoadInfo{
			OverallScore: bestScore,
		},
	}, nil
}

// Helper methods for routing

func (cr *ConnectionRouter) hasValidAffinity(clientIP string) bool {
	cr.mu.RLock()
	defer cr.mu.RUnlock()

	affinity, exists := cr.affinityMap[clientIP]
	if !exists {
		return false
	}

	return time.Now().Before(affinity.ExpiresAt) && cr.isNodeHealthy(affinity.PreferredNode)
}

func (cr *ConnectionRouter) routeWithAffinity(clientIP string) *RoutingDecision {
	cr.mu.RLock()
	affinity, exists := cr.affinityMap[clientIP]
	cr.mu.RUnlock()

	if !exists || time.Now().After(affinity.ExpiresAt) {
		return nil
	}

	if !cr.isNodeHealthy(affinity.PreferredNode) {
		// Remove invalid affinity
		cr.mu.Lock()
		delete(cr.affinityMap, clientIP)
		cr.mu.Unlock()
		return nil
	}

	// Update affinity usage
	cr.mu.Lock()
	affinity.LastUsed = time.Now()
	affinity.ConnectionCount++
	cr.mu.Unlock()

	cr.routingStats.mu.Lock()
	cr.routingStats.AffinityHits++
	cr.routingStats.mu.Unlock()

	return &RoutingDecision{
		TargetNode: affinity.PreferredNode,
		Strategy:   "client_affinity",
		Reason:     fmt.Sprintf("client affinity for %s", clientIP),
		Confidence: 0.95,
	}
}

func (cr *ConnectionRouter) updateAffinity(clientIP, nodeID string) {
	if !cr.routingPolicy.EnableAffinity {
		return
	}

	cr.mu.Lock()
	defer cr.mu.Unlock()

	affinity, exists := cr.affinityMap[clientIP]
	if !exists {
		affinity = &ClientAffinity{
			ClientIP:      clientIP,
			PreferredNode: nodeID,
			LastUsed:      time.Now(),
			ExpiresAt:     time.Now().Add(cr.routingPolicy.AffinityTimeout),
		}
		cr.affinityMap[clientIP] = affinity
	} else {
		affinity.PreferredNode = nodeID
		affinity.LastUsed = time.Now()
		affinity.ExpiresAt = time.Now().Add(cr.routingPolicy.AffinityTimeout)
	}

	affinity.SuccessCount++
}

func (cr *ConnectionRouter) isNodeHealthy(nodeID string) bool {
	stats := cr.clusterManager.GetClusterStats()
	nodeStats, exists := stats.NodeStats[nodeID]
	return exists && nodeStats.IsHealthy
}

func (cr *ConnectionRouter) getHealthyNodes() []string {
	stats := cr.clusterManager.GetClusterStats()
	var healthyNodes []string

	for nodeID, nodeStats := range stats.NodeStats {
		if nodeStats.IsHealthy {
			healthyNodes = append(healthyNodes, nodeID)
		}
	}

	return healthyNodes
}

func (cr *ConnectionRouter) getNodesByDatacenter(datacenter string) []string {
	stats := cr.clusterManager.GetClusterStats()
	var nodes []string

	for nodeID, nodeStats := range stats.NodeStats {
		if nodeStats.IsHealthy && nodeStats.Datacenter == datacenter {
			nodes = append(nodes, nodeID)
		}
	}

	return nodes
}

func (cr *ConnectionRouter) getNodesByRack() map[string][]string {
	stats := cr.clusterManager.GetClusterStats()
	rackNodes := make(map[string][]string)

	for nodeID, nodeStats := range stats.NodeStats {
		if nodeStats.IsHealthy {
			rack := nodeStats.Rack
			if rack == "" {
				rack = "default"
			}
			rackNodes[rack] = append(rackNodes[rack], nodeID)
		}
	}

	return rackNodes
}

func (cr *ConnectionRouter) calculateRackLoad(nodes []string) float64 {
	stats := cr.clusterManager.GetClusterStats()
	totalLoad := 0.0
	count := 0

	for _, nodeID := range nodes {
		if nodeStats, exists := stats.NodeStats[nodeID]; exists {
			totalLoad += nodeStats.Load
			count++
		}
	}

	if count == 0 {
		return 1.0
	}

	return totalLoad / float64(count)
}

func (cr *ConnectionRouter) routeToReadReplica(keyspace string) (*RoutingDecision, error) {
	// Get replica nodes for the keyspace
	replicas := cr.consistencyRouter.getReplicaNodes(keyspace)
	if len(replicas) == 0 {
		return cr.routeByLoadBalancing()
	}

	// Filter healthy replicas
	healthyReplicas := make([]string, 0)
	for _, replica := range replicas {
		if cr.isNodeHealthy(replica) {
			healthyReplicas = append(healthyReplicas, replica)
		}
	}

	if len(healthyReplicas) == 0 {
		return cr.routeByLoadBalancing()
	}

	node := cr.loadBalancer.selectNode(healthyReplicas)
	return &RoutingDecision{
		TargetNode: node,
		Strategy:   "read_replica",
		Reason:     fmt.Sprintf("routing read to replica for keyspace %s", keyspace),
		Confidence: 0.85,
	}, nil
}

func (cr *ConnectionRouter) routeToCoordinator(keyspace string) (*RoutingDecision, error) {
	// Get coordinator nodes
	coordinators := cr.getCoordinatorNodes()
	if len(coordinators) == 0 {
		return cr.routeByLoadBalancing()
	}

	node := cr.loadBalancer.selectNode(coordinators)
	return &RoutingDecision{
		TargetNode: node,
		Strategy:   "coordinator",
		Reason:     fmt.Sprintf("routing write to coordinator for keyspace %s", keyspace),
		Confidence: 0.9,
	}, nil
}

func (cr *ConnectionRouter) selectNodeByPreference(preference string) (string, error) {
	var nodes []string

	switch preference {
	case "coordinator":
		nodes = cr.getCoordinatorNodes()
	case "read_replica":
		nodes = cr.getReplicaNodes()
	default:
		nodes = cr.getHealthyNodes()
	}

	if len(nodes) == 0 {
		return "", fmt.Errorf("no nodes available for preference %s", preference)
	}

	return cr.loadBalancer.selectNode(nodes), nil
}

func (cr *ConnectionRouter) getCoordinatorNodes() []string {
	stats := cr.clusterManager.GetClusterStats()
	var coordinators []string

	for nodeID, nodeStats := range stats.NodeStats {
		if nodeStats.IsHealthy && nodeStats.Role == NodeRoleCoordinator {
			coordinators = append(coordinators, nodeID)
		}
	}

	// If no explicit coordinators, use all healthy nodes
	if len(coordinators) == 0 {
		coordinators = cr.getHealthyNodes()
	}

	return coordinators
}

func (cr *ConnectionRouter) getReplicaNodes() []string {
	// For simplicity, return all healthy nodes as potential replicas
	return cr.getHealthyNodes()
}

func (cr *ConnectionRouter) getNodesForKeyspace(keyspace string) []string {
	// In a real implementation, this would check which nodes have replicas for the keyspace
	// For now, return all healthy nodes
	return cr.getHealthyNodes()
}

func (cr *ConnectionRouter) getNodeLatency(nodeID string) time.Duration {
	stats := cr.clusterManager.GetClusterStats()
	if nodeStats, exists := stats.NodeStats[nodeID]; exists {
		return nodeStats.AverageLatency
	}
	return 0
}

func (cr *ConnectionRouter) getNodeConnections(nodeID string) int {
	stats := cr.clusterManager.GetClusterStats()
	if nodeStats, exists := stats.NodeStats[nodeID]; exists {
		return nodeStats.ActiveConnections
	}
	return 0
}

func (cr *ConnectionRouter) calculateAdaptiveScore(nodeID string) float64 {
	stats := cr.clusterManager.GetClusterStats()
	nodeStats, exists := stats.NodeStats[nodeID]
	if !exists {
		return 0.0
	}

	// Calculate composite score based on multiple factors
	loadScore := 1.0 - nodeStats.Load                    // Lower load is better
	connectionScore := 1.0 - float64(nodeStats.ActiveConnections)/float64(nodeStats.MaxConnections)
	latencyScore := 1.0
	if nodeStats.AverageLatency > 0 {
		latencyScore = 1.0 / float64(nodeStats.AverageLatency.Milliseconds()) * 1000 // Lower latency is better
	}

	// Weighted combination
	return (loadScore * 0.4) + (connectionScore * 0.4) + (latencyScore * 0.2)
}

func (cr *ConnectionRouter) enhanceDecisionWithQueryInfo(decision *RoutingDecision, query *CQLQuery, consistencyLevel ConsistencyLevel) *RoutingDecision {
	// Add token information for token-aware queries
	if query.Keyspace != "" && query.Table != "" {
		token := cr.tokenRouter.calculateQueryToken(query)
		replicaNodes, _ := cr.clusterManager.SelectReplicaNodes(token, 3)

		decision.TokenInfo = &TokenInfo{
			Token:        token,
			ReplicaNodes: replicaNodes,
			IsTokenAware: true,
		}
	}

	// Add consistency information
	if consistencyLevel != ConsistencyAny {
		requiredReplicas := cr.calculateRequiredReplicas(consistencyLevel)
		availableReplicas := len(cr.getHealthyNodes())

		decision.ConsistencyInfo = &ConsistencyInfo{
			Level:             consistencyLevel,
			RequiredReplicas:  requiredReplicas,
			AvailableReplicas: availableReplicas,
			CanSatisfy:        availableReplicas >= requiredReplicas,
		}
	}

	return decision
}

func (cr *ConnectionRouter) calculateRequiredReplicas(consistencyLevel ConsistencyLevel) int {
	switch consistencyLevel {
	case ConsistencyOne, ConsistencyLocalOne:
		return 1
	case ConsistencyTwo:
		return 2
	case ConsistencyThree:
		return 3
	case ConsistencyQuorum, ConsistencyLocalQuorum:
		return 2 // Assuming RF=3, quorum is 2
	case ConsistencyAll:
		return 3 // Assuming RF=3
	default:
		return 1
	}
}

// Load balancer methods

func (lb *LoadBalancer) selectNode(nodes []string) string {
	if len(nodes) == 0 {
		return ""
	}

	switch lb.mode {
	case LoadBalancingModeLeastConnections:
		return lb.selectLeastConnectionsNode(nodes)
	case LoadBalancingModeWeighted:
		return lb.selectWeightedNode()
	case LoadBalancingModeAdaptive:
		return lb.selectAdaptiveNode(nodes)
	default:
		return lb.selectRoundRobinNode(nodes)
	}
}

func (lb *LoadBalancer) selectRoundRobinNode(nodes []string) string {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	index := int(lb.roundRobinCounter) % len(nodes)
	lb.roundRobinCounter++
	return nodes[index]
}

func (lb *LoadBalancer) selectLeastConnectionsNode(nodes []string) string {
	// For simplicity, select first node
	// In practice, this would check actual connection counts
	if len(nodes) > 0 {
		return nodes[0]
	}
	return ""
}

func (lb *LoadBalancer) selectWeightedNode() string {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	if len(lb.weightedNodes) == 0 {
		return ""
	}

	// Simple weighted selection - select based on weights
	totalWeight := 0.0
	for _, wn := range lb.weightedNodes {
		totalWeight += wn.Weight
	}

	if totalWeight == 0 {
		return lb.weightedNodes[0].NodeID
	}

	// For simplicity, return the node with highest weight
	var bestNode *WeightedNode
	for _, wn := range lb.weightedNodes {
		if bestNode == nil || wn.Weight > bestNode.Weight {
			bestNode = wn
		}
	}

	if bestNode != nil {
		return bestNode.NodeID
	}

	return ""
}

func (lb *LoadBalancer) selectAdaptiveNode(nodes []string) string {
	// For now, use round-robin
	return lb.selectRoundRobinNode(nodes)
}

// Token router methods

func (tr *TokenRouter) calculateQueryToken(query *CQLQuery) int64 {
	// Create a consistent hash from keyspace and table
	data := fmt.Sprintf("%s.%s", query.Keyspace, query.Table)
	h := fnv.New64a()
	h.Write([]byte(data))
	return int64(h.Sum64())
}

// Consistency router methods

func (cr *ConsistencyRouter) getReplicaNodes(keyspace string) []string {
	cr.mu.RLock()
	defer cr.mu.RUnlock()

	if replicas, exists := cr.replicationMap[keyspace]; exists {
		return replicas
	}

	// Fallback to all healthy nodes
	stats := cr.clusterManager.GetClusterStats()
	var nodes []string
	for nodeID, nodeStats := range stats.NodeStats {
		if nodeStats.IsHealthy {
			nodes = append(nodes, nodeID)
		}
	}

	return nodes
}

// Statistics and cleanup methods

func (cr *ConnectionRouter) recordRoutingDecision(decision *RoutingDecision) {
	cr.routingStats.mu.Lock()
	defer cr.routingStats.mu.Unlock()

	cr.routingStats.TotalRoutingDecisions++
	cr.routingStats.RoutesByStrategy[decision.Strategy]++
	cr.routingStats.RoutesByNode[decision.TargetNode]++

	if decision.TokenInfo != nil && decision.TokenInfo.IsTokenAware {
		cr.routingStats.TokenAwareRoutes++
	}
}

func (cr *ConnectionRouter) recordRoutingLatency(latency time.Duration) {
	cr.routingStats.mu.Lock()
	defer cr.routingStats.mu.Unlock()

	// Update average latency
	total := float64(cr.routingStats.TotalRoutingDecisions)
	current := float64(cr.routingStats.AverageRoutingLatency.Nanoseconds())
	newLatency := float64(latency.Nanoseconds())

	avgNanos := (current*(total-1) + newLatency) / total
	cr.routingStats.AverageRoutingLatency = time.Duration(avgNanos)

	// Update histogram
	bucket := cr.getLatencyBucket(latency)
	cr.routingStats.RoutingLatencyHistogram[bucket]++
}

func (cr *ConnectionRouter) getLatencyBucket(latency time.Duration) string {
	ms := latency.Milliseconds()
	switch {
	case ms < 1:
		return "<1ms"
	case ms < 5:
		return "1-5ms"
	case ms < 10:
		return "5-10ms"
	case ms < 50:
		return "10-50ms"
	case ms < 100:
		return "50-100ms"
	default:
		return ">100ms"
	}
}

func (cr *ConnectionRouter) runPeriodicTasks() {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()

	for range ticker.C {
		cr.cleanupExpiredAffinity()
	}
}

// CleanupExpiredAffinity removes expired client affinity entries
func (cr *ConnectionRouter) CleanupExpiredAffinity() {
	cr.cleanupExpiredAffinity()
}

func (cr *ConnectionRouter) cleanupExpiredAffinity() {
	cr.mu.Lock()
	defer cr.mu.Unlock()

	now := time.Now()
	for clientIP, affinity := range cr.affinityMap {
		if now.After(affinity.ExpiresAt) {
			delete(cr.affinityMap, clientIP)
		}
	}
}

// GetAffinityStats returns client affinity statistics
func (cr *ConnectionRouter) GetAffinityStats() map[string]*ClientAffinity {
	cr.mu.RLock()
	defer cr.mu.RUnlock()

	stats := make(map[string]*ClientAffinity)
	for clientIP, affinity := range cr.affinityMap {
		stats[clientIP] = &ClientAffinity{
			ClientIP:        affinity.ClientIP,
			PreferredNode:   affinity.PreferredNode,
			LastUsed:        affinity.LastUsed,
			ExpiresAt:       affinity.ExpiresAt,
			ConnectionCount: affinity.ConnectionCount,
			SuccessCount:    affinity.SuccessCount,
			FailureCount:    affinity.FailureCount,
		}
	}

	return stats
}

// GetRoutingStats returns routing statistics
func (cr *ConnectionRouter) GetRoutingStats() *RoutingStats {
	cr.routingStats.mu.RLock()
	defer cr.routingStats.mu.RUnlock()

	// Return a copy of the stats
	statsCopy := &RoutingStats{
		TotalRoutingDecisions:   cr.routingStats.TotalRoutingDecisions,
		AffinityHits:            cr.routingStats.AffinityHits,
		AffinityMisses:          cr.routingStats.AffinityMisses,
		TokenAwareRoutes:        cr.routingStats.TokenAwareRoutes,
		ConsistencyFailures:     cr.routingStats.ConsistencyFailures,
		LoadBalancingDecisions:  cr.routingStats.LoadBalancingDecisions,
		FailoverEvents:          cr.routingStats.FailoverEvents,
		AverageRoutingLatency:   cr.routingStats.AverageRoutingLatency,
		RoutesByStrategy:        make(map[string]int64),
		RoutesByNode:            make(map[string]int64),
		RoutingLatencyHistogram: make(map[string]int64),
	}

	// Copy maps
	for k, v := range cr.routingStats.RoutesByStrategy {
		statsCopy.RoutesByStrategy[k] = v
	}
	for k, v := range cr.routingStats.RoutesByNode {
		statsCopy.RoutesByNode[k] = v
	}
	for k, v := range cr.routingStats.RoutingLatencyHistogram {
		statsCopy.RoutingLatencyHistogram[k] = v
	}

	return statsCopy
}

// Utility functions

func removeFromSlice(slice []string, item string) []string {
	result := make([]string, 0, len(slice)-1)
	for _, s := range slice {
		if s != item {
			result = append(result, s)
		}
	}
	return result
}