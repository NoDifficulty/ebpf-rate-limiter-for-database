package mysql

import (
	"context"
	"fmt"
	"hash/fnv"
	"math/rand"
	"net"
	"sort"
	"sync"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// ConnectionRouter handles intelligent routing of MySQL connections and queries
type ConnectionRouter struct {
	// Core components
	clusterManager *ClusterManager
	
	// Routing configuration
	routingPolicy *RoutingPolicy
	
	// Client affinity tracking
	affinityMap map[string]*ConnectionAffinity
	affinityMu  sync.RWMutex
	
	// Load balancing state
	roundRobinIndex map[NodeRole]int
	roundRobinMu    sync.Mutex
	
	// Circuit breaker states
	circuitBreakers map[string]*CircuitBreaker
	circuitMu       sync.RWMutex
	
	// Statistics
	routingStats *RoutingStats
	statsMu      sync.RWMutex
	
	// Random source for load balancing
	randSource *rand.Rand
	randMu     sync.Mutex
}

// CircuitBreaker represents a circuit breaker for a node
type CircuitBreaker struct {
	NodeID           string
	State            CircuitBreakerState
	FailureCount     int
	LastFailureTime  time.Time
	NextRetryTime    time.Time
	SuccessCount     int
	Config           *CircuitBreakerConfig
	mu               sync.Mutex
}

// CircuitBreakerState represents the state of a circuit breaker
type CircuitBreakerState int

const (
	CircuitBreakerClosed CircuitBreakerState = iota
	CircuitBreakerOpen
	CircuitBreakerHalfOpen
)

// RoutingStats tracks routing statistics
type RoutingStats struct {
	TotalRoutes      int64                    `json:"total_routes"`
	SuccessfulRoutes int64                    `json:"successful_routes"`
	FailedRoutes     int64                    `json:"failed_routes"`
	RoutesByStrategy map[string]int64         `json:"routes_by_strategy"`
	RoutesByNode     map[string]int64         `json:"routes_by_node"`
	AffinityHits     int64                    `json:"affinity_hits"`
	Failovers        int64                    `json:"failovers"`
	AverageLatency   time.Duration            `json:"average_latency"`
	LastUpdated      time.Time                `json:"last_updated"`
}

// NewConnectionRouter creates a new connection router
func NewConnectionRouter(clusterManager *ClusterManager, policy *RoutingPolicy) *ConnectionRouter {
	if policy == nil {
		policy = DefaultRoutingPolicy()
	}

	router := &ConnectionRouter{
		clusterManager:  clusterManager,
		routingPolicy:   policy,
		affinityMap:     make(map[string]*ConnectionAffinity),
		roundRobinIndex: make(map[NodeRole]int),
		circuitBreakers: make(map[string]*CircuitBreaker),
		routingStats: &RoutingStats{
			RoutesByStrategy: make(map[string]int64),
			RoutesByNode:     make(map[string]int64),
			LastUpdated:      time.Now(),
		},
		randSource: rand.New(rand.NewSource(time.Now().UnixNano())),
	}

	// Initialize circuit breakers for all nodes
	if policy.CircuitBreaker {
		router.initializeCircuitBreakers()
	}

	return router
}

// RouteConnection routes a new connection to an appropriate node
func (cr *ConnectionRouter) RouteConnection(ctx context.Context, clientAddr net.Addr, request *interfaces.ConnectionRequest) (*RoutingDecision, error) {
	startTime := time.Now()
	defer func() {
		cr.updateRoutingLatency(time.Since(startTime))
	}()

	clientIP := clientAddr.String()
	
	// Check for existing affinity
	if cr.routingPolicy.EnableAffinity {
		if affinityNode := cr.getAffinityNode(clientIP); affinityNode != "" {
			if node, exists := cr.clusterManager.GetNodeByID(affinityNode); exists && node.IsHealthy {
				cr.updateAffinityHit(clientIP, affinityNode)
				return &RoutingDecision{
					TargetNode: affinityNode,
					Strategy:   "client_affinity",
					Reason:     "existing client affinity",
					Confidence: 0.9,
					Latency:    time.Since(startTime),
				}, nil
			} else {
				// Remove stale affinity
				cr.removeAffinity(clientIP)
			}
		}
	}

	// Route based on strategy
	decision, err := cr.routeByStrategy(ctx, clientAddr, nil, "connection")
	if err != nil {
		cr.recordFailedRoute("connection", err.Error())
		return nil, err
	}

	// Update affinity if enabled
	if cr.routingPolicy.EnableAffinity && decision.TargetNode != "" {
		cr.setAffinity(clientIP, decision.TargetNode)
	}

	cr.recordSuccessfulRoute(decision.Strategy, decision.TargetNode)
	return decision, nil
}

// RouteQuery routes a query to an appropriate node
func (cr *ConnectionRouter) RouteQuery(ctx context.Context, clientAddr net.Addr, command *MySQLCommand) (*RoutingDecision, error) {
	startTime := time.Now()
	defer func() {
		cr.updateRoutingLatency(time.Since(startTime))
	}()

	// Route based on strategy
	decision, err := cr.routeByStrategy(ctx, clientAddr, command, "query")
	if err != nil {
		cr.recordFailedRoute("query", err.Error())
		return nil, err
	}

	cr.recordSuccessfulRoute(decision.Strategy, decision.TargetNode)
	return decision, nil
}

// routeByStrategy routes based on the configured strategy
func (cr *ConnectionRouter) routeByStrategy(ctx context.Context, clientAddr net.Addr, command *MySQLCommand, requestType string) (*RoutingDecision, error) {
	switch cr.routingPolicy.Strategy {
	case RoutingStrategyRoundRobin:
		return cr.routeRoundRobin(requestType)
	case RoutingStrategyLeastConnections:
		return cr.routeLeastConnections()
	case RoutingStrategyWeightedRoundRobin:
		return cr.routeWeightedRoundRobin()
	case RoutingStrategyReadWriteSplit:
		return cr.routeReadWriteSplit(command)
	case RoutingStrategyQueryType:
		return cr.routeByQueryType(command)
	case RoutingStrategyDatabase:
		return cr.routeByDatabase(command)
	case RoutingStrategyTable:
		return cr.routeByTable(command)
	case RoutingStrategyClientAffinity:
		return cr.routeByClientAffinity(clientAddr.String())
	case RoutingStrategyLatencyBased:
		return cr.routeByLatency()
	default:
		return cr.routeRoundRobin(requestType)
	}
}

// routeRoundRobin implements round-robin routing
func (cr *ConnectionRouter) routeRoundRobin(requestType string) (*RoutingDecision, error) {
	nodes := cr.clusterManager.GetHealthyNodes()
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no healthy nodes available")
	}

	cr.roundRobinMu.Lock()
	index := cr.roundRobinIndex[NodeRoleMaster] % len(nodes)
	cr.roundRobinIndex[NodeRoleMaster] = (cr.roundRobinIndex[NodeRoleMaster] + 1) % len(nodes)
	cr.roundRobinMu.Unlock()

	selectedNode := nodes[index]

	return &RoutingDecision{
		TargetNode: selectedNode.ID,
		Strategy:   "round_robin",
		Reason:     fmt.Sprintf("round-robin selection (index: %d)", index),
		Confidence: 0.7,
	}, nil
}

// routeLeastConnections implements least connections routing
func (cr *ConnectionRouter) routeLeastConnections() (*RoutingDecision, error) {
	nodes := cr.clusterManager.GetHealthyNodes()
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no healthy nodes available")
	}

	var bestNode *NodeInfo
	minConnections := int(^uint(0) >> 1) // Max int

	for _, node := range nodes {
		if node.ActiveConnections < minConnections {
			minConnections = node.ActiveConnections
			bestNode = node
		}
	}

	if bestNode == nil {
		return nil, fmt.Errorf("no suitable node found")
	}

	return &RoutingDecision{
		TargetNode: bestNode.ID,
		Strategy:   "least_connections",
		Reason:     fmt.Sprintf("least connections (%d)", minConnections),
		Confidence: 0.8,
	}, nil
}

// routeWeightedRoundRobin implements weighted round-robin routing
func (cr *ConnectionRouter) routeWeightedRoundRobin() (*RoutingDecision, error) {
	nodes := cr.clusterManager.GetHealthyNodes()
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no healthy nodes available")
	}

	// Calculate total weight
	totalWeight := 0.0
	for _, node := range nodes {
		totalWeight += node.Config.Weight
	}

	if totalWeight == 0 {
		return cr.routeRoundRobin("weighted")
	}

	// Generate random number and select node
	cr.randMu.Lock()
	random := cr.randSource.Float64() * totalWeight
	cr.randMu.Unlock()

	currentWeight := 0.0
	for _, node := range nodes {
		currentWeight += node.Config.Weight
		if random <= currentWeight {
			return &RoutingDecision{
				TargetNode: node.ID,
				Strategy:   "weighted_round_robin",
				Reason:     fmt.Sprintf("weighted selection (weight: %.2f)", node.Config.Weight),
				Confidence: 0.8,
			}, nil
		}
	}

	// Fallback to first node
	return &RoutingDecision{
		TargetNode: nodes[0].ID,
		Strategy:   "weighted_round_robin",
		Reason:     "fallback selection",
		Confidence: 0.5,
	}, nil
}

// routeReadWriteSplit implements read/write splitting
func (cr *ConnectionRouter) routeReadWriteSplit(command *MySQLCommand) (*RoutingDecision, error) {
	if command == nil {
		// For connections without query, route to master
		return cr.routeToRole(NodeRoleMaster, "connection without query")
	}

	queryType := command.QueryType
	
	// Route read queries to slaves, write queries to master
	if queryType.IsReadQuery() {
		// Try slaves first, fallback to master
		if decision, err := cr.routeToRole(NodeRoleSlave, "read query to slave"); err == nil {
			return decision, nil
		}
		return cr.routeToRole(NodeRoleMaster, "read query fallback to master")
	} else if queryType.IsWriteQuery() || queryType.IsDDLQuery() {
		// Write queries always go to master
		return cr.routeToRole(NodeRoleMaster, "write/DDL query to master")
	} else {
		// For other queries, prefer master
		return cr.routeToRole(NodeRoleMaster, "other query to master")
	}
}

// routeByQueryType routes based on query type
func (cr *ConnectionRouter) routeByQueryType(command *MySQLCommand) (*RoutingDecision, error) {
	if command == nil {
		return cr.routeToRole(NodeRoleMaster, "connection")
	}

	queryType := command.QueryType

	switch queryType {
	case QueryTypeSelect, QueryTypeShow, QueryTypeDescribe, QueryTypeExplain:
		// Read queries - prefer read-only nodes
		return cr.routeWithPreference([]NodeRole{NodeRoleReadOnly, NodeRoleSlave, NodeRoleMaster}, 
			fmt.Sprintf("read query type: %s", queryType.String()))
		
	case QueryTypeInsert, QueryTypeUpdate, QueryTypeDelete, QueryTypeReplace:
		// Write queries - master only
		return cr.routeToRole(NodeRoleMaster, fmt.Sprintf("write query type: %s", queryType.String()))
		
	case QueryTypeCreate, QueryTypeDrop, QueryTypeAlter, QueryTypeTruncate:
		// DDL queries - master only
		return cr.routeToRole(NodeRoleMaster, fmt.Sprintf("DDL query type: %s", queryType.String()))
		
	case QueryTypeBegin, QueryTypeCommit, QueryTypeRollback:
		// Transaction queries - master only for consistency
		return cr.routeToRole(NodeRoleMaster, fmt.Sprintf("transaction query type: %s", queryType.String()))
		
	default:
		// Unknown queries - route to master for safety
		return cr.routeToRole(NodeRoleMaster, fmt.Sprintf("unknown query type: %s", queryType.String()))
	}
}

// routeByDatabase routes based on database name
func (cr *ConnectionRouter) routeByDatabase(command *MySQLCommand) (*RoutingDecision, error) {
	if command == nil || command.Database == "" {
		return cr.routeRoundRobin("no database specified")
	}

	// Hash database name to consistently route to the same node
	hash := cr.hashString(command.Database)
	nodes := cr.clusterManager.GetHealthyNodes()
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no healthy nodes available")
	}

	nodeIndex := int(hash) % len(nodes)
	selectedNode := nodes[nodeIndex]

	return &RoutingDecision{
		TargetNode: selectedNode.ID,
		Strategy:   "database_based",
		Reason:     fmt.Sprintf("database hash routing for '%s'", command.Database),
		Confidence: 0.9,
	}, nil
}

// routeByTable routes based on table name
func (cr *ConnectionRouter) routeByTable(command *MySQLCommand) (*RoutingDecision, error) {
	if command == nil || command.Table == "" {
		return cr.routeByDatabase(command)
	}

	// Hash table name to consistently route to the same node
	hash := cr.hashString(command.Table)
	nodes := cr.clusterManager.GetHealthyNodes()
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no healthy nodes available")
	}

	nodeIndex := int(hash) % len(nodes)
	selectedNode := nodes[nodeIndex]

	return &RoutingDecision{
		TargetNode: selectedNode.ID,
		Strategy:   "table_based",
		Reason:     fmt.Sprintf("table hash routing for '%s'", command.Table),
		Confidence: 0.9,
	}, nil
}

// routeByClientAffinity routes based on client affinity
func (cr *ConnectionRouter) routeByClientAffinity(clientIP string) (*RoutingDecision, error) {
	if affinityNode := cr.getAffinityNode(clientIP); affinityNode != "" {
		if node, exists := cr.clusterManager.GetNodeByID(affinityNode); exists && node.IsHealthy {
			return &RoutingDecision{
				TargetNode: affinityNode,
				Strategy:   "client_affinity",
				Reason:     "client affinity routing",
				Confidence: 0.9,
			}, nil
		}
	}

	// No affinity exists, create new one
	decision, err := cr.routeLeastConnections()
	if err != nil {
		return nil, err
	}

	cr.setAffinity(clientIP, decision.TargetNode)
	decision.Strategy = "client_affinity"
	decision.Reason = "new client affinity created"
	
	return decision, nil
}

// routeByLatency routes based on node latency
func (cr *ConnectionRouter) routeByLatency() (*RoutingDecision, error) {
	nodes := cr.clusterManager.GetHealthyNodes()
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no healthy nodes available")
	}

	// Sort nodes by latency
	sort.Slice(nodes, func(i, j int) bool {
		return nodes[i].Latency < nodes[j].Latency
	})

	bestNode := nodes[0]

	return &RoutingDecision{
		TargetNode: bestNode.ID,
		Strategy:   "latency_based",
		Reason:     fmt.Sprintf("lowest latency (%v)", bestNode.Latency),
		Confidence: 0.8,
	}, nil
}

// routeToRole routes to nodes with a specific role
func (cr *ConnectionRouter) routeToRole(role NodeRole, reason string) (*RoutingDecision, error) {
	nodes := cr.clusterManager.GetNodesByRole(role)
	healthyNodes := make([]*NodeInfo, 0)
	
	for _, node := range nodes {
		if node.IsHealthy {
			healthyNodes = append(healthyNodes, node)
		}
	}

	if len(healthyNodes) == 0 {
		return nil, fmt.Errorf("no healthy %s nodes available", role)
	}

	// Use least connections among nodes of the specified role
	var bestNode *NodeInfo
	minConnections := int(^uint(0) >> 1)

	for _, node := range healthyNodes {
		if node.ActiveConnections < minConnections {
			minConnections = node.ActiveConnections
			bestNode = node
		}
	}

	return &RoutingDecision{
		TargetNode: bestNode.ID,
		Strategy:   fmt.Sprintf("role_based_%s", role),
		Reason:     reason,
		Confidence: 0.8,
	}, nil
}

// routeWithPreference routes with role preference order
func (cr *ConnectionRouter) routeWithPreference(preferredRoles []NodeRole, reason string) (*RoutingDecision, error) {
	for _, role := range preferredRoles {
		if decision, err := cr.routeToRole(role, reason); err == nil {
			return decision, nil
		}
	}
	
	return nil, fmt.Errorf("no healthy nodes available for preferred roles")
}

// Circuit breaker methods

// initializeCircuitBreakers initializes circuit breakers for all nodes
func (cr *ConnectionRouter) initializeCircuitBreakers() {
	if cr.routingPolicy.CircuitBreakerConfig == nil {
		return
	}

	cr.circuitMu.Lock()
	defer cr.circuitMu.Unlock()

	nodes := cr.clusterManager.GetHealthyNodes()
	for _, node := range nodes {
		cr.circuitBreakers[node.ID] = &CircuitBreaker{
			NodeID: node.ID,
			State:  CircuitBreakerClosed,
			Config: cr.routingPolicy.CircuitBreakerConfig,
		}
	}
}

// checkCircuitBreaker checks if a node's circuit breaker allows requests
func (cr *ConnectionRouter) checkCircuitBreaker(nodeID string) bool {
	if !cr.routingPolicy.CircuitBreaker {
		return true
	}

	cr.circuitMu.RLock()
	cb, exists := cr.circuitBreakers[nodeID]
	cr.circuitMu.RUnlock()

	if !exists {
		return true
	}

	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := time.Now()

	switch cb.State {
	case CircuitBreakerClosed:
		return true
	case CircuitBreakerOpen:
		if now.After(cb.NextRetryTime) {
			cb.State = CircuitBreakerHalfOpen
			cb.SuccessCount = 0
			return true
		}
		return false
	case CircuitBreakerHalfOpen:
		return cb.SuccessCount < cb.Config.HalfOpenRequests
	default:
		return true
	}
}

// recordCircuitBreakerSuccess records a successful request
func (cr *ConnectionRouter) recordCircuitBreakerSuccess(nodeID string) {
	if !cr.routingPolicy.CircuitBreaker {
		return
	}

	cr.circuitMu.RLock()
	cb, exists := cr.circuitBreakers[nodeID]
	cr.circuitMu.RUnlock()

	if !exists {
		return
	}

	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.State {
	case CircuitBreakerHalfOpen:
		cb.SuccessCount++
		if cb.SuccessCount >= cb.Config.SuccessThreshold {
			cb.State = CircuitBreakerClosed
			cb.FailureCount = 0
		}
	case CircuitBreakerClosed:
		cb.FailureCount = 0
	}
}

// recordCircuitBreakerFailure records a failed request
func (cr *ConnectionRouter) recordCircuitBreakerFailure(nodeID string) {
	if !cr.routingPolicy.CircuitBreaker {
		return
	}

	cr.circuitMu.RLock()
	cb, exists := cr.circuitBreakers[nodeID]
	cr.circuitMu.RUnlock()

	if !exists {
		return
	}

	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.FailureCount++
	cb.LastFailureTime = time.Now()

	if cb.FailureCount >= cb.Config.FailureThreshold {
		cb.State = CircuitBreakerOpen
		cb.NextRetryTime = time.Now().Add(cb.Config.RecoveryTimeout)
	}
}

// Affinity management methods

// getAffinityNode gets the preferred node for a client
func (cr *ConnectionRouter) getAffinityNode(clientIP string) string {
	cr.affinityMu.RLock()
	defer cr.affinityMu.RUnlock()

	if affinity, exists := cr.affinityMap[clientIP]; exists {
		// Check if affinity is still valid
		if time.Since(affinity.LastUsed) <= cr.routingPolicy.AffinityTimeout {
			return affinity.PreferredNode
		}
		// Affinity expired, will be cleaned up later
	}

	return ""
}

// setAffinity sets client affinity to a node
func (cr *ConnectionRouter) setAffinity(clientIP, nodeID string) {
	cr.affinityMu.Lock()
	defer cr.affinityMu.Unlock()

	now := time.Now()
	
	if affinity, exists := cr.affinityMap[clientIP]; exists {
		affinity.PreferredNode = nodeID
		affinity.LastUsed = now
		affinity.UseCount++
	} else {
		cr.affinityMap[clientIP] = &ConnectionAffinity{
			ClientIP:      clientIP,
			PreferredNode: nodeID,
			CreatedAt:     now,
			LastUsed:      now,
			UseCount:      1,
			Sticky:        true,
		}
	}
}

// removeAffinity removes client affinity
func (cr *ConnectionRouter) removeAffinity(clientIP string) {
	cr.affinityMu.Lock()
	defer cr.affinityMu.Unlock()

	delete(cr.affinityMap, clientIP)
}

// updateAffinityHit records an affinity hit
func (cr *ConnectionRouter) updateAffinityHit(clientIP, nodeID string) {
	cr.affinityMu.Lock()
	defer cr.affinityMu.Unlock()

	if affinity, exists := cr.affinityMap[clientIP]; exists {
		affinity.LastUsed = time.Now()
		affinity.UseCount++
	}

	cr.statsMu.Lock()
	cr.routingStats.AffinityHits++
	cr.statsMu.Unlock()
}

// CleanupExpiredAffinity removes expired affinity entries
func (cr *ConnectionRouter) CleanupExpiredAffinity() {
	cr.affinityMu.Lock()
	defer cr.affinityMu.Unlock()

	now := time.Now()
	for clientIP, affinity := range cr.affinityMap {
		if now.Sub(affinity.LastUsed) > cr.routingPolicy.AffinityTimeout {
			delete(cr.affinityMap, clientIP)
		}
	}
}

// Utility methods

// hashString creates a hash of a string
func (cr *ConnectionRouter) hashString(s string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(s))
	return h.Sum32()
}

// Statistics methods

// recordSuccessfulRoute records a successful route
func (cr *ConnectionRouter) recordSuccessfulRoute(strategy, nodeID string) {
	cr.statsMu.Lock()
	defer cr.statsMu.Unlock()

	cr.routingStats.TotalRoutes++
	cr.routingStats.SuccessfulRoutes++
	cr.routingStats.RoutesByStrategy[strategy]++
	cr.routingStats.RoutesByNode[nodeID]++
	cr.routingStats.LastUpdated = time.Now()
}

// recordFailedRoute records a failed route
func (cr *ConnectionRouter) recordFailedRoute(strategy, reason string) {
	cr.statsMu.Lock()
	defer cr.statsMu.Unlock()

	cr.routingStats.TotalRoutes++
	cr.routingStats.FailedRoutes++
	cr.routingStats.RoutesByStrategy[strategy+"_failed"]++
	cr.routingStats.LastUpdated = time.Now()
}

// updateRoutingLatency updates routing latency statistics
func (cr *ConnectionRouter) updateRoutingLatency(latency time.Duration) {
	cr.statsMu.Lock()
	defer cr.statsMu.Unlock()

	// Simple moving average
	if cr.routingStats.AverageLatency == 0 {
		cr.routingStats.AverageLatency = latency
	} else {
		cr.routingStats.AverageLatency = (cr.routingStats.AverageLatency + latency) / 2
	}
}

// GetAffinityStats returns affinity statistics
func (cr *ConnectionRouter) GetAffinityStats() map[string]*ConnectionAffinity {
	cr.affinityMu.RLock()
	defer cr.affinityMu.RUnlock()

	stats := make(map[string]*ConnectionAffinity)
	for clientIP, affinity := range cr.affinityMap {
		stats[clientIP] = &ConnectionAffinity{
			ClientIP:      affinity.ClientIP,
			PreferredNode: affinity.PreferredNode,
			CreatedAt:     affinity.CreatedAt,
			LastUsed:      affinity.LastUsed,
			UseCount:      affinity.UseCount,
			Sticky:        affinity.Sticky,
		}
	}

	return stats
}

// GetRoutingStats returns routing statistics
func (cr *ConnectionRouter) GetRoutingStats() *RoutingStats {
	cr.statsMu.RLock()
	defer cr.statsMu.RUnlock()

	// Create a copy to avoid race conditions
	stats := &RoutingStats{
		TotalRoutes:      cr.routingStats.TotalRoutes,
		SuccessfulRoutes: cr.routingStats.SuccessfulRoutes,
		FailedRoutes:     cr.routingStats.FailedRoutes,
		RoutesByStrategy: make(map[string]int64),
		RoutesByNode:     make(map[string]int64),
		AffinityHits:     cr.routingStats.AffinityHits,
		Failovers:        cr.routingStats.Failovers,
		AverageLatency:   cr.routingStats.AverageLatency,
		LastUpdated:      cr.routingStats.LastUpdated,
	}

	for k, v := range cr.routingStats.RoutesByStrategy {
		stats.RoutesByStrategy[k] = v
	}
	for k, v := range cr.routingStats.RoutesByNode {
		stats.RoutesByNode[k] = v
	}

	return stats
}

// HandleFailover handles node failover
func (cr *ConnectionRouter) HandleFailover(failedNodeID, newNodeID string) error {
	// Update affinity mappings
	cr.affinityMu.Lock()
	for _, affinity := range cr.affinityMap {
		if affinity.PreferredNode == failedNodeID {
			affinity.PreferredNode = newNodeID
		}
	}
	cr.affinityMu.Unlock()

	// Record failover
	cr.statsMu.Lock()
	cr.routingStats.Failovers++
	cr.statsMu.Unlock()

	return nil
}