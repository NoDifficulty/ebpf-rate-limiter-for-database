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

// ConnectionRouter handles intelligent routing of connections to Redis cluster nodes
type ConnectionRouter struct {
	clusterManager *ClusterManager
	routingPolicy  *RoutingPolicy
	affinityCache  map[string]*AffinityInfo
	redirectionCache map[string]*RedirectionInfo
	mu             sync.RWMutex
}

// RoutingPolicy defines how connections should be routed
type RoutingPolicy struct {
	Strategy           RoutingStrategy   `json:"strategy"`
	EnableAffinity     bool              `json:"enable_affinity"`
	AffinityTimeout    time.Duration     `json:"affinity_timeout"`
	LoadBalancing      LoadBalancingMode `json:"load_balancing"`
	FailoverEnabled    bool              `json:"failover_enabled"`
	FailoverTimeout    time.Duration     `json:"failover_timeout"`
	SlotAware          bool              `json:"slot_aware"`
	ReadPreference     ReadPreference    `json:"read_preference"`
	MaxRedirections    int               `json:"max_redirections"`
	RedirectionTimeout time.Duration     `json:"redirection_timeout"`
}

// RoutingStrategy defines the routing strategy
type RoutingStrategy int

const (
	RoutingStrategyRoundRobin RoutingStrategy = iota
	RoutingStrategyLeastConnections
	RoutingStrategyWeightedRoundRobin
	RoutingStrategyClientAffinity
	RoutingStrategySlotBased
	RoutingStrategyConsistentHashing
	RoutingStrategyGeographic
)

// LoadBalancingMode defines load balancing behavior
type LoadBalancingMode int

const (
	LoadBalancingModeNone LoadBalancingMode = iota
	LoadBalancingModeActive
	LoadBalancingModePassive
	LoadBalancingModeAdaptive
)

// ReadPreference defines Redis read preference
type ReadPreference int

const (
	ReadPreferenceMaster ReadPreference = iota
	ReadPreferenceMasterPreferred
	ReadPreferenceReplica
	ReadPreferenceReplicaPreferred
	ReadPreferenceNearest
)

// AffinityInfo stores client affinity information
type AffinityInfo struct {
	ClientAddr      net.Addr    `json:"client_addr"`
	PreferredNode   string      `json:"preferred_node"`
	LastUsed        time.Time   `json:"last_used"`
	UseCount        int         `json:"use_count"`
	KeyPatterns     []string    `json:"key_patterns"`
	SlotAffinity    map[int]string `json:"slot_affinity"`
}

// RedirectionInfo stores cluster redirection information
type RedirectionInfo struct {
	Slot            int           `json:"slot"`
	TargetNode      string        `json:"target_node"`
	RedirectionType string        `json:"redirection_type"` // MOVED, ASK
	Timestamp       time.Time     `json:"timestamp"`
	Count           int           `json:"count"`
}

// RoutingDecision represents a routing decision
type RoutingDecision struct {
	TargetNode      string                 `json:"target_node"`
	Reason          string                 `json:"reason"`
	Confidence      float64                `json:"confidence"`
	Alternatives    []string               `json:"alternatives"`
	SlotInfo        *SlotRoutingInfo       `json:"slot_info,omitempty"`
	AffinityUsed    bool                   `json:"affinity_used"`
	Redirections    int                    `json:"redirections"`
}

// SlotRoutingInfo contains slot-specific routing information
type SlotRoutingInfo struct {
	Slot            int       `json:"slot"`
	Key             string    `json:"key"`
	TargetNode      string    `json:"target_node"`
	IsExact         bool      `json:"is_exact"`
	SlotRange       SlotRange `json:"slot_range"`
}

// NewConnectionRouter creates a new connection router
func NewConnectionRouter(clusterManager *ClusterManager, policy *RoutingPolicy) *ConnectionRouter {
	if policy == nil {
		policy = DefaultRoutingPolicy()
	}

	return &ConnectionRouter{
		clusterManager:   clusterManager,
		routingPolicy:    policy,
		affinityCache:    make(map[string]*AffinityInfo),
		redirectionCache: make(map[string]*RedirectionInfo),
	}
}

// DefaultRoutingPolicy returns the default routing policy
func DefaultRoutingPolicy() *RoutingPolicy {
	return &RoutingPolicy{
		Strategy:           RoutingStrategySlotBased,
		EnableAffinity:     true,
		AffinityTimeout:    30 * time.Minute,
		LoadBalancing:      LoadBalancingModeAdaptive,
		FailoverEnabled:    true,
		FailoverTimeout:    5 * time.Second,
		SlotAware:          true,
		ReadPreference:     ReadPreferenceMasterPreferred,
		MaxRedirections:    5,
		RedirectionTimeout: 1 * time.Second,
	}
}

// RouteConnection determines the best Redis node for a connection
func (cr *ConnectionRouter) RouteConnection(ctx context.Context, clientAddr net.Addr, connectionRequest *interfaces.ConnectionRequest) (*RoutingDecision, error) {
	cr.mu.Lock()
	defer cr.mu.Unlock()

	// Check for client affinity first
	if cr.routingPolicy.EnableAffinity {
		if decision := cr.checkClientAffinity(clientAddr); decision != nil {
			return decision, nil
		}
	}

	// Apply routing strategy
	switch cr.routingPolicy.Strategy {
	case RoutingStrategyRoundRobin:
		return cr.routeRoundRobin()
	case RoutingStrategyLeastConnections:
		return cr.routeLeastConnections()
	case RoutingStrategyWeightedRoundRobin:
		return cr.routeWeightedRoundRobin()
	case RoutingStrategyClientAffinity:
		return cr.routeClientAffinity(clientAddr)
	case RoutingStrategySlotBased:
		return cr.routeSlotBased("") // No key available at connection time
	case RoutingStrategyConsistentHashing:
		return cr.routeConsistentHashing(clientAddr)
	case RoutingStrategyGeographic:
		return cr.routeGeographic(clientAddr)
	default:
		return cr.routeLeastConnections()
	}
}

// RouteCommand routes a specific Redis command based on key
func (cr *ConnectionRouter) RouteCommand(ctx context.Context, clientAddr net.Addr, command *RedisCommand) (*RoutingDecision, error) {
	if !cr.routingPolicy.SlotAware || len(command.Args) == 0 {
		return cr.RouteConnection(ctx, clientAddr, nil)
	}

	// Extract key from command
	key, err := cr.extractKeyFromCommand(command)
	if err != nil {
		// If we can't extract a key, fall back to connection-level routing
		return cr.RouteConnection(ctx, clientAddr, nil)
	}

	// Route based on slot
	return cr.routeSlotBased(key)
}

// checkClientAffinity checks if there's an existing affinity for the client
func (cr *ConnectionRouter) checkClientAffinity(clientAddr net.Addr) *RoutingDecision {
	clientKey := clientAddr.String()
	affinity, exists := cr.affinityCache[clientKey]
	
	if !exists {
		return nil
	}

	// Check if affinity has expired
	if time.Since(affinity.LastUsed) > cr.routingPolicy.AffinityTimeout {
		delete(cr.affinityCache, clientKey)
		return nil
	}

	// Check if the preferred node is still healthy
	stats := cr.clusterManager.GetClusterStats()
	nodeStats, exists := stats.NodeStats[affinity.PreferredNode]
	if !exists || !nodeStats.IsHealthy {
		delete(cr.affinityCache, clientKey)
		return nil
	}

	// Check if the preferred node has capacity
	if nodeStats.ActiveConnections >= nodeStats.MaxConnections {
		return nil // Don't use affinity if no capacity
	}

	// Update affinity info
	affinity.LastUsed = time.Now()
	affinity.UseCount++

	return &RoutingDecision{
		TargetNode:   affinity.PreferredNode,
		Reason:       "client affinity",
		Confidence:   0.9,
		AffinityUsed: true,
	}
}

// routeRoundRobin implements round-robin routing
func (cr *ConnectionRouter) routeRoundRobin() (*RoutingDecision, error) {
	stats := cr.clusterManager.GetClusterStats()
	
	var healthyNodes []string
	for nodeID, nodeStats := range stats.NodeStats {
		if nodeStats.IsHealthy && nodeStats.ActiveConnections < nodeStats.MaxConnections {
			healthyNodes = append(healthyNodes, nodeID)
		}
	}

	if len(healthyNodes) == 0 {
		return nil, fmt.Errorf("no healthy nodes available")
	}

	// Simple round-robin (could be improved with persistent state)
	selected := healthyNodes[time.Now().UnixNano()%int64(len(healthyNodes))]

	return &RoutingDecision{
		TargetNode:   selected,
		Reason:       "round-robin selection",
		Confidence:   0.7,
		Alternatives: healthyNodes,
	}, nil
}

// routeLeastConnections implements least connections routing
func (cr *ConnectionRouter) routeLeastConnections() (*RoutingDecision, error) {
	stats := cr.clusterManager.GetClusterStats()
	
	var bestNode string
	var minConnections int = -1
	var alternatives []string

	for nodeID, nodeStats := range stats.NodeStats {
		if !nodeStats.IsHealthy || nodeStats.ActiveConnections >= nodeStats.MaxConnections {
			continue
		}

		alternatives = append(alternatives, nodeID)

		if minConnections == -1 || nodeStats.ActiveConnections < minConnections {
			minConnections = nodeStats.ActiveConnections
			bestNode = nodeID
		}
	}

	if bestNode == "" {
		return nil, fmt.Errorf("no healthy nodes available")
	}

	confidence := 1.0 - (float64(minConnections) / float64(stats.MaxTotalConnections))

	return &RoutingDecision{
		TargetNode:   bestNode,
		Reason:       fmt.Sprintf("least connections (%d)", minConnections),
		Confidence:   confidence,
		Alternatives: alternatives,
	}, nil
}

// routeWeightedRoundRobin implements weighted round-robin routing
func (cr *ConnectionRouter) routeWeightedRoundRobin() (*RoutingDecision, error) {
	stats := cr.clusterManager.GetClusterStats()
	
	type weightedNode struct {
		nodeID string
		weight float64
	}

	var candidates []weightedNode
	var alternatives []string

	for nodeID, nodeStats := range stats.NodeStats {
		if !nodeStats.IsHealthy || nodeStats.ActiveConnections >= nodeStats.MaxConnections {
			continue
		}

		alternatives = append(alternatives, nodeID)

		// Calculate weight based on available capacity
		availableCapacity := float64(nodeStats.MaxConnections - nodeStats.ActiveConnections)
		weight := availableCapacity / float64(nodeStats.MaxConnections)

		candidates = append(candidates, weightedNode{
			nodeID: nodeID,
			weight: weight,
		})
	}

	if len(candidates) == 0 {
		return nil, fmt.Errorf("no healthy nodes available")
	}

	// Select based on weights
	var selected string
	var maxWeight float64
	for _, candidate := range candidates {
		if candidate.weight > maxWeight {
			maxWeight = candidate.weight
			selected = candidate.nodeID
		}
	}

	return &RoutingDecision{
		TargetNode:   selected,
		Reason:       fmt.Sprintf("weighted round-robin (weight: %.2f)", maxWeight),
		Confidence:   maxWeight,
		Alternatives: alternatives,
	}, nil
}

// routeClientAffinity creates or uses client affinity
func (cr *ConnectionRouter) routeClientAffinity(clientAddr net.Addr) (*RoutingDecision, error) {
	// First try least connections to establish affinity
	decision, err := cr.routeLeastConnections()
	if err != nil {
		return nil, err
	}

	// Create affinity for this client
	clientKey := clientAddr.String()
	cr.affinityCache[clientKey] = &AffinityInfo{
		ClientAddr:    clientAddr,
		PreferredNode: decision.TargetNode,
		LastUsed:      time.Now(),
		UseCount:      1,
		SlotAffinity:  make(map[int]string),
	}

	decision.Reason = "new client affinity created"
	decision.AffinityUsed = true

	return decision, nil
}

// routeSlotBased implements slot-based routing for Redis cluster
func (cr *ConnectionRouter) routeSlotBased(key string) (*RoutingDecision, error) {
	if key == "" {
		// No key available, fall back to least connections
		return cr.routeLeastConnections()
	}

	slot := CalculateSlot(key)
	
	// Check redirection cache first
	redirectionKey := fmt.Sprintf("slot_%d", slot)
	if redirection, exists := cr.redirectionCache[redirectionKey]; exists {
		if time.Since(redirection.Timestamp) < cr.routingPolicy.RedirectionTimeout {
			return &RoutingDecision{
				TargetNode: redirection.TargetNode,
				Reason:     fmt.Sprintf("cached %s redirection for slot %d", redirection.RedirectionType, slot),
				Confidence: 0.8,
				SlotInfo: &SlotRoutingInfo{
					Slot:       slot,
					Key:        key,
					TargetNode: redirection.TargetNode,
					IsExact:    true,
				},
				Redirections: redirection.Count,
			}, nil
		} else {
			// Expired redirection, remove it
			delete(cr.redirectionCache, redirectionKey)
		}
	}

	// Get node for slot from cluster topology
	targetNode, err := cr.clusterManager.getNodeForKey(key)
	if err != nil {
		// If slot routing fails, fall back to least connections
		decision, fallbackErr := cr.routeLeastConnections()
		if fallbackErr != nil {
			return nil, fmt.Errorf("slot routing failed and no fallback available: %v, %v", err, fallbackErr)
		}
		decision.Reason = fmt.Sprintf("slot routing failed, fallback: %s", decision.Reason)
		return decision, nil
	}

	// Check if target node is healthy
	stats := cr.clusterManager.GetClusterStats()
	nodeStats, exists := stats.NodeStats[targetNode]
	if !exists || !nodeStats.IsHealthy {
		// Node is unhealthy, try to find alternative
		alternative, altErr := cr.findAlternativeForSlot(slot)
		if altErr != nil {
			return nil, fmt.Errorf("target node %s unhealthy and no alternative found: %v", targetNode, altErr)
		}
		targetNode = alternative
	}

	return &RoutingDecision{
		TargetNode: targetNode,
		Reason:     fmt.Sprintf("slot-based routing for slot %d", slot),
		Confidence: 0.95,
		SlotInfo: &SlotRoutingInfo{
			Slot:       slot,
			Key:        key,
			TargetNode: targetNode,
			IsExact:    true,
		},
	}, nil
}

// routeConsistentHashing implements consistent hashing routing
func (cr *ConnectionRouter) routeConsistentHashing(clientAddr net.Addr) (*RoutingDecision, error) {
	// For Redis cluster, consistent hashing is essentially slot-based routing
	// This could be extended for non-cluster Redis setups
	return cr.routeLeastConnections()
}

// routeGeographic implements geographic routing
func (cr *ConnectionRouter) routeGeographic(clientAddr net.Addr) (*RoutingDecision, error) {
	// This would require IP geolocation and node geographic tagging
	// For now, fall back to least connections
	decision, err := cr.routeLeastConnections()
	if err != nil {
		return nil, err
	}

	decision.Reason = "geographic routing (fallback to least connections)"
	return decision, nil
}

// extractKeyFromCommand extracts the key from a Redis command
func (cr *ConnectionRouter) extractKeyFromCommand(command *RedisCommand) (string, error) {
	if len(command.Args) == 0 {
		return "", fmt.Errorf("empty command")
	}

	cmdName := strings.ToUpper(string(command.Args[0]))
	cmdInfo := GetCommandInfo(cmdName)
	
	if cmdInfo == nil || len(cmdInfo.KeyPositions) == 0 {
		return "", fmt.Errorf("no key positions defined for command %s", cmdName)
	}

	// Get first key position
	keyPos := cmdInfo.KeyPositions[0]
	if keyPos <= 0 || keyPos >= len(command.Args) {
		return "", fmt.Errorf("invalid key position %d for command %s", keyPos, cmdName)
	}

	return string(command.Args[keyPos]), nil
}

// findAlternativeForSlot finds an alternative node for a slot when the primary is unavailable
func (cr *ConnectionRouter) findAlternativeForSlot(slot int) (string, error) {
	// In Redis cluster, we can try replicas for read operations
	if cr.routingPolicy.ReadPreference == ReadPreferenceReplicaPreferred || 
	   cr.routingPolicy.ReadPreference == ReadPreferenceReplica {
		
		// Try to find healthy replica nodes
		healthyReplicas := cr.clusterManager.GetHealthyReplicaNodes()
		if len(healthyReplicas) > 0 {
			// Simple selection - could be improved
			return healthyReplicas[0], nil
		}
	}

	// Fall back to any healthy master
	healthyMasters := cr.clusterManager.GetHealthyMasterNodes()
	if len(healthyMasters) > 0 {
		return healthyMasters[0], nil
	}

	return "", fmt.Errorf("no healthy alternative nodes available for slot %d", slot)
}

// HandleRedirection handles MOVED/ASK cluster redirections
func (cr *ConnectionRouter) HandleRedirection(redirection *ClusterRedirection) error {
	cr.mu.Lock()
	defer cr.mu.Unlock()

	redirectionKey := fmt.Sprintf("slot_%d", redirection.Slot)
	targetNode := fmt.Sprintf("%s:%d", redirection.Host, redirection.Port)

	// Update redirection cache
	if existing, exists := cr.redirectionCache[redirectionKey]; exists {
		existing.Count++
		existing.Timestamp = time.Now()
		existing.TargetNode = targetNode
		existing.RedirectionType = redirection.Type
	} else {
		cr.redirectionCache[redirectionKey] = &RedirectionInfo{
			Slot:            redirection.Slot,
			TargetNode:      targetNode,
			RedirectionType: redirection.Type,
			Timestamp:       time.Now(),
			Count:           1,
		}
	}

	// Update cluster manager
	return cr.clusterManager.HandleRedirection(redirection)
}

// UpdateAffinityOnSuccess updates affinity information on successful connection
func (cr *ConnectionRouter) UpdateAffinityOnSuccess(clientAddr net.Addr, nodeID string, slot int) {
	cr.mu.Lock()
	defer cr.mu.Unlock()

	clientKey := clientAddr.String()
	affinity, exists := cr.affinityCache[clientKey]
	
	if !exists {
		affinity = &AffinityInfo{
			ClientAddr:    clientAddr,
			PreferredNode: nodeID,
			LastUsed:      time.Now(),
			UseCount:      1,
			SlotAffinity:  make(map[int]string),
		}
		cr.affinityCache[clientKey] = affinity
	}

	affinity.LastUsed = time.Now()
	if slot >= 0 {
		affinity.SlotAffinity[slot] = nodeID
	}
}

// CleanupExpiredAffinity removes expired affinity entries
func (cr *ConnectionRouter) CleanupExpiredAffinity() {
	cr.mu.Lock()
	defer cr.mu.Unlock()

	now := time.Now()
	for clientKey, affinity := range cr.affinityCache {
		if now.Sub(affinity.LastUsed) > cr.routingPolicy.AffinityTimeout {
			delete(cr.affinityCache, clientKey)
		}
	}

	// Also cleanup expired redirections
	for redirectionKey, redirection := range cr.redirectionCache {
		if now.Sub(redirection.Timestamp) > cr.routingPolicy.RedirectionTimeout {
			delete(cr.redirectionCache, redirectionKey)
		}
	}
}

// GetAffinityStats returns affinity statistics
func (cr *ConnectionRouter) GetAffinityStats() map[string]*AffinityInfo {
	cr.mu.RLock()
	defer cr.mu.RUnlock()

	stats := make(map[string]*AffinityInfo)
	for clientKey, affinity := range cr.affinityCache {
		// Create a copy to avoid data races
		stats[clientKey] = &AffinityInfo{
			ClientAddr:    affinity.ClientAddr,
			PreferredNode: affinity.PreferredNode,
			LastUsed:      affinity.LastUsed,
			UseCount:      affinity.UseCount,
			KeyPatterns:   append([]string(nil), affinity.KeyPatterns...),
			SlotAffinity:  make(map[int]string),
		}
		
		for slot, node := range affinity.SlotAffinity {
			stats[clientKey].SlotAffinity[slot] = node
		}
	}

	return stats
}

// GetRedirectionStats returns redirection statistics
func (cr *ConnectionRouter) GetRedirectionStats() map[string]*RedirectionInfo {
	cr.mu.RLock()
	defer cr.mu.RUnlock()

	stats := make(map[string]*RedirectionInfo)
	for key, redirection := range cr.redirectionCache {
		stats[key] = &RedirectionInfo{
			Slot:            redirection.Slot,
			TargetNode:      redirection.TargetNode,
			RedirectionType: redirection.RedirectionType,
			Timestamp:       redirection.Timestamp,
			Count:           redirection.Count,
		}
	}

	return stats
}