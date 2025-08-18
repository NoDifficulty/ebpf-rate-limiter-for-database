package mongodb

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// ConnectionRouter handles intelligent routing of connections to mongos instances
type ConnectionRouter struct {
	clusterManager *ClusterManager
	routingPolicy  *RoutingPolicy
	affinityCache  map[string]*AffinityInfo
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
	ShardKeyAware      bool              `json:"shard_key_aware"`
	ReadPreference     ReadPreference    `json:"read_preference"`
	WriteConcern       WriteConcern      `json:"write_concern"`
}

// RoutingStrategy defines the routing strategy
type RoutingStrategy int

const (
	RoutingStrategyRoundRobin RoutingStrategy = iota
	RoutingStrategyLeastConnections
	RoutingStrategyWeightedRoundRobin
	RoutingStrategyClientAffinity
	RoutingStrategyShardKeyBased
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

// ReadPreference defines MongoDB read preference
type ReadPreference int

const (
	ReadPreferencePrimary ReadPreference = iota
	ReadPreferencePrimaryPreferred
	ReadPreferenceSecondary
	ReadPreferenceSecondaryPreferred
	ReadPreferenceNearest
)

// WriteConcern defines MongoDB write concern
type WriteConcern struct {
	W         interface{} `json:"w"`         // Write concern (number or "majority")
	J         bool        `json:"j"`         // Journal acknowledgment
	WTimeout  int         `json:"wtimeout"`  // Write timeout in milliseconds
}

// AffinityInfo stores client affinity information
type AffinityInfo struct {
	ClientAddr      net.Addr    `json:"client_addr"`
	PreferredMongos string      `json:"preferred_mongos"`
	LastUsed        time.Time   `json:"last_used"`
	UseCount        int         `json:"use_count"`
	ShardKeys       []string    `json:"shard_keys"`
	DatabaseAffinity map[string]string `json:"database_affinity"`
}

// RoutingDecision represents a routing decision
type RoutingDecision struct {
	TargetMongos    string                 `json:"target_mongos"`
	Reason          string                 `json:"reason"`
	Confidence      float64                `json:"confidence"`
	Alternatives    []string               `json:"alternatives"`
	ShardInfo       *ShardRoutingInfo      `json:"shard_info,omitempty"`
	AffinityUsed    bool                   `json:"affinity_used"`
}

// ShardRoutingInfo contains shard-specific routing information
type ShardRoutingInfo struct {
	TargetShard     string    `json:"target_shard"`
	ShardKey        string    `json:"shard_key"`
	ChunkRange      string    `json:"chunk_range"`
	IsTargeted      bool      `json:"is_targeted"`
}

// NewConnectionRouter creates a new connection router
func NewConnectionRouter(clusterManager *ClusterManager, policy *RoutingPolicy) *ConnectionRouter {
	if policy == nil {
		policy = DefaultRoutingPolicy()
	}

	return &ConnectionRouter{
		clusterManager: clusterManager,
		routingPolicy:  policy,
		affinityCache:  make(map[string]*AffinityInfo),
	}
}

// DefaultRoutingPolicy returns the default routing policy
func DefaultRoutingPolicy() *RoutingPolicy {
	return &RoutingPolicy{
		Strategy:           RoutingStrategyLeastConnections,
		EnableAffinity:     true,
		AffinityTimeout:    30 * time.Minute,
		LoadBalancing:      LoadBalancingModeAdaptive,
		FailoverEnabled:    true,
		FailoverTimeout:    5 * time.Second,
		ShardKeyAware:      true,
		ReadPreference:     ReadPreferencePrimaryPreferred,
		WriteConcern: WriteConcern{
			W:        "majority",
			J:        true,
			WTimeout: 10000,
		},
	}
}

// RouteConnection determines the best mongos instance for a connection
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
	case RoutingStrategyShardKeyBased:
		return cr.routeShardKeyBased(connectionRequest)
	case RoutingStrategyGeographic:
		return cr.routeGeographic(clientAddr)
	default:
		return cr.routeLeastConnections()
	}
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

	// Check if the preferred mongos is still healthy
	stats := cr.clusterManager.GetClusterStats()
	mongosStats, exists := stats.MongosStats[affinity.PreferredMongos]
	if !exists || !mongosStats.IsHealthy {
		delete(cr.affinityCache, clientKey)
		return nil
	}

	// Check if the preferred mongos has capacity
	if mongosStats.ActiveConnections >= mongosStats.MaxConnections {
		return nil // Don't use affinity if no capacity
	}

	// Update affinity info
	affinity.LastUsed = time.Now()
	affinity.UseCount++

	return &RoutingDecision{
		TargetMongos: affinity.PreferredMongos,
		Reason:       "client affinity",
		Confidence:   0.9,
		AffinityUsed: true,
	}
}

// routeRoundRobin implements round-robin routing
func (cr *ConnectionRouter) routeRoundRobin() (*RoutingDecision, error) {
	stats := cr.clusterManager.GetClusterStats()
	
	var healthyMongos []string
	for mongosID, mongosStats := range stats.MongosStats {
		if mongosStats.IsHealthy && mongosStats.ActiveConnections < mongosStats.MaxConnections {
			healthyMongos = append(healthyMongos, mongosID)
		}
	}

	if len(healthyMongos) == 0 {
		return nil, fmt.Errorf("no healthy mongos instances available")
	}

	// Simple round-robin (could be improved with persistent state)
	selected := healthyMongos[time.Now().UnixNano()%int64(len(healthyMongos))]

	return &RoutingDecision{
		TargetMongos: selected,
		Reason:       "round-robin selection",
		Confidence:   0.7,
		Alternatives: healthyMongos,
	}, nil
}

// routeLeastConnections implements least connections routing
func (cr *ConnectionRouter) routeLeastConnections() (*RoutingDecision, error) {
	stats := cr.clusterManager.GetClusterStats()
	
	var bestMongos string
	var minConnections int = -1
	var alternatives []string

	for mongosID, mongosStats := range stats.MongosStats {
		if !mongosStats.IsHealthy || mongosStats.ActiveConnections >= mongosStats.MaxConnections {
			continue
		}

		alternatives = append(alternatives, mongosID)

		if minConnections == -1 || mongosStats.ActiveConnections < minConnections {
			minConnections = mongosStats.ActiveConnections
			bestMongos = mongosID
		}
	}

	if bestMongos == "" {
		return nil, fmt.Errorf("no healthy mongos instances available")
	}

	confidence := 1.0 - (float64(minConnections) / float64(stats.MaxTotalConnections))

	return &RoutingDecision{
		TargetMongos: bestMongos,
		Reason:       fmt.Sprintf("least connections (%d)", minConnections),
		Confidence:   confidence,
		Alternatives: alternatives,
	}, nil
}

// routeWeightedRoundRobin implements weighted round-robin routing
func (cr *ConnectionRouter) routeWeightedRoundRobin() (*RoutingDecision, error) {
	stats := cr.clusterManager.GetClusterStats()
	
	type weightedMongos struct {
		mongosID string
		weight   float64
	}

	var candidates []weightedMongos
	var alternatives []string

	for mongosID, mongosStats := range stats.MongosStats {
		if !mongosStats.IsHealthy || mongosStats.ActiveConnections >= mongosStats.MaxConnections {
			continue
		}

		alternatives = append(alternatives, mongosID)

		// Calculate weight based on available capacity
		availableCapacity := float64(mongosStats.MaxConnections - mongosStats.ActiveConnections)
		weight := availableCapacity / float64(mongosStats.MaxConnections)

		candidates = append(candidates, weightedMongos{
			mongosID: mongosID,
			weight:   weight,
		})
	}

	if len(candidates) == 0 {
		return nil, fmt.Errorf("no healthy mongos instances available")
	}

	// Select based on weights
	var totalWeight float64
	for _, candidate := range candidates {
		totalWeight += candidate.weight
	}

	// Simple weighted selection
	var selected string
	var maxWeight float64
	for _, candidate := range candidates {
		if candidate.weight > maxWeight {
			maxWeight = candidate.weight
			selected = candidate.mongosID
		}
	}

	return &RoutingDecision{
		TargetMongos: selected,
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
		ClientAddr:       clientAddr,
		PreferredMongos:  decision.TargetMongos,
		LastUsed:         time.Now(),
		UseCount:         1,
		DatabaseAffinity: make(map[string]string),
	}

	decision.Reason = "new client affinity created"
	decision.AffinityUsed = true

	return decision, nil
}

// routeShardKeyBased implements shard key-aware routing
func (cr *ConnectionRouter) routeShardKeyBased(connectionRequest *interfaces.ConnectionRequest) (*RoutingDecision, error) {
	// This would require parsing the actual MongoDB command to extract shard keys
	// For now, fall back to least connections
	// TODO: Implement shard key extraction from MongoDB commands
	
	decision, err := cr.routeLeastConnections()
	if err != nil {
		return nil, err
	}

	decision.Reason = "shard key routing (fallback to least connections)"
	return decision, nil
}

// routeGeographic implements geographic routing
func (cr *ConnectionRouter) routeGeographic(clientAddr net.Addr) (*RoutingDecision, error) {
	// This would require IP geolocation and mongos geographic tagging
	// For now, fall back to least connections
	// TODO: Implement geographic routing based on client IP and mongos location
	
	decision, err := cr.routeLeastConnections()
	if err != nil {
		return nil, err
	}

	decision.Reason = "geographic routing (fallback to least connections)"
	return decision, nil
}

// UpdateAffinityOnSuccess updates affinity information on successful connection
func (cr *ConnectionRouter) UpdateAffinityOnSuccess(clientAddr net.Addr, mongosID string, database string) {
	cr.mu.Lock()
	defer cr.mu.Unlock()

	clientKey := clientAddr.String()
	affinity, exists := cr.affinityCache[clientKey]
	
	if !exists {
		affinity = &AffinityInfo{
			ClientAddr:       clientAddr,
			PreferredMongos:  mongosID,
			LastUsed:         time.Now(),
			UseCount:         1,
			DatabaseAffinity: make(map[string]string),
		}
		cr.affinityCache[clientKey] = affinity
	}

	affinity.LastUsed = time.Now()
	if database != "" {
		affinity.DatabaseAffinity[database] = mongosID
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
}

// GetAffinityStats returns affinity statistics
func (cr *ConnectionRouter) GetAffinityStats() map[string]*AffinityInfo {
	cr.mu.RLock()
	defer cr.mu.RUnlock()

	stats := make(map[string]*AffinityInfo)
	for clientKey, affinity := range cr.affinityCache {
		// Create a copy to avoid data races
		stats[clientKey] = &AffinityInfo{
			ClientAddr:       affinity.ClientAddr,
			PreferredMongos:  affinity.PreferredMongos,
			LastUsed:         affinity.LastUsed,
			UseCount:         affinity.UseCount,
			ShardKeys:        append([]string(nil), affinity.ShardKeys...),
			DatabaseAffinity: make(map[string]string),
		}
		
		for db, mongos := range affinity.DatabaseAffinity {
			stats[clientKey].DatabaseAffinity[db] = mongos
		}
	}

	return stats
}