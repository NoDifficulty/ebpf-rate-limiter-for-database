package redis

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// RedisMetricsCollector collects Redis-specific metrics
type RedisMetricsCollector struct {
	// Connection metrics
	nodeConnections       *prometheus.GaugeVec
	clusterConnections    *prometheus.GaugeVec
	connectionsByDatabase *prometheus.GaugeVec
	connectionDuration    *prometheus.HistogramVec
	
	// Command metrics
	commandsTotal         *prometheus.CounterVec
	commandDuration       *prometheus.HistogramVec
	commandErrors         *prometheus.CounterVec
	
	// Rate limiting metrics
	rateLimitHits         *prometheus.CounterVec
	rateLimitDecisions    *prometheus.CounterVec
	tokenBucketTokens     *prometheus.GaugeVec
	
	// Cluster health metrics
	nodeHealth            *prometheus.GaugeVec
	clusterTopologyInfo   *prometheus.GaugeVec
	slotDistribution      *prometheus.GaugeVec
	
	// Routing metrics
	routingDecisions      *prometheus.CounterVec
	affinityHits          *prometheus.CounterVec
	redirections          *prometheus.CounterVec
	routingLatency        *prometheus.HistogramVec
	
	// Performance metrics
	commandResponseTime   *prometheus.HistogramVec
	keyspaceHits          *prometheus.CounterVec
	keyspaceMisses        *prometheus.CounterVec
	queueWaitTime         *prometheus.HistogramVec
	
	// Redis-specific metrics
	memoryUsage           *prometheus.GaugeVec
	clientsConnected      *prometheus.GaugeVec
	commandsProcessed     *prometheus.CounterVec
	expiredKeys           *prometheus.CounterVec
	evictedKeys           *prometheus.CounterVec
	
	// Cluster-specific metrics
	clusterState          *prometheus.GaugeVec
	clusterSlotsAssigned  *prometheus.GaugeVec
	clusterSlotsOk        *prometheus.GaugeVec
	clusterSlotsFail      *prometheus.GaugeVec
	
	// Registry
	registry              *prometheus.Registry
	
	// Synchronization
	mu                    sync.RWMutex
}

// NewRedisMetricsCollector creates a new Redis metrics collector
func NewRedisMetricsCollector(registry *prometheus.Registry) *RedisMetricsCollector {
	collector := &RedisMetricsCollector{
		registry: registry,
	}
	
	collector.initializeMetrics()
	collector.registerMetrics()
	
	return collector
}

// initializeMetrics initializes all Prometheus metrics
func (mc *RedisMetricsCollector) initializeMetrics() {
	// Connection metrics
	mc.nodeConnections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "redis_limiter_node_connections",
			Help: "Number of connections to Redis nodes",
		},
		[]string{"node_id", "host", "port", "role"},
	)
	
	mc.clusterConnections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "redis_limiter_cluster_connections",
			Help: "Total number of cluster connections",
		},
		[]string{"cluster_name"},
	)
	
	mc.connectionsByDatabase = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "redis_limiter_connections_by_database",
			Help: "Number of connections per database",
		},
		[]string{"database", "node_id"},
	)
	
	mc.connectionDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "redis_limiter_connection_duration_seconds",
			Help:    "Duration of Redis connections",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"node_id", "database"},
	)
	
	// Command metrics
	mc.commandsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "redis_limiter_commands_total",
			Help: "Total number of Redis commands",
		},
		[]string{"command_type", "command_name", "node_id", "status"},
	)
	
	mc.commandDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "redis_limiter_command_duration_seconds",
			Help:    "Duration of Redis commands",
			Buckets: []float64{0.0001, 0.001, 0.01, 0.1, 0.5, 1.0, 2.5, 5.0},
		},
		[]string{"command_type", "command_name", "node_id"},
	)
	
	mc.commandErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "redis_limiter_command_errors_total",
			Help: "Total number of Redis command errors",
		},
		[]string{"command_type", "error_type", "node_id"},
	)
	
	// Rate limiting metrics
	mc.rateLimitHits = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "redis_limiter_rate_limit_hits_total",
			Help: "Total number of rate limit hits",
		},
		[]string{"limit_type", "policy", "client_ip"},
	)
	
	mc.rateLimitDecisions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "redis_limiter_rate_limit_decisions_total",
			Help: "Total number of rate limit decisions",
		},
		[]string{"decision", "limit_type", "policy"},
	)
	
	mc.tokenBucketTokens = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "redis_limiter_token_bucket_tokens",
			Help: "Current number of tokens in token buckets",
		},
		[]string{"bucket_type", "bucket_id"},
	)
	
	// Cluster health metrics
	mc.nodeHealth = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "redis_limiter_node_health",
			Help: "Health status of Redis nodes (1 = healthy, 0 = unhealthy)",
		},
		[]string{"node_id", "host", "port", "role"},
	)
	
	mc.clusterTopologyInfo = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "redis_limiter_cluster_topology_info",
			Help: "Redis cluster topology information",
		},
		[]string{"cluster_name", "total_nodes", "healthy_nodes", "master_nodes", "replica_nodes"},
	)
	
	mc.slotDistribution = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "redis_limiter_slot_distribution",
			Help: "Distribution of slots across nodes",
		},
		[]string{"node_id", "role"},
	)
	
	// Routing metrics
	mc.routingDecisions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "redis_limiter_routing_decisions_total",
			Help: "Total number of routing decisions",
		},
		[]string{"strategy", "target_node", "reason"},
	)
	
	mc.affinityHits = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "redis_limiter_affinity_hits_total",
			Help: "Total number of client affinity hits",
		},
		[]string{"client_ip", "node_id"},
	)
	
	mc.redirections = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "redis_limiter_redirections_total",
			Help: "Total number of cluster redirections",
		},
		[]string{"redirection_type", "source_node", "target_node", "slot"},
	)
	
	mc.routingLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "redis_limiter_routing_latency_seconds",
			Help:    "Latency of routing decisions",
			Buckets: []float64{0.0001, 0.001, 0.01, 0.1, 0.5, 1.0},
		},
		[]string{"strategy"},
	)
	
	// Performance metrics
	mc.commandResponseTime = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "redis_limiter_command_response_time_seconds",
			Help:    "Response time for Redis commands",
			Buckets: []float64{0.0001, 0.001, 0.01, 0.1, 0.5, 1.0, 2.5, 5.0},
		},
		[]string{"command_type", "node_id"},
	)
	
	mc.keyspaceHits = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "redis_limiter_keyspace_hits_total",
			Help: "Total number of successful key lookups",
		},
		[]string{"node_id", "database"},
	)
	
	mc.keyspaceMisses = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "redis_limiter_keyspace_misses_total",
			Help: "Total number of failed key lookups",
		},
		[]string{"node_id", "database"},
	)
	
	mc.queueWaitTime = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "redis_limiter_queue_wait_time_seconds",
			Help:    "Time spent waiting in connection queue",
			Buckets: []float64{0.001, 0.01, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0},
		},
		[]string{"queue_type", "priority"},
	)
	
	// Redis-specific metrics
	mc.memoryUsage = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "redis_limiter_memory_usage_bytes",
			Help: "Memory usage of Redis nodes",
		},
		[]string{"node_id", "memory_type"},
	)
	
	mc.clientsConnected = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "redis_limiter_clients_connected",
			Help: "Number of clients connected to Redis nodes",
		},
		[]string{"node_id"},
	)
	
	mc.commandsProcessed = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "redis_limiter_commands_processed_total",
			Help: "Total number of commands processed",
		},
		[]string{"node_id"},
	)
	
	mc.expiredKeys = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "redis_limiter_expired_keys_total",
			Help: "Total number of expired keys",
		},
		[]string{"node_id"},
	)
	
	mc.evictedKeys = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "redis_limiter_evicted_keys_total",
			Help: "Total number of evicted keys",
		},
		[]string{"node_id"},
	)
	
	// Cluster-specific metrics
	mc.clusterState = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "redis_limiter_cluster_state",
			Help: "State of Redis cluster (1 = ok, 0 = fail)",
		},
		[]string{"cluster_name"},
	)
	
	mc.clusterSlotsAssigned = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "redis_limiter_cluster_slots_assigned",
			Help: "Number of slots assigned in cluster",
		},
		[]string{"cluster_name"},
	)
	
	mc.clusterSlotsOk = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "redis_limiter_cluster_slots_ok",
			Help: "Number of slots in ok state",
		},
		[]string{"cluster_name"},
	)
	
	mc.clusterSlotsFail = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "redis_limiter_cluster_slots_fail",
			Help: "Number of slots in fail state",
		},
		[]string{"cluster_name"},
	)
}

// registerMetrics registers all metrics with the Prometheus registry
func (mc *RedisMetricsCollector) registerMetrics() {
	mc.registry.MustRegister(
		mc.nodeConnections,
		mc.clusterConnections,
		mc.connectionsByDatabase,
		mc.connectionDuration,
		mc.commandsTotal,
		mc.commandDuration,
		mc.commandErrors,
		mc.rateLimitHits,
		mc.rateLimitDecisions,
		mc.tokenBucketTokens,
		mc.nodeHealth,
		mc.clusterTopologyInfo,
		mc.slotDistribution,
		mc.routingDecisions,
		mc.affinityHits,
		mc.redirections,
		mc.routingLatency,
		mc.commandResponseTime,
		mc.keyspaceHits,
		mc.keyspaceMisses,
		mc.queueWaitTime,
		mc.memoryUsage,
		mc.clientsConnected,
		mc.commandsProcessed,
		mc.expiredKeys,
		mc.evictedKeys,
		mc.clusterState,
		mc.clusterSlotsAssigned,
		mc.clusterSlotsOk,
		mc.clusterSlotsFail,
	)
}

// UpdateNodeConnections updates node connection metrics
func (mc *RedisMetricsCollector) UpdateNodeConnections(nodeID, host, port, role string, connections int) {
	mc.nodeConnections.WithLabelValues(nodeID, host, port, role).Set(float64(connections))
}

// UpdateClusterConnections updates cluster connection metrics
func (mc *RedisMetricsCollector) UpdateClusterConnections(clusterName string, connections int) {
	mc.clusterConnections.WithLabelValues(clusterName).Set(float64(connections))
}

// UpdateConnectionsByDatabase updates database connection metrics
func (mc *RedisMetricsCollector) UpdateConnectionsByDatabase(database, nodeID string, connections int) {
	mc.connectionsByDatabase.WithLabelValues(database, nodeID).Set(float64(connections))
}

// RecordConnectionDuration records connection duration
func (mc *RedisMetricsCollector) RecordConnectionDuration(nodeID, database string, duration time.Duration) {
	mc.connectionDuration.WithLabelValues(nodeID, database).Observe(duration.Seconds())
}

// RecordCommand records a Redis command
func (mc *RedisMetricsCollector) RecordCommand(commandType, commandName, nodeID, status string) {
	mc.commandsTotal.WithLabelValues(commandType, commandName, nodeID, status).Inc()
}

// RecordCommandDuration records command duration
func (mc *RedisMetricsCollector) RecordCommandDuration(commandType, commandName, nodeID string, duration time.Duration) {
	mc.commandDuration.WithLabelValues(commandType, commandName, nodeID).Observe(duration.Seconds())
}

// RecordCommandError records a command error
func (mc *RedisMetricsCollector) RecordCommandError(commandType, errorType, nodeID string) {
	mc.commandErrors.WithLabelValues(commandType, errorType, nodeID).Inc()
}

// RecordRateLimitHit records a rate limit hit
func (mc *RedisMetricsCollector) RecordRateLimitHit(limitType, policy, clientIP string) {
	mc.rateLimitHits.WithLabelValues(limitType, policy, clientIP).Inc()
}

// RecordRateLimitDecision records a rate limit decision
func (mc *RedisMetricsCollector) RecordRateLimitDecision(decision, limitType, policy string) {
	mc.rateLimitDecisions.WithLabelValues(decision, limitType, policy).Inc()
}

// UpdateTokenBucketTokens updates token bucket metrics
func (mc *RedisMetricsCollector) UpdateTokenBucketTokens(bucketType, bucketID string, tokens int) {
	mc.tokenBucketTokens.WithLabelValues(bucketType, bucketID).Set(float64(tokens))
}

// UpdateNodeHealth updates node health metrics
func (mc *RedisMetricsCollector) UpdateNodeHealth(nodeID, host, port, role string, healthy bool) {
	healthValue := 0.0
	if healthy {
		healthValue = 1.0
	}
	mc.nodeHealth.WithLabelValues(nodeID, host, port, role).Set(healthValue)
}

// UpdateClusterTopology updates cluster topology metrics
func (mc *RedisMetricsCollector) UpdateClusterTopology(clusterName string, totalNodes, healthyNodes, masterNodes, replicaNodes int) {
	mc.clusterTopologyInfo.WithLabelValues(
		clusterName,
		formatInt(totalNodes),
		formatInt(healthyNodes),
		formatInt(masterNodes),
		formatInt(replicaNodes),
	).Set(1.0)
}

// UpdateSlotDistribution updates slot distribution metrics
func (mc *RedisMetricsCollector) UpdateSlotDistribution(nodeID, role string, slotCount int) {
	mc.slotDistribution.WithLabelValues(nodeID, role).Set(float64(slotCount))
}

// RecordRoutingDecision records a routing decision
func (mc *RedisMetricsCollector) RecordRoutingDecision(strategy, targetNode, reason string) {
	mc.routingDecisions.WithLabelValues(strategy, targetNode, reason).Inc()
}

// RecordAffinityHit records a client affinity hit
func (mc *RedisMetricsCollector) RecordAffinityHit(clientIP, nodeID string) {
	mc.affinityHits.WithLabelValues(clientIP, nodeID).Inc()
}

// RecordRedirection records a cluster redirection
func (mc *RedisMetricsCollector) RecordRedirection(redirectionType, sourceNode, targetNode, slot string) {
	mc.redirections.WithLabelValues(redirectionType, sourceNode, targetNode, slot).Inc()
}

// RecordRoutingLatency records routing decision latency
func (mc *RedisMetricsCollector) RecordRoutingLatency(strategy string, latency time.Duration) {
	mc.routingLatency.WithLabelValues(strategy).Observe(latency.Seconds())
}

// RecordCommandResponseTime records command response time
func (mc *RedisMetricsCollector) RecordCommandResponseTime(commandType, nodeID string, responseTime time.Duration) {
	mc.commandResponseTime.WithLabelValues(commandType, nodeID).Observe(responseTime.Seconds())
}

// RecordKeyspaceHit records a keyspace hit
func (mc *RedisMetricsCollector) RecordKeyspaceHit(nodeID, database string) {
	mc.keyspaceHits.WithLabelValues(nodeID, database).Inc()
}

// RecordKeyspaceMiss records a keyspace miss
func (mc *RedisMetricsCollector) RecordKeyspaceMiss(nodeID, database string) {
	mc.keyspaceMisses.WithLabelValues(nodeID, database).Inc()
}

// RecordQueueWaitTime records queue wait time
func (mc *RedisMetricsCollector) RecordQueueWaitTime(queueType, priority string, waitTime time.Duration) {
	mc.queueWaitTime.WithLabelValues(queueType, priority).Observe(waitTime.Seconds())
}

// UpdateMemoryUsage updates memory usage metrics
func (mc *RedisMetricsCollector) UpdateMemoryUsage(nodeID, memoryType string, bytes int64) {
	mc.memoryUsage.WithLabelValues(nodeID, memoryType).Set(float64(bytes))
}

// UpdateClientsConnected updates clients connected metrics
func (mc *RedisMetricsCollector) UpdateClientsConnected(nodeID string, clients int) {
	mc.clientsConnected.WithLabelValues(nodeID).Set(float64(clients))
}

// RecordCommandsProcessed records commands processed
func (mc *RedisMetricsCollector) RecordCommandsProcessed(nodeID string, count int64) {
	mc.commandsProcessed.WithLabelValues(nodeID).Add(float64(count))
}

// RecordExpiredKeys records expired keys
func (mc *RedisMetricsCollector) RecordExpiredKeys(nodeID string, count int64) {
	mc.expiredKeys.WithLabelValues(nodeID).Add(float64(count))
}

// RecordEvictedKeys records evicted keys
func (mc *RedisMetricsCollector) RecordEvictedKeys(nodeID string, count int64) {
	mc.evictedKeys.WithLabelValues(nodeID).Add(float64(count))
}

// UpdateClusterState updates cluster state metrics
func (mc *RedisMetricsCollector) UpdateClusterState(clusterName string, isOk bool) {
	stateValue := 0.0
	if isOk {
		stateValue = 1.0
	}
	mc.clusterState.WithLabelValues(clusterName).Set(stateValue)
}

// UpdateClusterSlots updates cluster slot metrics
func (mc *RedisMetricsCollector) UpdateClusterSlots(clusterName string, assigned, ok, fail int) {
	mc.clusterSlotsAssigned.WithLabelValues(clusterName).Set(float64(assigned))
	mc.clusterSlotsOk.WithLabelValues(clusterName).Set(float64(ok))
	mc.clusterSlotsFail.WithLabelValues(clusterName).Set(float64(fail))
}

// CollectClusterMetrics collects comprehensive cluster metrics
func (mc *RedisMetricsCollector) CollectClusterMetrics(clusterManager *ClusterManager) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	
	stats := clusterManager.GetClusterStats()
	
	// Update cluster-level metrics
	mc.UpdateClusterConnections("default", stats.TotalConnections)
	mc.UpdateClusterTopology("default", stats.TotalNodes, stats.HealthyNodes, stats.MasterNodes, stats.ReplicaNodes)
	mc.UpdateClusterSlots("default", stats.SlotsAssigned, stats.SlotsAssigned, 0)
	
	// Update node-specific metrics
	for nodeID, nodeStats := range stats.NodeStats {
		// Extract host and port from nodeID (format: "host:port")
		host, port := extractHostPort(nodeID)
		roleStr := string(nodeStats.Role)
		
		mc.UpdateNodeConnections(nodeID, host, port, roleStr, nodeStats.ActiveConnections)
		mc.UpdateNodeHealth(nodeID, host, port, roleStr, nodeStats.IsHealthy)
		mc.UpdateSlotDistribution(nodeID, roleStr, nodeStats.SlotCount)
	}
}

// CollectRateLimitMetrics collects rate limiting metrics
func (mc *RedisMetricsCollector) CollectRateLimitMetrics(rateLimiter *RedisRateLimiter) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	
	stats := rateLimiter.GetStats()
	
	// Update token bucket metrics
	for bucketID, bucketStats := range stats.BucketStats {
		bucketType := "global"
		if strings.Contains(bucketID, "client") {
			bucketType = "client"
		} else if strings.Contains(bucketID, "node") {
			bucketType = "node"
		}
		
		mc.UpdateTokenBucketTokens(bucketType, bucketID, bucketStats.Tokens)
	}
}

// CollectRoutingMetrics collects routing metrics
func (mc *RedisMetricsCollector) CollectRoutingMetrics(router *ConnectionRouter) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	
	affinityStats := router.GetAffinityStats()
	
	// Update affinity metrics
	for clientIP, affinity := range affinityStats {
		mc.RecordAffinityHit(clientIP, affinity.PreferredNode)
	}
	
	// Update redirection metrics
	redirectionStats := router.GetRedirectionStats()
	for _, redirection := range redirectionStats {
		mc.RecordRedirection(
			redirection.RedirectionType,
			"", // source node not tracked in current implementation
			redirection.TargetNode,
			formatInt(redirection.Slot),
		)
	}
}

// extractHostPort extracts host and port from a nodeID string
func extractHostPort(nodeID string) (string, string) {
	parts := strings.Split(nodeID, ":")
	if len(parts) == 2 {
		return parts[0], parts[1]
	}
	return nodeID, "6379"
}

// formatInt formats an integer as a string
func formatInt(i int) string {
	return fmt.Sprintf("%d", i)
}

// GetMetricsSnapshot returns a snapshot of current metrics
func (mc *RedisMetricsCollector) GetMetricsSnapshot() *RedisMetricsSnapshot {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	
	return &RedisMetricsSnapshot{
		Timestamp: time.Now(),
		// Additional snapshot data would be populated here
	}
}

// RedisMetricsSnapshot represents a point-in-time snapshot of metrics
type RedisMetricsSnapshot struct {
	Timestamp               time.Time `json:"timestamp"`
	TotalConnections        int       `json:"total_connections"`
	TotalCommands           int64     `json:"total_commands"`
	TotalRateLimitHits      int64     `json:"total_rate_limit_hits"`
	HealthyNodes            int       `json:"healthy_nodes"`
	TotalNodes              int       `json:"total_nodes"`
	AvgResponseTime         float64   `json:"avg_response_time"`
	AvgConnectionDuration   float64   `json:"avg_connection_duration"`
	SlotsAssigned           int       `json:"slots_assigned"`
	ClusterState            string    `json:"cluster_state"`
}