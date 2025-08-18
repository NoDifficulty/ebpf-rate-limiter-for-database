package cassandra

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// CassandraMetricsCollector collects Cassandra-specific metrics
type CassandraMetricsCollector struct {
	// Connection metrics
	nodeConnections       *prometheus.GaugeVec
	clusterConnections    *prometheus.GaugeVec
	connectionsByKeyspace *prometheus.GaugeVec
	connectionDuration    *prometheus.HistogramVec
	
	// Query metrics
	queriesTotal          *prometheus.CounterVec
	queryDuration         *prometheus.HistogramVec
	queryErrors           *prometheus.CounterVec
	
	// Rate limiting metrics
	rateLimitHits         *prometheus.CounterVec
	rateLimitDecisions    *prometheus.CounterVec
	tokenBucketTokens     *prometheus.GaugeVec
	
	// Cluster health metrics
	nodeHealth            *prometheus.GaugeVec
	clusterTopologyInfo   *prometheus.GaugeVec
	tokenDistribution     *prometheus.GaugeVec
	
	// Routing metrics
	routingDecisions      *prometheus.CounterVec
	tokenAwareRoutes      *prometheus.CounterVec
	affinityHits          *prometheus.CounterVec
	routingLatency        *prometheus.HistogramVec
	
	// Performance metrics
	queryResponseTime     *prometheus.HistogramVec
	slowQueries           *prometheus.CounterVec
	connectionsRefused    *prometheus.CounterVec
	
	// Cassandra-specific metrics
	cassandraOperations   *prometheus.CounterVec
	keyspaceQueries       *prometheus.CounterVec
	tableQueries          *prometheus.CounterVec
	consistencyLevelQueries *prometheus.CounterVec
	
	// Token ring metrics
	tokenRingHealth       *prometheus.GaugeVec
	replicaHealth         *prometheus.GaugeVec
	datacentersActive     *prometheus.GaugeVec
	
	// Query complexity metrics
	queryCostDistribution *prometheus.HistogramVec
	batchSizeDistribution *prometheus.HistogramVec
	queryComplexity       *prometheus.CounterVec
	
	// Cluster-specific metrics
	clusterState          *prometheus.GaugeVec
	nodeRoles             *prometheus.GaugeVec
	datacenterLoad        *prometheus.GaugeVec
	
	// Registry
	registry              *prometheus.Registry
	
	// Synchronization
	mu                    sync.RWMutex
}

// NewCassandraMetricsCollector creates a new Cassandra metrics collector
func NewCassandraMetricsCollector(registry *prometheus.Registry) *CassandraMetricsCollector {
	collector := &CassandraMetricsCollector{
		registry: registry,
	}
	
	collector.initializeMetrics()
	collector.registerMetrics()
	
	return collector
}

// initializeMetrics initializes all Prometheus metrics
func (mc *CassandraMetricsCollector) initializeMetrics() {
	// Connection metrics
	mc.nodeConnections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cassandra_limiter_node_connections",
			Help: "Number of connections to Cassandra nodes",
		},
		[]string{"node_id", "host", "port", "role", "datacenter", "rack"},
	)
	
	mc.clusterConnections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cassandra_limiter_cluster_connections",
			Help: "Total number of cluster connections",
		},
		[]string{"cluster_name", "datacenter"},
	)
	
	mc.connectionsByKeyspace = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cassandra_limiter_connections_by_keyspace",
			Help: "Number of connections per keyspace",
		},
		[]string{"keyspace", "node_id"},
	)
	
	mc.connectionDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "cassandra_limiter_connection_duration_seconds",
			Help:    "Duration of Cassandra connections",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"node_id", "keyspace"},
	)
	
	// Query metrics
	mc.queriesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cassandra_limiter_queries_total",
			Help: "Total number of Cassandra queries",
		},
		[]string{"query_type", "keyspace", "table", "node_id", "status", "consistency_level"},
	)
	
	mc.queryDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "cassandra_limiter_query_duration_seconds",
			Help:    "Duration of Cassandra queries",
			Buckets: []float64{0.0001, 0.001, 0.01, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0},
		},
		[]string{"query_type", "keyspace", "table", "node_id"},
	)
	
	mc.queryErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cassandra_limiter_query_errors_total",
			Help: "Total number of Cassandra query errors",
		},
		[]string{"query_type", "error_type", "node_id", "keyspace"},
	)
	
	// Rate limiting metrics
	mc.rateLimitHits = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cassandra_limiter_rate_limit_hits_total",
			Help: "Total number of rate limit hits",
		},
		[]string{"limit_type", "policy", "client_ip", "keyspace", "table"},
	)
	
	mc.rateLimitDecisions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cassandra_limiter_rate_limit_decisions_total",
			Help: "Total number of rate limit decisions",
		},
		[]string{"decision", "limit_type", "policy"},
	)
	
	mc.tokenBucketTokens = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cassandra_limiter_token_bucket_tokens",
			Help: "Current number of tokens in token buckets",
		},
		[]string{"bucket_type", "bucket_id"},
	)
	
	// Cluster health metrics
	mc.nodeHealth = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cassandra_limiter_node_health",
			Help: "Health status of Cassandra nodes (1 = healthy, 0 = unhealthy)",
		},
		[]string{"node_id", "host", "port", "role", "datacenter", "rack"},
	)
	
	mc.clusterTopologyInfo = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cassandra_limiter_cluster_topology_info",
			Help: "Cassandra cluster topology information",
		},
		[]string{"cluster_name", "total_nodes", "healthy_nodes", "coordinators", "seeds", "datacenters"},
	)
	
	mc.tokenDistribution = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cassandra_limiter_token_distribution",
			Help: "Token distribution across Cassandra nodes",
		},
		[]string{"node_id", "datacenter", "token_range_start", "token_range_end"},
	)
	
	// Routing metrics
	mc.routingDecisions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cassandra_limiter_routing_decisions_total",
			Help: "Total number of routing decisions",
		},
		[]string{"strategy", "target_node", "reason", "confidence_level"},
	)
	
	mc.tokenAwareRoutes = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cassandra_limiter_token_aware_routes_total",
			Help: "Total number of token-aware routing decisions",
		},
		[]string{"keyspace", "table", "target_node", "token_range"},
	)
	
	mc.affinityHits = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cassandra_limiter_affinity_hits_total",
			Help: "Total number of client affinity hits",
		},
		[]string{"client_ip", "node_id", "affinity_type"},
	)
	
	mc.routingLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "cassandra_limiter_routing_latency_seconds",
			Help:    "Latency of routing decisions",
			Buckets: []float64{0.0001, 0.001, 0.01, 0.1, 0.5, 1.0},
		},
		[]string{"strategy", "node_count"},
	)
	
	// Performance metrics
	mc.queryResponseTime = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "cassandra_limiter_query_response_time_seconds",
			Help:    "Response time for Cassandra queries",
			Buckets: []float64{0.0001, 0.001, 0.01, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0},
		},
		[]string{"query_type", "node_id", "keyspace"},
	)
	
	mc.slowQueries = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cassandra_limiter_slow_queries_total",
			Help: "Total number of slow queries",
		},
		[]string{"node_id", "keyspace", "table", "query_type"},
	)
	
	mc.connectionsRefused = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cassandra_limiter_connections_refused_total",
			Help: "Total number of refused connections",
		},
		[]string{"node_id", "reason", "client_ip"},
	)
	
	// Cassandra-specific metrics
	mc.cassandraOperations = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cassandra_limiter_operations_total",
			Help: "Total number of Cassandra operations",
		},
		[]string{"operation_type", "node_id", "status"},
	)
	
	mc.keyspaceQueries = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cassandra_limiter_keyspace_queries_total",
			Help: "Total number of queries per keyspace",
		},
		[]string{"keyspace", "query_type", "node_id"},
	)
	
	mc.tableQueries = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cassandra_limiter_table_queries_total",
			Help: "Total number of queries per table",
		},
		[]string{"keyspace", "table", "query_type", "node_id"},
	)
	
	mc.consistencyLevelQueries = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cassandra_limiter_consistency_level_queries_total",
			Help: "Total number of queries by consistency level",
		},
		[]string{"consistency_level", "query_type", "node_id"},
	)
	
	// Token ring metrics
	mc.tokenRingHealth = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cassandra_limiter_token_ring_health",
			Help: "Health of the Cassandra token ring (1 = healthy, 0 = unhealthy)",
		},
		[]string{"datacenter", "rack"},
	)
	
	mc.replicaHealth = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cassandra_limiter_replica_health",
			Help: "Health of replicas for keyspaces",
		},
		[]string{"keyspace", "replica_node", "datacenter"},
	)
	
	mc.datacentersActive = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cassandra_limiter_datacenters_active",
			Help: "Number of active datacenters",
		},
		[]string{"cluster_name"},
	)
	
	// Query complexity metrics
	mc.queryCostDistribution = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "cassandra_limiter_query_cost_distribution",
			Help:    "Distribution of query costs",
			Buckets: []float64{1, 2, 5, 10, 20, 50, 100, 200, 500},
		},
		[]string{"query_type", "keyspace", "has_allow_filtering"},
	)
	
	mc.batchSizeDistribution = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "cassandra_limiter_batch_size_distribution",
			Help:    "Distribution of batch sizes",
			Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500},
		},
		[]string{"batch_type", "node_id"},
	)
	
	mc.queryComplexity = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cassandra_limiter_query_complexity_total",
			Help: "Total number of queries by complexity level",
		},
		[]string{"complexity_level", "query_type", "keyspace"},
	)
	
	// Cluster-specific metrics
	mc.clusterState = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cassandra_limiter_cluster_state",
			Help: "State of Cassandra cluster (1 = healthy, 0 = unhealthy)",
		},
		[]string{"cluster_name", "datacenter"},
	)
	
	mc.nodeRoles = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cassandra_limiter_node_roles",
			Help: "Node roles in the cluster",
		},
		[]string{"node_id", "role", "datacenter", "is_seed"},
	)
	
	mc.datacenterLoad = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cassandra_limiter_datacenter_load",
			Help: "Load distribution across datacenters",
		},
		[]string{"datacenter", "load_type"},
	)
}

// registerMetrics registers all metrics with the Prometheus registry
func (mc *CassandraMetricsCollector) registerMetrics() {
	if mc.registry == nil {
		mc.registry = prometheus.NewRegistry()
	}
	
	mc.registry.MustRegister(
		mc.nodeConnections,
		mc.clusterConnections,
		mc.connectionsByKeyspace,
		mc.connectionDuration,
		mc.queriesTotal,
		mc.queryDuration,
		mc.queryErrors,
		mc.rateLimitHits,
		mc.rateLimitDecisions,
		mc.tokenBucketTokens,
		mc.nodeHealth,
		mc.clusterTopologyInfo,
		mc.tokenDistribution,
		mc.routingDecisions,
		mc.tokenAwareRoutes,
		mc.affinityHits,
		mc.routingLatency,
		mc.queryResponseTime,
		mc.slowQueries,
		mc.connectionsRefused,
		mc.cassandraOperations,
		mc.keyspaceQueries,
		mc.tableQueries,
		mc.consistencyLevelQueries,
		mc.tokenRingHealth,
		mc.replicaHealth,
		mc.datacentersActive,
		mc.queryCostDistribution,
		mc.batchSizeDistribution,
		mc.queryComplexity,
		mc.clusterState,
		mc.nodeRoles,
		mc.datacenterLoad,
	)
}

// UpdateNodeConnections updates node connection metrics
func (mc *CassandraMetricsCollector) UpdateNodeConnections(nodeID, host, port, role, datacenter, rack string, connections int) {
	mc.nodeConnections.WithLabelValues(nodeID, host, port, role, datacenter, rack).Set(float64(connections))
}

// UpdateClusterConnections updates cluster connection metrics
func (mc *CassandraMetricsCollector) UpdateClusterConnections(clusterName, datacenter string, connections int) {
	mc.clusterConnections.WithLabelValues(clusterName, datacenter).Set(float64(connections))
}

// UpdateConnectionsByKeyspace updates keyspace connection metrics
func (mc *CassandraMetricsCollector) UpdateConnectionsByKeyspace(keyspace, nodeID string, connections int) {
	mc.connectionsByKeyspace.WithLabelValues(keyspace, nodeID).Set(float64(connections))
}

// RecordConnectionDuration records connection duration
func (mc *CassandraMetricsCollector) RecordConnectionDuration(nodeID, keyspace string, duration time.Duration) {
	mc.connectionDuration.WithLabelValues(nodeID, keyspace).Observe(duration.Seconds())
}

// RecordQuery records a Cassandra query
func (mc *CassandraMetricsCollector) RecordQuery(queryType, keyspace, table, nodeID, status, consistencyLevel string) {
	mc.queriesTotal.WithLabelValues(queryType, keyspace, table, nodeID, status, consistencyLevel).Inc()
}

// RecordQueryDuration records query duration
func (mc *CassandraMetricsCollector) RecordQueryDuration(queryType, keyspace, table, nodeID string, duration time.Duration) {
	mc.queryDuration.WithLabelValues(queryType, keyspace, table, nodeID).Observe(duration.Seconds())
}

// RecordQueryError records a query error
func (mc *CassandraMetricsCollector) RecordQueryError(queryType, errorType, nodeID, keyspace string) {
	mc.queryErrors.WithLabelValues(queryType, errorType, nodeID, keyspace).Inc()
}

// RecordRateLimitHit records a rate limit hit
func (mc *CassandraMetricsCollector) RecordRateLimitHit(limitType, policy, clientIP, keyspace, table string) {
	mc.rateLimitHits.WithLabelValues(limitType, policy, clientIP, keyspace, table).Inc()
}

// RecordRateLimitDecision records a rate limit decision
func (mc *CassandraMetricsCollector) RecordRateLimitDecision(decision, limitType, policy string) {
	mc.rateLimitDecisions.WithLabelValues(decision, limitType, policy).Inc()
}

// UpdateTokenBucketTokens updates token bucket metrics
func (mc *CassandraMetricsCollector) UpdateTokenBucketTokens(bucketType, bucketID string, tokens int) {
	mc.tokenBucketTokens.WithLabelValues(bucketType, bucketID).Set(float64(tokens))
}

// UpdateNodeHealth updates node health metrics
func (mc *CassandraMetricsCollector) UpdateNodeHealth(nodeID, host, port, role, datacenter, rack string, healthy bool) {
	healthValue := 0.0
	if healthy {
		healthValue = 1.0
	}
	mc.nodeHealth.WithLabelValues(nodeID, host, port, role, datacenter, rack).Set(healthValue)
}

// UpdateClusterTopology updates cluster topology metrics
func (mc *CassandraMetricsCollector) UpdateClusterTopology(clusterName string, totalNodes, healthyNodes, coordinators, seeds, datacenters int) {
	mc.clusterTopologyInfo.WithLabelValues(
		clusterName,
		formatInt(totalNodes),
		formatInt(healthyNodes),
		formatInt(coordinators),
		formatInt(seeds),
		formatInt(datacenters),
	).Set(1.0)
}

// UpdateTokenDistribution updates token distribution metrics
func (mc *CassandraMetricsCollector) UpdateTokenDistribution(nodeID, datacenter string, tokenRange *TokenRange) {
	if tokenRange != nil {
		mc.tokenDistribution.WithLabelValues(
			nodeID,
			datacenter,
			formatInt64(tokenRange.Start),
			formatInt64(tokenRange.End),
		).Set(1.0)
	}
}

// RecordRoutingDecision records a routing decision
func (mc *CassandraMetricsCollector) RecordRoutingDecision(strategy, targetNode, reason string, confidence float64) {
	confidenceLevel := mc.categorizeConfidence(confidence)
	mc.routingDecisions.WithLabelValues(strategy, targetNode, reason, confidenceLevel).Inc()
}

// RecordTokenAwareRoute records a token-aware routing decision
func (mc *CassandraMetricsCollector) RecordTokenAwareRoute(keyspace, table, targetNode, tokenRange string) {
	mc.tokenAwareRoutes.WithLabelValues(keyspace, table, targetNode, tokenRange).Inc()
}

// RecordAffinityHit records a client affinity hit
func (mc *CassandraMetricsCollector) RecordAffinityHit(clientIP, nodeID, affinityType string) {
	mc.affinityHits.WithLabelValues(clientIP, nodeID, affinityType).Inc()
}

// RecordRoutingLatency records routing decision latency
func (mc *CassandraMetricsCollector) RecordRoutingLatency(strategy string, nodeCount int, latency time.Duration) {
	mc.routingLatency.WithLabelValues(strategy, formatInt(nodeCount)).Observe(latency.Seconds())
}

// RecordQueryResponseTime records query response time
func (mc *CassandraMetricsCollector) RecordQueryResponseTime(queryType, nodeID, keyspace string, responseTime time.Duration) {
	mc.queryResponseTime.WithLabelValues(queryType, nodeID, keyspace).Observe(responseTime.Seconds())
}

// RecordSlowQuery records a slow query
func (mc *CassandraMetricsCollector) RecordSlowQuery(nodeID, keyspace, table, queryType string) {
	mc.slowQueries.WithLabelValues(nodeID, keyspace, table, queryType).Inc()
}

// RecordConnectionRefused records a refused connection
func (mc *CassandraMetricsCollector) RecordConnectionRefused(nodeID, reason, clientIP string) {
	mc.connectionsRefused.WithLabelValues(nodeID, reason, clientIP).Inc()
}

// RecordCassandraOperation records a Cassandra operation
func (mc *CassandraMetricsCollector) RecordCassandraOperation(operationType, nodeID, status string) {
	mc.cassandraOperations.WithLabelValues(operationType, nodeID, status).Inc()
}

// RecordKeyspaceQuery records a keyspace query
func (mc *CassandraMetricsCollector) RecordKeyspaceQuery(keyspace, queryType, nodeID string) {
	mc.keyspaceQueries.WithLabelValues(keyspace, queryType, nodeID).Inc()
}

// RecordTableQuery records a table query
func (mc *CassandraMetricsCollector) RecordTableQuery(keyspace, table, queryType, nodeID string) {
	mc.tableQueries.WithLabelValues(keyspace, table, queryType, nodeID).Inc()
}

// RecordConsistencyLevelQuery records a query by consistency level
func (mc *CassandraMetricsCollector) RecordConsistencyLevelQuery(consistencyLevel, queryType, nodeID string) {
	mc.consistencyLevelQueries.WithLabelValues(consistencyLevel, queryType, nodeID).Inc()
}

// UpdateTokenRingHealth updates token ring health metrics
func (mc *CassandraMetricsCollector) UpdateTokenRingHealth(datacenter, rack string, healthy bool) {
	healthValue := 0.0
	if healthy {
		healthValue = 1.0
	}
	mc.tokenRingHealth.WithLabelValues(datacenter, rack).Set(healthValue)
}

// UpdateReplicaHealth updates replica health metrics
func (mc *CassandraMetricsCollector) UpdateReplicaHealth(keyspace, replicaNode, datacenter string, healthy bool) {
	healthValue := 0.0
	if healthy {
		healthValue = 1.0
	}
	mc.replicaHealth.WithLabelValues(keyspace, replicaNode, datacenter).Set(healthValue)
}

// UpdateDatacentersActive updates active datacenters metrics
func (mc *CassandraMetricsCollector) UpdateDatacentersActive(clusterName string, activeCount int) {
	mc.datacentersActive.WithLabelValues(clusterName).Set(float64(activeCount))
}

// RecordQueryCost records query cost distribution
func (mc *CassandraMetricsCollector) RecordQueryCost(queryType, keyspace string, hasAllowFiltering bool, cost float64) {
	allowFilteringStr := "false"
	if hasAllowFiltering {
		allowFilteringStr = "true"
	}
	mc.queryCostDistribution.WithLabelValues(queryType, keyspace, allowFilteringStr).Observe(cost)
}

// RecordBatchSize records batch size distribution
func (mc *CassandraMetricsCollector) RecordBatchSize(batchType, nodeID string, size float64) {
	mc.batchSizeDistribution.WithLabelValues(batchType, nodeID).Observe(size)
}

// RecordQueryComplexity records query complexity
func (mc *CassandraMetricsCollector) RecordQueryComplexity(complexityLevel, queryType, keyspace string) {
	mc.queryComplexity.WithLabelValues(complexityLevel, queryType, keyspace).Inc()
}

// UpdateClusterState updates cluster state metrics
func (mc *CassandraMetricsCollector) UpdateClusterState(clusterName, datacenter string, healthy bool) {
	stateValue := 0.0
	if healthy {
		stateValue = 1.0
	}
	mc.clusterState.WithLabelValues(clusterName, datacenter).Set(stateValue)
}

// UpdateNodeRoles updates node roles metrics
func (mc *CassandraMetricsCollector) UpdateNodeRoles(nodeID, role, datacenter string, isSeed bool) {
	seedStr := "false"
	if isSeed {
		seedStr = "true"
	}
	mc.nodeRoles.WithLabelValues(nodeID, role, datacenter, seedStr).Set(1.0)
}

// UpdateDatacenterLoad updates datacenter load metrics
func (mc *CassandraMetricsCollector) UpdateDatacenterLoad(datacenter, loadType string, load float64) {
	mc.datacenterLoad.WithLabelValues(datacenter, loadType).Set(load)
}

// CollectClusterMetrics collects comprehensive cluster metrics
func (mc *CassandraMetricsCollector) CollectClusterMetrics(clusterManager *ClusterManager) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	
	stats := clusterManager.GetClusterStats()
	
	// Update cluster-level metrics
	mc.UpdateClusterConnections("default", "all", stats.TotalConnections)
	mc.UpdateClusterTopology("default", stats.TotalNodes, stats.HealthyNodes, stats.Coordinators, stats.Seeds, len(stats.Datacenters))
	mc.UpdateClusterState("default", "all", stats.HealthyNodes > 0)
	
	// Update datacenter metrics
	for datacenter, nodeCount := range stats.Datacenters {
		mc.UpdateDatacenterLoad(datacenter, "node_count", float64(nodeCount))
		mc.UpdateDatacentersActive("default", len(stats.Datacenters))
	}
	
	// Update node-specific metrics
	for nodeID, nodeStats := range stats.NodeStats {
		// Extract host and port from nodeID
		host, port := extractHostPort(nodeID)
		roleStr := string(nodeStats.Role)
		
		mc.UpdateNodeConnections(nodeID, host, port, roleStr, nodeStats.Datacenter, nodeStats.Rack, nodeStats.ActiveConnections)
		mc.UpdateNodeHealth(nodeID, host, port, roleStr, nodeStats.Datacenter, nodeStats.Rack, nodeStats.IsHealthy)
		
		// Update node roles
		mc.UpdateNodeRoles(nodeID, roleStr, nodeStats.Datacenter, nodeStats.Role == NodeRoleSeed)
		
		// Record Cassandra operations
		mc.RecordCassandraOperation("connection", nodeID, "active")
		
		// Update datacenter load
		if nodeStats.Load > 0 {
			mc.UpdateDatacenterLoad(nodeStats.Datacenter, "load", nodeStats.Load)
		}
		
		// Update token ring health
		mc.UpdateTokenRingHealth(nodeStats.Datacenter, nodeStats.Rack, nodeStats.IsHealthy)
	}
	
	// Update token distribution
	for nodeID, tokenRanges := range stats.TokenDistribution {
		nodeStats := stats.NodeStats[nodeID]
		for _, tokenRange := range tokenRanges {
			mc.UpdateTokenDistribution(nodeID, nodeStats.Datacenter, &tokenRange)
		}
	}
}

// CollectRateLimitMetrics collects rate limiting metrics
func (mc *CassandraMetricsCollector) CollectRateLimitMetrics(rateLimiter *CassandraRateLimiter) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	
	stats := rateLimiter.GetStats()
	
	// Update token bucket metrics
	for bucketID, bucketStats := range stats.BucketStats {
		bucketType := mc.categorizeBucketType(bucketID)
		mc.UpdateTokenBucketTokens(bucketType, bucketID, bucketStats.Tokens)
	}
	
	// Record rate limit decisions
	mc.RecordRateLimitDecision("total", "all", "cassandra")
}

// CollectRoutingMetrics collects routing metrics
func (mc *CassandraMetricsCollector) CollectRoutingMetrics(router *ConnectionRouter) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	
	affinityStats := router.GetAffinityStats()
	routingStats := router.GetRoutingStats()
	
	// Update affinity metrics
	for clientIP, affinity := range affinityStats {
		mc.RecordAffinityHit(clientIP, affinity.PreferredNode, "client_sticky")
	}
	
	// Update routing statistics
	for strategy, count := range routingStats.RoutesByStrategy {
		// Record routing decisions by strategy
		for i := int64(0); i < count; i++ {
			mc.RecordRoutingDecision(strategy, "unknown", "strategy_based", 0.8)
		}
	}
	
	// Record token-aware routes
	mc.RecordTokenAwareRoute("default", "default", "unknown", "default")
}

// Helper methods

func (mc *CassandraMetricsCollector) categorizeConfidence(confidence float64) string {
	switch {
	case confidence >= 0.9:
		return "high"
	case confidence >= 0.7:
		return "medium"
	case confidence >= 0.5:
		return "low"
	default:
		return "very_low"
	}
}

func (mc *CassandraMetricsCollector) categorizeBucketType(bucketID string) string {
	switch {
	case strings.Contains(bucketID, "global"):
		return "global"
	case strings.Contains(bucketID, "client"):
		return "client"
	case strings.Contains(bucketID, "node"):
		return "node"
	case strings.Contains(bucketID, "keyspace"):
		return "keyspace"
	case strings.Contains(bucketID, "table"):
		return "table"
	case strings.Contains(bucketID, "query"):
		return "query"
	case strings.Contains(bucketID, "cost"):
		return "cost"
	default:
		return "unknown"
	}
}

// extractHostPort extracts host and port from a nodeID string
func extractHostPort(nodeID string) (string, string) {
	parts := strings.Split(nodeID, ":")
	if len(parts) == 2 {
		return parts[0], parts[1]
	}
	return nodeID, "9042"
}

// formatInt formats an integer as a string
func formatInt(i int) string {
	return fmt.Sprintf("%d", i)
}

// formatInt64 formats an int64 as a string
func formatInt64(i int64) string {
	return fmt.Sprintf("%d", i)
}

// GetMetricsSnapshot returns a snapshot of current metrics
func (mc *CassandraMetricsCollector) GetMetricsSnapshot() *CassandraMetricsSnapshot {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	
	return &CassandraMetricsSnapshot{
		Timestamp: time.Now(),
		// Additional snapshot data would be populated here
	}
}

// CassandraMetricsSnapshot represents a point-in-time snapshot of metrics
type CassandraMetricsSnapshot struct {
	Timestamp               time.Time                  `json:"timestamp"`
	TotalConnections        int                        `json:"total_connections"`
	TotalQueries            int64                      `json:"total_queries"`
	TotalRateLimitHits      int64                      `json:"total_rate_limit_hits"`
	HealthyNodes            int                        `json:"healthy_nodes"`
	TotalNodes              int                        `json:"total_nodes"`
	TokenAwareRoutes        int64                      `json:"token_aware_routes"`
	AffinityHits            int64                      `json:"affinity_hits"`
	AvgResponseTime         float64                    `json:"avg_response_time"`
	AvgConnectionDuration   float64                    `json:"avg_connection_duration"`
	ClusterState            string                     `json:"cluster_state"`
	TokenRingHealth         float64                    `json:"token_ring_health"`
	DatacentersActive       int                        `json:"datacenters_active"`
	SlowQueriesRate         float64                    `json:"slow_queries_rate"`
	ErrorRate               float64                    `json:"error_rate"`
	QueryComplexityDistribution map[string]int64       `json:"query_complexity_distribution"`
	ConsistencyLevelDistribution map[string]int64      `json:"consistency_level_distribution"`
	KeyspaceDistribution    map[string]int64           `json:"keyspace_distribution"`
	NodeLoadDistribution    map[string]float64         `json:"node_load_distribution"`
}