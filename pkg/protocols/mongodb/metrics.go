package mongodb

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// MongoDBMetricsCollector collects MongoDB-specific metrics
type MongoDBMetricsCollector struct {
	// Connection metrics
	mongosConnections     *prometheus.GaugeVec
	clusterConnections    *prometheus.GaugeVec
	connectionsByDatabase *prometheus.GaugeVec
	connectionDuration    *prometheus.HistogramVec
	
	// Operation metrics
	operationsTotal       *prometheus.CounterVec
	operationDuration     *prometheus.HistogramVec
	operationErrors       *prometheus.CounterVec
	
	// Rate limiting metrics
	rateLimitHits         *prometheus.CounterVec
	rateLimitDecisions    *prometheus.CounterVec
	tokenBucketTokens     *prometheus.GaugeVec
	
	// Cluster health metrics
	mongosHealth          *prometheus.GaugeVec
	clusterTopologyInfo   *prometheus.GaugeVec
	shardHealth           *prometheus.GaugeVec
	
	// Routing metrics
	routingDecisions      *prometheus.CounterVec
	affinityHits          *prometheus.CounterVec
	routingLatency        *prometheus.HistogramVec
	
	// Performance metrics
	queryResponseTime     *prometheus.HistogramVec
	connectionPoolUsage   *prometheus.GaugeVec
	queueWaitTime         *prometheus.HistogramVec
	
	// Registry
	registry              *prometheus.Registry
	
	// Synchronization
	mu                    sync.RWMutex
}

// NewMongoDBMetricsCollector creates a new MongoDB metrics collector
func NewMongoDBMetricsCollector(registry *prometheus.Registry) *MongoDBMetricsCollector {
	collector := &MongoDBMetricsCollector{
		registry: registry,
	}
	
	collector.initializeMetrics()
	collector.registerMetrics()
	
	return collector
}

// initializeMetrics initializes all Prometheus metrics
func (mc *MongoDBMetricsCollector) initializeMetrics() {
	// Connection metrics
	mc.mongosConnections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mongodb_limiter_mongos_connections",
			Help: "Number of connections to mongos instances",
		},
		[]string{"mongos_id", "host", "port"},
	)
	
	mc.clusterConnections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mongodb_limiter_cluster_connections",
			Help: "Total number of cluster connections",
		},
		[]string{"cluster_name"},
	)
	
	mc.connectionsByDatabase = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mongodb_limiter_connections_by_database",
			Help: "Number of connections per database",
		},
		[]string{"database", "mongos_id"},
	)
	
	mc.connectionDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "mongodb_limiter_connection_duration_seconds",
			Help:    "Duration of MongoDB connections",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"mongos_id", "database"},
	)
	
	// Operation metrics
	mc.operationsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mongodb_limiter_operations_total",
			Help: "Total number of MongoDB operations",
		},
		[]string{"operation_type", "database", "mongos_id", "status"},
	)
	
	mc.operationDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "mongodb_limiter_operation_duration_seconds",
			Help:    "Duration of MongoDB operations",
			Buckets: []float64{0.001, 0.01, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0},
		},
		[]string{"operation_type", "database", "mongos_id"},
	)
	
	mc.operationErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mongodb_limiter_operation_errors_total",
			Help: "Total number of MongoDB operation errors",
		},
		[]string{"operation_type", "error_type", "database", "mongos_id"},
	)
	
	// Rate limiting metrics
	mc.rateLimitHits = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mongodb_limiter_rate_limit_hits_total",
			Help: "Total number of rate limit hits",
		},
		[]string{"limit_type", "policy", "client_ip"},
	)
	
	mc.rateLimitDecisions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mongodb_limiter_rate_limit_decisions_total",
			Help: "Total number of rate limit decisions",
		},
		[]string{"decision", "limit_type", "policy"},
	)
	
	mc.tokenBucketTokens = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mongodb_limiter_token_bucket_tokens",
			Help: "Current number of tokens in token buckets",
		},
		[]string{"bucket_type", "bucket_id"},
	)
	
	// Cluster health metrics
	mc.mongosHealth = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mongodb_limiter_mongos_health",
			Help: "Health status of mongos instances (1 = healthy, 0 = unhealthy)",
		},
		[]string{"mongos_id", "host", "port"},
	)
	
	mc.clusterTopologyInfo = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mongodb_limiter_cluster_topology_info",
			Help: "MongoDB cluster topology information",
		},
		[]string{"cluster_name", "total_mongos", "healthy_mongos", "total_shards"},
	)
	
	mc.shardHealth = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mongodb_limiter_shard_health",
			Help: "Health status of shards (1 = healthy, 0 = unhealthy)",
		},
		[]string{"shard_id", "shard_state"},
	)
	
	// Routing metrics
	mc.routingDecisions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mongodb_limiter_routing_decisions_total",
			Help: "Total number of routing decisions",
		},
		[]string{"strategy", "target_mongos", "reason"},
	)
	
	mc.affinityHits = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mongodb_limiter_affinity_hits_total",
			Help: "Total number of client affinity hits",
		},
		[]string{"client_ip", "mongos_id"},
	)
	
	mc.routingLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "mongodb_limiter_routing_latency_seconds",
			Help:    "Latency of routing decisions",
			Buckets: []float64{0.0001, 0.001, 0.01, 0.1, 0.5, 1.0},
		},
		[]string{"strategy"},
	)
	
	// Performance metrics
	mc.queryResponseTime = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "mongodb_limiter_query_response_time_seconds",
			Help:    "Response time for MongoDB queries",
			Buckets: []float64{0.001, 0.01, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0},
		},
		[]string{"query_type", "database", "collection"},
	)
	
	mc.connectionPoolUsage = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mongodb_limiter_connection_pool_usage",
			Help: "Connection pool usage percentage",
		},
		[]string{"mongos_id", "pool_type"},
	)
	
	mc.queueWaitTime = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "mongodb_limiter_queue_wait_time_seconds",
			Help:    "Time spent waiting in connection queue",
			Buckets: []float64{0.001, 0.01, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0},
		},
		[]string{"queue_type", "priority"},
	)
}

// registerMetrics registers all metrics with the Prometheus registry
func (mc *MongoDBMetricsCollector) registerMetrics() {
	mc.registry.MustRegister(
		mc.mongosConnections,
		mc.clusterConnections,
		mc.connectionsByDatabase,
		mc.connectionDuration,
		mc.operationsTotal,
		mc.operationDuration,
		mc.operationErrors,
		mc.rateLimitHits,
		mc.rateLimitDecisions,
		mc.tokenBucketTokens,
		mc.mongosHealth,
		mc.clusterTopologyInfo,
		mc.shardHealth,
		mc.routingDecisions,
		mc.affinityHits,
		mc.routingLatency,
		mc.queryResponseTime,
		mc.connectionPoolUsage,
		mc.queueWaitTime,
	)
}

// UpdateMongosConnections updates mongos connection metrics
func (mc *MongoDBMetricsCollector) UpdateMongosConnections(mongosID, host, port string, connections int) {
	mc.mongosConnections.WithLabelValues(mongosID, host, port).Set(float64(connections))
}

// UpdateClusterConnections updates cluster connection metrics
func (mc *MongoDBMetricsCollector) UpdateClusterConnections(clusterName string, connections int) {
	mc.clusterConnections.WithLabelValues(clusterName).Set(float64(connections))
}

// UpdateConnectionsByDatabase updates database connection metrics
func (mc *MongoDBMetricsCollector) UpdateConnectionsByDatabase(database, mongosID string, connections int) {
	mc.connectionsByDatabase.WithLabelValues(database, mongosID).Set(float64(connections))
}

// RecordConnectionDuration records connection duration
func (mc *MongoDBMetricsCollector) RecordConnectionDuration(mongosID, database string, duration time.Duration) {
	mc.connectionDuration.WithLabelValues(mongosID, database).Observe(duration.Seconds())
}

// RecordOperation records a MongoDB operation
func (mc *MongoDBMetricsCollector) RecordOperation(operationType, database, mongosID, status string) {
	mc.operationsTotal.WithLabelValues(operationType, database, mongosID, status).Inc()
}

// RecordOperationDuration records operation duration
func (mc *MongoDBMetricsCollector) RecordOperationDuration(operationType, database, mongosID string, duration time.Duration) {
	mc.operationDuration.WithLabelValues(operationType, database, mongosID).Observe(duration.Seconds())
}

// RecordOperationError records an operation error
func (mc *MongoDBMetricsCollector) RecordOperationError(operationType, errorType, database, mongosID string) {
	mc.operationErrors.WithLabelValues(operationType, errorType, database, mongosID).Inc()
}

// RecordRateLimitHit records a rate limit hit
func (mc *MongoDBMetricsCollector) RecordRateLimitHit(limitType, policy, clientIP string) {
	mc.rateLimitHits.WithLabelValues(limitType, policy, clientIP).Inc()
}

// RecordRateLimitDecision records a rate limit decision
func (mc *MongoDBMetricsCollector) RecordRateLimitDecision(decision, limitType, policy string) {
	mc.rateLimitDecisions.WithLabelValues(decision, limitType, policy).Inc()
}

// UpdateTokenBucketTokens updates token bucket metrics
func (mc *MongoDBMetricsCollector) UpdateTokenBucketTokens(bucketType, bucketID string, tokens int) {
	mc.tokenBucketTokens.WithLabelValues(bucketType, bucketID).Set(float64(tokens))
}

// UpdateMongosHealth updates mongos health metrics
func (mc *MongoDBMetricsCollector) UpdateMongosHealth(mongosID, host, port string, healthy bool) {
	healthValue := 0.0
	if healthy {
		healthValue = 1.0
	}
	mc.mongosHealth.WithLabelValues(mongosID, host, port).Set(healthValue)
}

// UpdateClusterTopology updates cluster topology metrics
func (mc *MongoDBMetricsCollector) UpdateClusterTopology(clusterName string, totalMongos, healthyMongos, totalShards int) {
	mc.clusterTopologyInfo.WithLabelValues(
		clusterName,
		string(rune(totalMongos)),
		string(rune(healthyMongos)),
		string(rune(totalShards)),
	).Set(1.0)
}

// UpdateShardHealth updates shard health metrics
func (mc *MongoDBMetricsCollector) UpdateShardHealth(shardID, shardState string, healthy bool) {
	healthValue := 0.0
	if healthy {
		healthValue = 1.0
	}
	mc.shardHealth.WithLabelValues(shardID, shardState).Set(healthValue)
}

// RecordRoutingDecision records a routing decision
func (mc *MongoDBMetricsCollector) RecordRoutingDecision(strategy, targetMongos, reason string) {
	mc.routingDecisions.WithLabelValues(strategy, targetMongos, reason).Inc()
}

// RecordAffinityHit records a client affinity hit
func (mc *MongoDBMetricsCollector) RecordAffinityHit(clientIP, mongosID string) {
	mc.affinityHits.WithLabelValues(clientIP, mongosID).Inc()
}

// RecordRoutingLatency records routing decision latency
func (mc *MongoDBMetricsCollector) RecordRoutingLatency(strategy string, latency time.Duration) {
	mc.routingLatency.WithLabelValues(strategy).Observe(latency.Seconds())
}

// RecordQueryResponseTime records query response time
func (mc *MongoDBMetricsCollector) RecordQueryResponseTime(queryType, database, collection string, responseTime time.Duration) {
	mc.queryResponseTime.WithLabelValues(queryType, database, collection).Observe(responseTime.Seconds())
}

// UpdateConnectionPoolUsage updates connection pool usage
func (mc *MongoDBMetricsCollector) UpdateConnectionPoolUsage(mongosID, poolType string, usagePercent float64) {
	mc.connectionPoolUsage.WithLabelValues(mongosID, poolType).Set(usagePercent)
}

// RecordQueueWaitTime records queue wait time
func (mc *MongoDBMetricsCollector) RecordQueueWaitTime(queueType, priority string, waitTime time.Duration) {
	mc.queueWaitTime.WithLabelValues(queueType, priority).Observe(waitTime.Seconds())
}

// CollectClusterMetrics collects comprehensive cluster metrics
func (mc *MongoDBMetricsCollector) CollectClusterMetrics(clusterManager *ClusterManager) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	
	stats := clusterManager.GetClusterStats()
	
	// Update cluster-level metrics
	mc.UpdateClusterConnections("default", stats.TotalConnections)
	mc.UpdateClusterTopology("default", stats.TotalMongos, stats.HealthyMongos, 0)
	
	// Update mongos-specific metrics
	for mongosID, mongosStats := range stats.MongosStats {
		// Extract host and port from mongosID (format: "host:port")
		host, port := extractHostPort(mongosID)
		
		mc.UpdateMongosConnections(mongosID, host, port, mongosStats.ActiveConnections)
		mc.UpdateMongosHealth(mongosID, host, port, mongosStats.IsHealthy)
		mc.UpdateConnectionPoolUsage(mongosID, "active", 
			float64(mongosStats.ActiveConnections)/float64(mongosStats.MaxConnections)*100)
	}
}

// CollectRateLimitMetrics collects rate limiting metrics
func (mc *MongoDBMetricsCollector) CollectRateLimitMetrics(rateLimiter *MongoDBRateLimiter) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	
	// Update token bucket metrics
	for bucketID, bucket := range rateLimiter.tokenBuckets {
		bucketType := "global"
		if strings.Contains(bucketID, "client") {
			bucketType = "client"
		} else if strings.Contains(bucketID, "db") {
			bucketType = "database"
		}
		
		mc.UpdateTokenBucketTokens(bucketType, bucketID, bucket.Tokens)
	}
}

// CollectRoutingMetrics collects routing metrics
func (mc *MongoDBMetricsCollector) CollectRoutingMetrics(router *ConnectionRouter) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	
	affinityStats := router.GetAffinityStats()
	
	// Update affinity metrics
	for clientIP, affinity := range affinityStats {
		mc.RecordAffinityHit(clientIP, affinity.PreferredMongos)
	}
}

// extractHostPort extracts host and port from a mongosID string
func extractHostPort(mongosID string) (string, string) {
	parts := strings.Split(mongosID, ":")
	if len(parts) == 2 {
		return parts[0], parts[1]
	}
	return mongosID, "27017"
}

// GetMetricsSnapshot returns a snapshot of current metrics
func (mc *MongoDBMetricsCollector) GetMetricsSnapshot() *MongoDBMetricsSnapshot {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	
	return &MongoDBMetricsSnapshot{
		Timestamp: time.Now(),
		// Additional snapshot data would be populated here
	}
}

// MongoDBMetricsSnapshot represents a point-in-time snapshot of metrics
type MongoDBMetricsSnapshot struct {
	Timestamp               time.Time `json:"timestamp"`
	TotalConnections        int       `json:"total_connections"`
	TotalOperations         int64     `json:"total_operations"`
	TotalRateLimitHits      int64     `json:"total_rate_limit_hits"`
	HealthyMongosInstances  int       `json:"healthy_mongos_instances"`
	TotalMongosInstances    int       `json:"total_mongos_instances"`
	AvgResponseTime         float64   `json:"avg_response_time"`
	AvgConnectionDuration   float64   `json:"avg_connection_duration"`
}