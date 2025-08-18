package mysql

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// MySQLMetricsCollector collects MySQL-specific metrics
type MySQLMetricsCollector struct {
	// Connection metrics
	nodeConnections       *prometheus.GaugeVec
	clusterConnections    *prometheus.GaugeVec
	connectionsByDatabase *prometheus.GaugeVec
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
	replicationLag        *prometheus.GaugeVec
	
	// Routing metrics
	routingDecisions      *prometheus.CounterVec
	affinityHits          *prometheus.CounterVec
	failovers             *prometheus.CounterVec
	routingLatency        *prometheus.HistogramVec
	
	// Performance metrics
	queryResponseTime     *prometheus.HistogramVec
	slowQueries           *prometheus.CounterVec
	connectionsRefused    *prometheus.CounterVec
	queueWaitTime         *prometheus.HistogramVec
	
	// MySQL-specific metrics
	mysqlConnections      *prometheus.GaugeVec
	mysqlQueries          *prometheus.CounterVec
	mysqlSlowQueries      *prometheus.CounterVec
	mysqlErrors           *prometheus.CounterVec
	mysqlReplication      *prometheus.GaugeVec
	
	// Database and table metrics
	databaseConnections   *prometheus.GaugeVec
	databaseQueries       *prometheus.CounterVec
	tableQueries          *prometheus.CounterVec
	tableLockWaits        *prometheus.CounterVec
	
	// Query type metrics
	queryTypeDistribution *prometheus.CounterVec
	queryCostDistribution *prometheus.HistogramVec
	transactionMetrics    *prometheus.CounterVec
	
	// Cluster-specific metrics
	clusterState          *prometheus.GaugeVec
	masterSlaveStatus     *prometheus.GaugeVec
	readWriteRatio        *prometheus.GaugeVec
	loadBalancerStats     *prometheus.GaugeVec
	
	// Registry
	registry              *prometheus.Registry
	
	// Synchronization
	mu                    sync.RWMutex
}

// NewMySQLMetricsCollector creates a new MySQL metrics collector
func NewMySQLMetricsCollector(registry *prometheus.Registry) *MySQLMetricsCollector {
	collector := &MySQLMetricsCollector{
		registry: registry,
	}
	
	collector.initializeMetrics()
	collector.registerMetrics()
	
	return collector
}

// initializeMetrics initializes all Prometheus metrics
func (mc *MySQLMetricsCollector) initializeMetrics() {
	// Connection metrics
	mc.nodeConnections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mysql_limiter_node_connections",
			Help: "Number of connections to MySQL nodes",
		},
		[]string{"node_id", "host", "port", "role"},
	)
	
	mc.clusterConnections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mysql_limiter_cluster_connections",
			Help: "Total number of cluster connections",
		},
		[]string{"cluster_name"},
	)
	
	mc.connectionsByDatabase = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mysql_limiter_connections_by_database",
			Help: "Number of connections per database",
		},
		[]string{"database", "node_id"},
	)
	
	mc.connectionDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "mysql_limiter_connection_duration_seconds",
			Help:    "Duration of MySQL connections",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"node_id", "database"},
	)
	
	// Query metrics
	mc.queriesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_queries_total",
			Help: "Total number of MySQL queries",
		},
		[]string{"query_type", "database", "node_id", "status"},
	)
	
	mc.queryDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "mysql_limiter_query_duration_seconds",
			Help:    "Duration of MySQL queries",
			Buckets: []float64{0.0001, 0.001, 0.01, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0},
		},
		[]string{"query_type", "database", "node_id"},
	)
	
	mc.queryErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_query_errors_total",
			Help: "Total number of MySQL query errors",
		},
		[]string{"query_type", "error_type", "node_id"},
	)
	
	// Rate limiting metrics
	mc.rateLimitHits = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_rate_limit_hits_total",
			Help: "Total number of rate limit hits",
		},
		[]string{"limit_type", "policy", "client_ip"},
	)
	
	mc.rateLimitDecisions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_rate_limit_decisions_total",
			Help: "Total number of rate limit decisions",
		},
		[]string{"decision", "limit_type", "policy"},
	)
	
	mc.tokenBucketTokens = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mysql_limiter_token_bucket_tokens",
			Help: "Current number of tokens in token buckets",
		},
		[]string{"bucket_type", "bucket_id"},
	)
	
	// Cluster health metrics
	mc.nodeHealth = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mysql_limiter_node_health",
			Help: "Health status of MySQL nodes (1 = healthy, 0 = unhealthy)",
		},
		[]string{"node_id", "host", "port", "role"},
	)
	
	mc.clusterTopologyInfo = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mysql_limiter_cluster_topology_info",
			Help: "MySQL cluster topology information",
		},
		[]string{"cluster_name", "total_nodes", "healthy_nodes", "master_nodes", "slave_nodes"},
	)
	
	mc.replicationLag = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mysql_limiter_replication_lag_seconds",
			Help: "MySQL replication lag in seconds",
		},
		[]string{"node_id", "master_host"},
	)
	
	// Routing metrics
	mc.routingDecisions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_routing_decisions_total",
			Help: "Total number of routing decisions",
		},
		[]string{"strategy", "target_node", "reason"},
	)
	
	mc.affinityHits = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_affinity_hits_total",
			Help: "Total number of client affinity hits",
		},
		[]string{"client_ip", "node_id"},
	)
	
	mc.failovers = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_failovers_total",
			Help: "Total number of failovers",
		},
		[]string{"from_node", "to_node", "reason"},
	)
	
	mc.routingLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "mysql_limiter_routing_latency_seconds",
			Help:    "Latency of routing decisions",
			Buckets: []float64{0.0001, 0.001, 0.01, 0.1, 0.5, 1.0},
		},
		[]string{"strategy"},
	)
	
	// Performance metrics
	mc.queryResponseTime = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "mysql_limiter_query_response_time_seconds",
			Help:    "Response time for MySQL queries",
			Buckets: []float64{0.0001, 0.001, 0.01, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0},
		},
		[]string{"query_type", "node_id"},
	)
	
	mc.slowQueries = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_slow_queries_total",
			Help: "Total number of slow queries",
		},
		[]string{"node_id", "database"},
	)
	
	mc.connectionsRefused = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_connections_refused_total",
			Help: "Total number of refused connections",
		},
		[]string{"node_id", "reason"},
	)
	
	mc.queueWaitTime = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "mysql_limiter_queue_wait_time_seconds",
			Help:    "Time spent waiting in connection queue",
			Buckets: []float64{0.001, 0.01, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0},
		},
		[]string{"queue_type", "priority"},
	)
	
	// MySQL-specific metrics
	mc.mysqlConnections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mysql_limiter_mysql_connections",
			Help: "Number of active MySQL connections",
		},
		[]string{"node_id", "connection_type"},
	)
	
	mc.mysqlQueries = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_mysql_queries_total",
			Help: "Total number of MySQL queries processed",
		},
		[]string{"node_id"},
	)
	
	mc.mysqlSlowQueries = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_mysql_slow_queries_total",
			Help: "Total number of MySQL slow queries",
		},
		[]string{"node_id"},
	)
	
	mc.mysqlErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_mysql_errors_total",
			Help: "Total number of MySQL errors",
		},
		[]string{"node_id", "error_code"},
	)
	
	mc.mysqlReplication = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mysql_limiter_mysql_replication_status",
			Help: "MySQL replication status (1 = running, 0 = stopped)",
		},
		[]string{"node_id", "replication_type"},
	)
	
	// Database and table metrics
	mc.databaseConnections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mysql_limiter_database_connections",
			Help: "Number of connections per database",
		},
		[]string{"database", "node_id"},
	)
	
	mc.databaseQueries = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_database_queries_total",
			Help: "Total number of queries per database",
		},
		[]string{"database", "query_type", "node_id"},
	)
	
	mc.tableQueries = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_table_queries_total",
			Help: "Total number of queries per table",
		},
		[]string{"database", "table", "query_type", "node_id"},
	)
	
	mc.tableLockWaits = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_table_lock_waits_total",
			Help: "Total number of table lock waits",
		},
		[]string{"database", "table", "node_id"},
	)
	
	// Query type metrics
	mc.queryTypeDistribution = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_query_type_distribution_total",
			Help: "Distribution of query types",
		},
		[]string{"query_type", "database"},
	)
	
	mc.queryCostDistribution = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "mysql_limiter_query_cost_distribution",
			Help:    "Distribution of query costs",
			Buckets: []float64{1, 2, 5, 10, 20, 50, 100, 200, 500},
		},
		[]string{"query_type", "database"},
	)
	
	mc.transactionMetrics = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "mysql_limiter_transactions_total",
			Help: "Total number of transactions",
		},
		[]string{"transaction_type", "node_id", "status"},
	)
	
	// Cluster-specific metrics
	mc.clusterState = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mysql_limiter_cluster_state",
			Help: "State of MySQL cluster (1 = healthy, 0 = unhealthy)",
		},
		[]string{"cluster_name"},
	)
	
	mc.masterSlaveStatus = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mysql_limiter_master_slave_status",
			Help: "Master-slave status (1 = active, 0 = inactive)",
		},
		[]string{"node_id", "role", "status_type"},
	)
	
	mc.readWriteRatio = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mysql_limiter_read_write_ratio",
			Help: "Read to write query ratio",
		},
		[]string{"node_id", "time_window"},
	)
	
	mc.loadBalancerStats = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "mysql_limiter_load_balancer_stats",
			Help: "Load balancer statistics",
		},
		[]string{"node_id", "metric_type"},
	)
}

// registerMetrics registers all metrics with the Prometheus registry
func (mc *MySQLMetricsCollector) registerMetrics() {
	mc.registry.MustRegister(
		mc.nodeConnections,
		mc.clusterConnections,
		mc.connectionsByDatabase,
		mc.connectionDuration,
		mc.queriesTotal,
		mc.queryDuration,
		mc.queryErrors,
		mc.rateLimitHits,
		mc.rateLimitDecisions,
		mc.tokenBucketTokens,
		mc.nodeHealth,
		mc.clusterTopologyInfo,
		mc.replicationLag,
		mc.routingDecisions,
		mc.affinityHits,
		mc.failovers,
		mc.routingLatency,
		mc.queryResponseTime,
		mc.slowQueries,
		mc.connectionsRefused,
		mc.queueWaitTime,
		mc.mysqlConnections,
		mc.mysqlQueries,
		mc.mysqlSlowQueries,
		mc.mysqlErrors,
		mc.mysqlReplication,
		mc.databaseConnections,
		mc.databaseQueries,
		mc.tableQueries,
		mc.tableLockWaits,
		mc.queryTypeDistribution,
		mc.queryCostDistribution,
		mc.transactionMetrics,
		mc.clusterState,
		mc.masterSlaveStatus,
		mc.readWriteRatio,
		mc.loadBalancerStats,
	)
}

// UpdateNodeConnections updates node connection metrics
func (mc *MySQLMetricsCollector) UpdateNodeConnections(nodeID, host, port, role string, connections int) {
	mc.nodeConnections.WithLabelValues(nodeID, host, port, role).Set(float64(connections))
}

// UpdateClusterConnections updates cluster connection metrics
func (mc *MySQLMetricsCollector) UpdateClusterConnections(clusterName string, connections int) {
	mc.clusterConnections.WithLabelValues(clusterName).Set(float64(connections))
}

// UpdateConnectionsByDatabase updates database connection metrics
func (mc *MySQLMetricsCollector) UpdateConnectionsByDatabase(database, nodeID string, connections int) {
	mc.connectionsByDatabase.WithLabelValues(database, nodeID).Set(float64(connections))
}

// RecordConnectionDuration records connection duration
func (mc *MySQLMetricsCollector) RecordConnectionDuration(nodeID, database string, duration time.Duration) {
	mc.connectionDuration.WithLabelValues(nodeID, database).Observe(duration.Seconds())
}

// RecordQuery records a MySQL query
func (mc *MySQLMetricsCollector) RecordQuery(queryType, database, nodeID, status string) {
	mc.queriesTotal.WithLabelValues(queryType, database, nodeID, status).Inc()
}

// RecordQueryDuration records query duration
func (mc *MySQLMetricsCollector) RecordQueryDuration(queryType, database, nodeID string, duration time.Duration) {
	mc.queryDuration.WithLabelValues(queryType, database, nodeID).Observe(duration.Seconds())
}

// RecordQueryError records a query error
func (mc *MySQLMetricsCollector) RecordQueryError(queryType, errorType, nodeID string) {
	mc.queryErrors.WithLabelValues(queryType, errorType, nodeID).Inc()
}

// RecordRateLimitHit records a rate limit hit
func (mc *MySQLMetricsCollector) RecordRateLimitHit(limitType, policy, clientIP string) {
	mc.rateLimitHits.WithLabelValues(limitType, policy, clientIP).Inc()
}

// RecordRateLimitDecision records a rate limit decision
func (mc *MySQLMetricsCollector) RecordRateLimitDecision(decision, limitType, policy string) {
	mc.rateLimitDecisions.WithLabelValues(decision, limitType, policy).Inc()
}

// UpdateTokenBucketTokens updates token bucket metrics
func (mc *MySQLMetricsCollector) UpdateTokenBucketTokens(bucketType, bucketID string, tokens int) {
	mc.tokenBucketTokens.WithLabelValues(bucketType, bucketID).Set(float64(tokens))
}

// UpdateNodeHealth updates node health metrics
func (mc *MySQLMetricsCollector) UpdateNodeHealth(nodeID, host, port, role string, healthy bool) {
	healthValue := 0.0
	if healthy {
		healthValue = 1.0
	}
	mc.nodeHealth.WithLabelValues(nodeID, host, port, role).Set(healthValue)
}

// UpdateClusterTopology updates cluster topology metrics
func (mc *MySQLMetricsCollector) UpdateClusterTopology(clusterName string, totalNodes, healthyNodes, masterNodes, slaveNodes int) {
	mc.clusterTopologyInfo.WithLabelValues(
		clusterName,
		formatInt(totalNodes),
		formatInt(healthyNodes),
		formatInt(masterNodes),
		formatInt(slaveNodes),
	).Set(1.0)
}

// UpdateReplicationLag updates replication lag metrics
func (mc *MySQLMetricsCollector) UpdateReplicationLag(nodeID, masterHost string, lagSeconds float64) {
	mc.replicationLag.WithLabelValues(nodeID, masterHost).Set(lagSeconds)
}

// RecordRoutingDecision records a routing decision
func (mc *MySQLMetricsCollector) RecordRoutingDecision(strategy, targetNode, reason string) {
	mc.routingDecisions.WithLabelValues(strategy, targetNode, reason).Inc()
}

// RecordAffinityHit records a client affinity hit
func (mc *MySQLMetricsCollector) RecordAffinityHit(clientIP, nodeID string) {
	mc.affinityHits.WithLabelValues(clientIP, nodeID).Inc()
}

// RecordFailover records a failover event
func (mc *MySQLMetricsCollector) RecordFailover(fromNode, toNode, reason string) {
	mc.failovers.WithLabelValues(fromNode, toNode, reason).Inc()
}

// RecordRoutingLatency records routing decision latency
func (mc *MySQLMetricsCollector) RecordRoutingLatency(strategy string, latency time.Duration) {
	mc.routingLatency.WithLabelValues(strategy).Observe(latency.Seconds())
}

// RecordQueryResponseTime records query response time
func (mc *MySQLMetricsCollector) RecordQueryResponseTime(queryType, nodeID string, responseTime time.Duration) {
	mc.queryResponseTime.WithLabelValues(queryType, nodeID).Observe(responseTime.Seconds())
}

// RecordSlowQuery records a slow query
func (mc *MySQLMetricsCollector) RecordSlowQuery(nodeID, database string) {
	mc.slowQueries.WithLabelValues(nodeID, database).Inc()
}

// RecordConnectionRefused records a refused connection
func (mc *MySQLMetricsCollector) RecordConnectionRefused(nodeID, reason string) {
	mc.connectionsRefused.WithLabelValues(nodeID, reason).Inc()
}

// RecordQueueWaitTime records queue wait time
func (mc *MySQLMetricsCollector) RecordQueueWaitTime(queueType, priority string, waitTime time.Duration) {
	mc.queueWaitTime.WithLabelValues(queueType, priority).Observe(waitTime.Seconds())
}

// UpdateMySQLConnections updates MySQL connection metrics
func (mc *MySQLMetricsCollector) UpdateMySQLConnections(nodeID, connectionType string, connections int) {
	mc.mysqlConnections.WithLabelValues(nodeID, connectionType).Set(float64(connections))
}

// RecordMySQLQueries records MySQL queries processed
func (mc *MySQLMetricsCollector) RecordMySQLQueries(nodeID string, count int64) {
	mc.mysqlQueries.WithLabelValues(nodeID).Add(float64(count))
}

// RecordMySQLSlowQueries records MySQL slow queries
func (mc *MySQLMetricsCollector) RecordMySQLSlowQueries(nodeID string, count int64) {
	mc.mysqlSlowQueries.WithLabelValues(nodeID).Add(float64(count))
}

// RecordMySQLError records a MySQL error
func (mc *MySQLMetricsCollector) RecordMySQLError(nodeID, errorCode string) {
	mc.mysqlErrors.WithLabelValues(nodeID, errorCode).Inc()
}

// UpdateMySQLReplication updates MySQL replication status
func (mc *MySQLMetricsCollector) UpdateMySQLReplication(nodeID, replicationType string, running bool) {
	statusValue := 0.0
	if running {
		statusValue = 1.0
	}
	mc.mysqlReplication.WithLabelValues(nodeID, replicationType).Set(statusValue)
}

// UpdateDatabaseConnections updates database connection metrics
func (mc *MySQLMetricsCollector) UpdateDatabaseConnections(database, nodeID string, connections int) {
	mc.databaseConnections.WithLabelValues(database, nodeID).Set(float64(connections))
}

// RecordDatabaseQuery records a database query
func (mc *MySQLMetricsCollector) RecordDatabaseQuery(database, queryType, nodeID string) {
	mc.databaseQueries.WithLabelValues(database, queryType, nodeID).Inc()
}

// RecordTableQuery records a table query
func (mc *MySQLMetricsCollector) RecordTableQuery(database, table, queryType, nodeID string) {
	mc.tableQueries.WithLabelValues(database, table, queryType, nodeID).Inc()
}

// RecordTableLockWait records a table lock wait
func (mc *MySQLMetricsCollector) RecordTableLockWait(database, table, nodeID string) {
	mc.tableLockWaits.WithLabelValues(database, table, nodeID).Inc()
}

// RecordQueryTypeDistribution records query type distribution
func (mc *MySQLMetricsCollector) RecordQueryTypeDistribution(queryType, database string) {
	mc.queryTypeDistribution.WithLabelValues(queryType, database).Inc()
}

// RecordQueryCost records query cost distribution
func (mc *MySQLMetricsCollector) RecordQueryCost(queryType, database string, cost float64) {
	mc.queryCostDistribution.WithLabelValues(queryType, database).Observe(cost)
}

// RecordTransaction records a transaction
func (mc *MySQLMetricsCollector) RecordTransaction(transactionType, nodeID, status string) {
	mc.transactionMetrics.WithLabelValues(transactionType, nodeID, status).Inc()
}

// UpdateClusterState updates cluster state metrics
func (mc *MySQLMetricsCollector) UpdateClusterState(clusterName string, healthy bool) {
	stateValue := 0.0
	if healthy {
		stateValue = 1.0
	}
	mc.clusterState.WithLabelValues(clusterName).Set(stateValue)
}

// UpdateMasterSlaveStatus updates master-slave status
func (mc *MySQLMetricsCollector) UpdateMasterSlaveStatus(nodeID, role, statusType string, active bool) {
	statusValue := 0.0
	if active {
		statusValue = 1.0
	}
	mc.masterSlaveStatus.WithLabelValues(nodeID, role, statusType).Set(statusValue)
}

// UpdateReadWriteRatio updates read-write ratio
func (mc *MySQLMetricsCollector) UpdateReadWriteRatio(nodeID, timeWindow string, ratio float64) {
	mc.readWriteRatio.WithLabelValues(nodeID, timeWindow).Set(ratio)
}

// UpdateLoadBalancerStats updates load balancer statistics
func (mc *MySQLMetricsCollector) UpdateLoadBalancerStats(nodeID, metricType string, value float64) {
	mc.loadBalancerStats.WithLabelValues(nodeID, metricType).Set(value)
}

// CollectClusterMetrics collects comprehensive cluster metrics
func (mc *MySQLMetricsCollector) CollectClusterMetrics(clusterManager *ClusterManager) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	
	stats := clusterManager.GetClusterStats()
	
	// Update cluster-level metrics
	mc.UpdateClusterConnections("default", stats.TotalConnections)
	mc.UpdateClusterTopology("default", stats.TotalNodes, stats.HealthyNodes, stats.MasterNodes, stats.SlaveNodes)
	mc.UpdateClusterState("default", stats.HealthyNodes > 0)
	
	// Update node-specific metrics
	for nodeID, nodeStats := range stats.NodeStats {
		// Extract host and port from nodeID (format: "host:port")
		host, port := extractHostPort(nodeID)
		roleStr := string(nodeStats.Role)
		
		mc.UpdateNodeConnections(nodeID, host, port, roleStr, nodeStats.ActiveConnections)
		mc.UpdateNodeHealth(nodeID, host, port, roleStr, nodeStats.IsHealthy)
		
		// Update replication lag if available
		if nodeStats.ReplicationLag > 0 {
			mc.UpdateReplicationLag(nodeID, "", nodeStats.ReplicationLag.Seconds())
		}
		
		// Update MySQL-specific metrics
		mc.UpdateMySQLConnections(nodeID, "active", nodeStats.ActiveConnections)
		mc.RecordMySQLQueries(nodeID, nodeStats.TotalQueries)
		
		// Update master-slave status
		if nodeStats.Role == NodeRoleMaster {
			mc.UpdateMasterSlaveStatus(nodeID, "master", "active", nodeStats.IsHealthy)
		} else if nodeStats.Role == NodeRoleSlave {
			mc.UpdateMasterSlaveStatus(nodeID, "slave", "io_running", nodeStats.IsHealthy)
			mc.UpdateMasterSlaveStatus(nodeID, "slave", "sql_running", nodeStats.IsHealthy)
		}
		
		// Update load balancer stats
		mc.UpdateLoadBalancerStats(nodeID, "load", nodeStats.Load)
		if nodeStats.CPUUsage > 0 {
			mc.UpdateLoadBalancerStats(nodeID, "cpu_usage", nodeStats.CPUUsage)
		}
		if nodeStats.MemoryUsage > 0 {
			mc.UpdateLoadBalancerStats(nodeID, "memory_usage", nodeStats.MemoryUsage)
		}
	}
}

// CollectRateLimitMetrics collects rate limiting metrics
func (mc *MySQLMetricsCollector) CollectRateLimitMetrics(rateLimiter *MySQLRateLimiter) {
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
		} else if strings.Contains(bucketID, "database") {
			bucketType = "database"
		} else if strings.Contains(bucketID, "policy") {
			bucketType = "policy"
		}
		
		mc.UpdateTokenBucketTokens(bucketType, bucketID, bucketStats.Tokens)
	}
}

// CollectRoutingMetrics collects routing metrics
func (mc *MySQLMetricsCollector) CollectRoutingMetrics(router *ConnectionRouter) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	
	affinityStats := router.GetAffinityStats()
	
	// Update affinity metrics
	for clientIP, affinity := range affinityStats {
		mc.RecordAffinityHit(clientIP, affinity.PreferredNode)
	}
	
	// Update routing statistics
	routingStats := router.GetRoutingStats()
	for strategy, count := range routingStats.RoutesByStrategy {
		// This would typically be tracked differently
		// For now, we'll record the current state
	}
}

// extractHostPort extracts host and port from a nodeID string
func extractHostPort(nodeID string) (string, string) {
	parts := strings.Split(nodeID, ":")
	if len(parts) == 2 {
		return parts[0], parts[1]
	}
	return nodeID, "3306"
}

// formatInt formats an integer as a string
func formatInt(i int) string {
	return fmt.Sprintf("%d", i)
}

// GetMetricsSnapshot returns a snapshot of current metrics
func (mc *MySQLMetricsCollector) GetMetricsSnapshot() *MySQLMetricsSnapshot {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	
	return &MySQLMetricsSnapshot{
		Timestamp: time.Now(),
		// Additional snapshot data would be populated here
	}
}

// MySQLMetricsSnapshot represents a point-in-time snapshot of metrics
type MySQLMetricsSnapshot struct {
	Timestamp               time.Time `json:"timestamp"`
	TotalConnections        int       `json:"total_connections"`
	TotalQueries            int64     `json:"total_queries"`
	TotalRateLimitHits      int64     `json:"total_rate_limit_hits"`
	HealthyNodes            int       `json:"healthy_nodes"`
	TotalNodes              int       `json:"total_nodes"`
	AvgResponseTime         float64   `json:"avg_response_time"`
	AvgConnectionDuration   float64   `json:"avg_connection_duration"`
	ReplicationLag          float64   `json:"replication_lag"`
	ClusterState            string    `json:"cluster_state"`
	ReadWriteRatio          float64   `json:"read_write_ratio"`
	SlowQueriesRate         float64   `json:"slow_queries_rate"`
	ErrorRate               float64   `json:"error_rate"`
}

// Additional helper functions for string formatting
func (mc *MySQLMetricsCollector) formatString(s string) string {
	return strings.ReplaceAll(s, " ", "_")
}

func (mc *MySQLMetricsCollector) formatFloat(f float64) string {
	return fmt.Sprintf("%.2f", f)
}