package mysql

import (
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// MySQLManager integrates all MySQL components for cluster rate limiting
type MySQLManager struct {
	// Core components
	protocol         *MySQLProtocol
	clusterManager   *ClusterManager
	connectionRouter *ConnectionRouter
	rateLimiter      *MySQLRateLimiter
	metricsCollector *MySQLMetricsCollector
	healthChecker    *HealthChecker
	
	// Configuration
	config           *MySQLConfig
	
	// Context
	ctx              context.Context
	cancel           context.CancelFunc
}

// MySQLConfig represents complete MySQL cluster configuration
type MySQLConfig struct {
	Protocol      *Config              `json:"protocol"`
	Cluster       *ClusterConfig       `json:"cluster"`
	Routing       *RoutingPolicy       `json:"routing"`
	RateLimit     *RateLimitConfig     `json:"rate_limit"`
	Metrics       *MetricsConfig       `json:"metrics"`
}

// MetricsConfig represents metrics configuration
type MetricsConfig struct {
	Enabled           bool          `json:"enabled"`
	CollectionInterval time.Duration `json:"collection_interval"`
	RetentionPeriod   time.Duration `json:"retention_period"`
	ExportPrometheus  bool          `json:"export_prometheus"`
	ExportJSON        bool          `json:"export_json"`
}

// NewMySQLManager creates a new MySQL cluster manager
func NewMySQLManager(config *MySQLConfig) (*MySQLManager, error) {
	if config == nil {
		config = DefaultMySQLConfig()
	}

	ctx, cancel := context.WithCancel(context.Background())

	// Create protocol handler
	protocol := NewMySQLProtocol(config.Protocol)

	// Create cluster manager
	clusterManager := NewClusterManager(config.Cluster)

	// Create connection router
	router := NewConnectionRouter(clusterManager, config.Routing)

	// Create rate limiter
	rateLimiter := NewMySQLRateLimiter(clusterManager, router, config.RateLimit)

	// Create health checker
	healthChecker := NewHealthChecker(clusterManager, config.Cluster)

	// Create metrics collector
	var metricsCollector *MySQLMetricsCollector
	if config.Metrics.Enabled {
		metricsCollector = NewMySQLMetricsCollector(nil)
	}

	manager := &MySQLManager{
		protocol:         protocol,
		clusterManager:   clusterManager,
		connectionRouter: router,
		rateLimiter:      rateLimiter,
		metricsCollector: metricsCollector,
		healthChecker:    healthChecker,
		config:           config,
		ctx:              ctx,
		cancel:           cancel,
	}

	return manager, nil
}

// DefaultMySQLConfig returns default MySQL configuration
func DefaultMySQLConfig() *MySQLConfig {
	return &MySQLConfig{
		Protocol:  DefaultConfig(),
		Cluster:   DefaultClusterConfig(),
		Routing:   DefaultRoutingPolicy(),
		RateLimit: DefaultRateLimitConfig(),
		Metrics: &MetricsConfig{
			Enabled:            true,
			CollectionInterval: 30 * time.Second,
			RetentionPeriod:    24 * time.Hour,
			ExportPrometheus:   true,
			ExportJSON:         false,
		},
	}
}

// Start starts the MySQL manager
func (mm *MySQLManager) Start() error {
	// Start cluster manager
	if err := mm.clusterManager.Start(mm.ctx); err != nil {
		return fmt.Errorf("failed to start cluster manager: %w", err)
	}

	// Start health checker
	if err := mm.healthChecker.Start(mm.ctx); err != nil {
		return fmt.Errorf("failed to start health checker: %w", err)
	}

	// Start metrics collection if enabled
	if mm.metricsCollector != nil {
		go mm.startMetricsCollection()
	}

	// Start periodic cleanup
	go mm.startPeriodicCleanup()

	return nil
}

// Stop stops the MySQL manager
func (mm *MySQLManager) Stop() error {
	mm.cancel()
	
	// Stop health checker
	if err := mm.healthChecker.Stop(); err != nil {
		return fmt.Errorf("failed to stop health checker: %w", err)
	}

	// Stop cluster manager
	if err := mm.clusterManager.Stop(); err != nil {
		return fmt.Errorf("failed to stop cluster manager: %w", err)
	}

	return nil
}

// ProcessConnectionRequest processes a new connection request
func (mm *MySQLManager) ProcessConnectionRequest(clientAddr net.Addr, packet []byte) (*ConnectionDecision, error) {
	// First, identify if this is a MySQL packet
	if !mm.protocol.Identify(packet) {
		return &ConnectionDecision{
			Allowed: false,
			Reason:  "not a valid MySQL packet",
		}, nil
	}

	// Check if this is a connection request
	isConnectionRequest := mm.protocol.IsConnectionRequest(packet)
	if !isConnectionRequest {
		return &ConnectionDecision{
			Allowed: true,
			Reason:  "not a connection request",
		}, nil
	}

	// Create connection request
	connRequest := &interfaces.ConnectionRequest{
		ID:         generateConnectionID(),
		ClientAddr: clientAddr,
		Protocol:   "mysql",
		Timestamp:  time.Now(),
	}

	// Route the connection
	routingDecision, err := mm.connectionRouter.RouteConnection(mm.ctx, clientAddr, connRequest)
	if err != nil {
		return &ConnectionDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("routing failed: %v", err),
		}, err
	}

	// Check rate limits
	rateLimitDecision, err := mm.rateLimiter.CheckConnectionLimit(clientAddr, routingDecision.TargetNode)
	if err != nil {
		return &ConnectionDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("rate limit check failed: %v", err),
		}, err
	}

	if !rateLimitDecision.Allowed {
		// Record rate limit hit
		if mm.metricsCollector != nil {
			mm.metricsCollector.RecordRateLimitHit(
				rateLimitDecision.LimitType,
				rateLimitDecision.Policy,
				clientAddr.String(),
			)
		}

		return &ConnectionDecision{
			Allowed:    false,
			Reason:     rateLimitDecision.Reason,
			RetryAfter: rateLimitDecision.RetryAfter,
			ErrorResponse: mm.protocol.BuildErrorResponse(interfaces.ErrorCodeMaxConnectionsReached),
		}, nil
	}

	// Check cluster capacity
	canAccept, targetNode, err := mm.clusterManager.CanAcceptConnection(clientAddr, routingDecision.TargetNode)
	if err != nil || !canAccept {
		errorCode := interfaces.ErrorCodeMaxConnectionsReached
		if err != nil {
			errorCode = interfaces.ErrorCodeSystemError
		}

		return &ConnectionDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("cluster capacity check failed: %v", err),
			ErrorResponse: mm.protocol.BuildErrorResponse(errorCode),
		}, nil
	}

	// Record successful routing decision
	if mm.metricsCollector != nil {
		mm.metricsCollector.RecordRoutingDecision(
			routingStrategyToString(mm.connectionRouter.routingPolicy.Strategy),
			targetNode,
			routingDecision.Reason,
		)
	}

	return &ConnectionDecision{
		Allowed:       true,
		TargetNode:    targetNode,
		Reason:        "connection allowed",
		RoutingInfo:   routingDecision,
		RateLimitInfo: rateLimitDecision,
	}, nil
}

// ProcessQuery processes a MySQL query
func (mm *MySQLManager) ProcessQuery(clientAddr net.Addr, packet []byte, targetNode string) (*QueryDecision, error) {
	// Parse the command
	command, err := mm.protocol.parseCommand(packet[4:]) // Skip MySQL header
	if err != nil {
		return &QueryDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("failed to parse command: %v", err),
		}, err
	}

	// Route query if needed
	routingDecision, err := mm.connectionRouter.RouteQuery(mm.ctx, clientAddr, command)
	if err != nil {
		return &QueryDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("query routing failed: %v", err),
		}, err
	}

	// Use routed target if different
	if routingDecision.TargetNode != "" && routingDecision.TargetNode != targetNode {
		targetNode = routingDecision.TargetNode
	}

	// Check rate limits for the query
	rateLimitDecision, err := mm.rateLimiter.CheckQueryLimit(clientAddr, command, targetNode)
	if err != nil {
		return &QueryDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("query rate limit check failed: %v", err),
		}, err
	}

	if !rateLimitDecision.Allowed {
		// Record rate limit hit
		if mm.metricsCollector != nil {
			mm.metricsCollector.RecordRateLimitHit(
				rateLimitDecision.LimitType,
				rateLimitDecision.Policy,
				clientAddr.String(),
			)
		}

		return &QueryDecision{
			Allowed:    false,
			Reason:     rateLimitDecision.Reason,
			RetryAfter: rateLimitDecision.RetryAfter,
		}, nil
	}

	// Record successful query
	if mm.metricsCollector != nil && len(command.Query) > 0 {
		queryType := command.QueryType.String()
		database := command.Database
		if database == "" {
			database = "unknown"
		}
		
		mm.metricsCollector.RecordQuery(queryType, database, targetNode, "allowed")
		mm.metricsCollector.RecordQueryTypeDistribution(queryType, database)
		
		// Record query cost if available
		if rateLimitDecision.Cost > 0 {
			mm.metricsCollector.RecordQueryCost(queryType, database, float64(rateLimitDecision.Cost))
		}
		
		// Record transaction metrics
		if command.QueryType.IsTransactionQuery() {
			mm.metricsCollector.RecordTransaction(queryType, targetNode, "allowed")
		}
		
		// Record database and table metrics
		if database != "" {
			mm.metricsCollector.RecordDatabaseQuery(database, queryType, targetNode)
		}
		if command.Table != "" {
			mm.metricsCollector.RecordTableQuery(database, command.Table, queryType, targetNode)
		}
	}

	return &QueryDecision{
		Allowed:    true,
		Reason:     "query allowed",
		TargetNode: targetNode,
		Command:    command,
	}, nil
}

// RegisterConnection registers a successful connection
func (mm *MySQLManager) RegisterConnection(conn interfaces.Connection, targetNode string) error {
	// Register with cluster manager
	if err := mm.clusterManager.RegisterConnection(conn, targetNode); err != nil {
		return err
	}

	// Update affinity
	mm.connectionRouter.UpdateAffinityOnSuccess(conn.ClientAddr, targetNode, -1)

	// Record metrics
	if mm.metricsCollector != nil {
		mm.metricsCollector.UpdateNodeConnections(
			targetNode,
			extractHostFromNodeID(targetNode),
			extractPortFromNodeID(targetNode),
			"master", // would be determined from node info
			mm.clusterManager.getTotalActiveConnections(),
		)
	}

	return nil
}

// UnregisterConnection unregisters a connection
func (mm *MySQLManager) UnregisterConnection(connID string, targetNode string) error {
	// Get connection info before unregistering
	startTime := time.Now() // This should be from the actual connection

	// Unregister from cluster manager
	if err := mm.clusterManager.UnregisterConnection(connID, targetNode); err != nil {
		return err
	}

	// Record metrics
	if mm.metricsCollector != nil {
		duration := time.Since(startTime)
		mm.metricsCollector.RecordConnectionDuration(targetNode, "0", duration)
	}

	return nil
}

// GetStatus returns the current status of the MySQL manager
func (mm *MySQLManager) GetStatus() *MySQLStatus {
	clusterStats := mm.clusterManager.GetClusterStats()
	
	status := &MySQLStatus{
		ClusterStats:     clusterStats,
		HealthyNodes:     clusterStats.HealthyNodes,
		TotalNodes:       clusterStats.TotalNodes,
		TotalConnections: clusterStats.TotalConnections,
		MasterNodes:      clusterStats.MasterNodes,
		SlaveNodes:       clusterStats.SlaveNodes,
		AffinityEntries:  len(mm.connectionRouter.GetAffinityStats()),
	}

	if mm.metricsCollector != nil {
		status.MetricsSnapshot = mm.metricsCollector.GetMetricsSnapshot()
	}

	return status
}

// startMetricsCollection starts the metrics collection loop
func (mm *MySQLManager) startMetricsCollection() {
	ticker := time.NewTicker(mm.config.Metrics.CollectionInterval)
	defer ticker.Stop()

	for {
		select {
		case <-mm.ctx.Done():
			return
		case <-ticker.C:
			mm.collectMetrics()
		}
	}
}

// startPeriodicCleanup starts periodic cleanup tasks
func (mm *MySQLManager) startPeriodicCleanup() {
	ticker := time.NewTicker(5 * time.Minute) // Cleanup every 5 minutes
	defer ticker.Stop()

	for {
		select {
		case <-mm.ctx.Done():
			return
		case <-ticker.C:
			mm.performCleanup()
		}
	}
}

// collectMetrics collects all metrics
func (mm *MySQLManager) collectMetrics() {
	if mm.metricsCollector == nil {
		return
	}

	// Collect cluster metrics
	mm.metricsCollector.CollectClusterMetrics(mm.clusterManager)

	// Collect rate limit metrics
	mm.metricsCollector.CollectRateLimitMetrics(mm.rateLimiter)

	// Collect routing metrics
	mm.metricsCollector.CollectRoutingMetrics(mm.connectionRouter)
}

// performCleanup performs periodic cleanup tasks
func (mm *MySQLManager) performCleanup() {
	// Cleanup expired affinity entries
	mm.connectionRouter.CleanupExpiredAffinity()
}

// ConnectionDecision represents a connection decision
type ConnectionDecision struct {
	Allowed       bool                  `json:"allowed"`
	TargetNode    string                `json:"target_node,omitempty"`
	Reason        string                `json:"reason"`
	RetryAfter    time.Duration         `json:"retry_after,omitempty"`
	ErrorResponse []byte                `json:"error_response,omitempty"`
	RoutingInfo   *RoutingDecision      `json:"routing_info,omitempty"`
	RateLimitInfo *RateLimitDecision    `json:"rate_limit_info,omitempty"`
}

// QueryDecision represents a query decision
type QueryDecision struct {
	Allowed     bool           `json:"allowed"`
	TargetNode  string         `json:"target_node,omitempty"`
	Reason      string         `json:"reason"`
	RetryAfter  time.Duration  `json:"retry_after,omitempty"`
	Command     *MySQLCommand  `json:"command,omitempty"`
}

// MySQLStatus represents the overall status of the MySQL manager
type MySQLStatus struct {
	ClusterStats      *ClusterStats             `json:"cluster_stats"`
	HealthyNodes      int                       `json:"healthy_nodes"`
	TotalNodes        int                       `json:"total_nodes"`
	TotalConnections  int                       `json:"total_connections"`
	MasterNodes       int                       `json:"master_nodes"`
	SlaveNodes        int                       `json:"slave_nodes"`
	AffinityEntries   int                       `json:"affinity_entries"`
	MetricsSnapshot   *MySQLMetricsSnapshot     `json:"metrics_snapshot,omitempty"`
}

// Helper functions

func generateConnectionID() string {
	return fmt.Sprintf("conn_%d", time.Now().UnixNano())
}

func extractHostFromNodeID(nodeID string) string {
	parts := strings.Split(nodeID, ":")
	if len(parts) >= 1 {
		return parts[0]
	}
	return nodeID
}

func extractPortFromNodeID(nodeID string) string {
	parts := strings.Split(nodeID, ":")
	if len(parts) >= 2 {
		return parts[1]
	}
	return "3306"
}

func routingStrategyToString(strategy RoutingStrategy) string {
	switch strategy {
	case RoutingStrategyRoundRobin:
		return "round_robin"
	case RoutingStrategyLeastConnections:
		return "least_connections"
	case RoutingStrategyWeightedRoundRobin:
		return "weighted_round_robin"
	case RoutingStrategyReadWriteSplit:
		return "read_write_split"
	case RoutingStrategyQueryType:
		return "query_type"
	case RoutingStrategyDatabase:
		return "database"
	case RoutingStrategyTable:
		return "table"
	case RoutingStrategyClientAffinity:
		return "client_affinity"
	case RoutingStrategyLatencyBased:
		return "latency_based"
	default:
		return "unknown"
	}
}

// UpdateAffinityOnSuccess updates client affinity on successful routing
func (cr *ConnectionRouter) UpdateAffinityOnSuccess(clientAddr net.Addr, nodeID string, slot int) {
	if cr.routingPolicy.EnableAffinity {
		cr.setAffinity(clientAddr.String(), nodeID)
	}
}