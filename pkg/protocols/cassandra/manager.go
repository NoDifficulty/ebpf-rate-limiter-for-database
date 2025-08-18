package cassandra

import (
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// CassandraManager integrates all Cassandra components for cluster rate limiting
type CassandraManager struct {
	// Core components
	protocol         *CassandraProtocol
	clusterManager   *ClusterManager
	connectionRouter *ConnectionRouter
	rateLimiter      *CassandraRateLimiter
	metricsCollector *CassandraMetricsCollector
	healthChecker    *ClusterHealthChecker
	
	// Configuration
	config           *CassandraConfig
	
	// Context
	ctx              context.Context
	cancel           context.CancelFunc
}

// NewCassandraManager creates a new Cassandra cluster manager
func NewCassandraManager(config *CassandraConfig) (*CassandraManager, error) {
	if config == nil {
		config = DefaultCassandraConfig()
	}

	ctx, cancel := context.WithCancel(context.Background())

	// Create protocol handler
	protocol := NewCassandraProtocol(config.Protocol)

	// Create cluster manager
	clusterManager := NewClusterManager(config.Cluster)

	// Create connection router
	router := NewConnectionRouter(clusterManager, config.Routing)

	// Create rate limiter
	rateLimiter := NewCassandraRateLimiter(clusterManager, router, config.RateLimit)

	// Create health checker
	healthChecker := NewClusterHealthChecker(
		config.Cluster.HealthCheckInterval,
		config.Cluster.HealthCheckTimeout,
		config.Cluster.MaxFailures,
		clusterManager,
	)

	// Create metrics collector
	var metricsCollector *CassandraMetricsCollector
	if config.Metrics.Enabled {
		metricsCollector = NewCassandraMetricsCollector(nil)
	}

	manager := &CassandraManager{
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

// Start starts the Cassandra manager
func (cm *CassandraManager) Start() error {
	// Start cluster manager
	if err := cm.clusterManager.Start(cm.ctx); err != nil {
		return fmt.Errorf("failed to start cluster manager: %w", err)
	}

	// Start health checker
	if err := cm.healthChecker.Start(cm.ctx); err != nil {
		return fmt.Errorf("failed to start health checker: %w", err)
	}

	// Start metrics collection if enabled
	if cm.metricsCollector != nil {
		go cm.startMetricsCollection()
	}

	// Start periodic cleanup
	go cm.startPeriodicCleanup()

	return nil
}

// Stop stops the Cassandra manager
func (cm *CassandraManager) Stop() error {
	cm.cancel()
	
	// Stop health checker
	if err := cm.healthChecker.Stop(); err != nil {
		return fmt.Errorf("failed to stop health checker: %w", err)
	}

	// Stop cluster manager
	if err := cm.clusterManager.Stop(); err != nil {
		return fmt.Errorf("failed to stop cluster manager: %w", err)
	}

	return nil
}

// ProcessConnectionRequest processes a new connection request
func (cm *CassandraManager) ProcessConnectionRequest(clientAddr net.Addr, packet []byte) (*ConnectionDecision, error) {
	// First, identify if this is a Cassandra packet
	if !cm.protocol.Identify(packet) {
		return &ConnectionDecision{
			Allowed: false,
			Reason:  "not a valid Cassandra packet",
		}, nil
	}

	// Check if this is a connection request
	isConnectionRequest := cm.protocol.IsConnectionRequest(packet)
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
		Protocol:   "cassandra",
		Timestamp:  time.Now(),
	}

	// Route the connection
	routingDecision, err := cm.connectionRouter.RouteConnection(cm.ctx, clientAddr, connRequest)
	if err != nil {
		return &ConnectionDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("routing failed: %v", err),
		}, err
	}

	// Check rate limits
	rateLimitDecision, err := cm.rateLimiter.CheckConnectionLimit(clientAddr, routingDecision.TargetNode)
	if err != nil {
		return &ConnectionDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("rate limit check failed: %v", err),
		}, err
	}

	if !rateLimitDecision.Allowed {
		// Record rate limit hit
		if cm.metricsCollector != nil {
			cm.metricsCollector.RecordRateLimitHit(
				rateLimitDecision.LimitType,
				rateLimitDecision.Policy,
				extractClientIP(clientAddr),
				"", // keyspace
				"", // table
			)
		}

		return &ConnectionDecision{
			Allowed:    false,
			Reason:     rateLimitDecision.Reason,
			RetryAfter: rateLimitDecision.RetryAfter,
			ErrorResponse: cm.protocol.BuildErrorResponse(interfaces.ErrorCodeMaxConnectionsReached),
		}, nil
	}

	// Check cluster capacity
	canAccept, targetNode, err := cm.clusterManager.CanAcceptConnection(clientAddr, routingDecision.TargetNode)
	if err != nil || !canAccept {
		errorCode := interfaces.ErrorCodeMaxConnectionsReached
		if err != nil {
			errorCode = interfaces.ErrorCodeSystemError
		}

		return &ConnectionDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("cluster capacity check failed: %v", err),
			ErrorResponse: cm.protocol.BuildErrorResponse(errorCode),
		}, nil
	}

	// Record successful routing decision
	if cm.metricsCollector != nil {
		cm.metricsCollector.RecordRoutingDecision(
			routingDecision.Strategy,
			targetNode,
			routingDecision.Reason,
			routingDecision.Confidence,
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

// ProcessQuery processes a Cassandra query
func (cm *CassandraManager) ProcessQuery(clientAddr net.Addr, packet []byte, targetNode string) (*QueryDecision, error) {
	// Parse the command
	command, err := cm.protocol.ParseCommand(packet)
	if err != nil {
		return &QueryDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("failed to parse command: %v", err),
		}, err
	}

	// Convert to CassandraFrame
	frame, ok := command.(*CassandraFrame)
	if !ok {
		return &QueryDecision{
			Allowed: false,
			Reason:  "invalid command type",
		}, fmt.Errorf("expected CassandraFrame, got %T", command)
	}

	// Route query if needed
	routingDecision, err := cm.connectionRouter.RouteQuery(cm.ctx, clientAddr, frame)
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
	rateLimitDecision, err := cm.rateLimiter.CheckQueryLimit(clientAddr, frame, targetNode)
	if err != nil {
		return &QueryDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("query rate limit check failed: %v", err),
		}, err
	}

	if !rateLimitDecision.Allowed {
		// Record rate limit hit
		if cm.metricsCollector != nil {
			keyspace := ""
			table := ""
			if frame.Query != nil {
				keyspace = frame.Query.Keyspace
				table = frame.Query.Table
			}
			
			cm.metricsCollector.RecordRateLimitHit(
				rateLimitDecision.LimitType,
				rateLimitDecision.Policy,
				extractClientIP(clientAddr),
				keyspace,
				table,
			)
		}

		return &QueryDecision{
			Allowed:    false,
			Reason:     rateLimitDecision.Reason,
			RetryAfter: rateLimitDecision.RetryAfter,
		}, nil
	}

	// Record successful query
	if cm.metricsCollector != nil && frame.Query != nil {
		queryType := frame.Query.Type.String()
		keyspace := frame.Query.Keyspace
		table := frame.Query.Table
		consistencyLevel := frame.ConsistencyLevel.String()
		
		if keyspace == "" {
			keyspace = "unknown"
		}
		if table == "" {
			table = "unknown"
		}
		
		cm.metricsCollector.RecordQuery(queryType, keyspace, table, targetNode, "allowed", consistencyLevel)
		cm.metricsCollector.RecordKeyspaceQuery(keyspace, queryType, targetNode)
		
		if table != "unknown" {
			cm.metricsCollector.RecordTableQuery(keyspace, table, queryType, targetNode)
		}
		
		cm.metricsCollector.RecordConsistencyLevelQuery(consistencyLevel, queryType, targetNode)
		
		// Record query cost if available
		if rateLimitDecision.Cost > 0 {
			hasAllowFiltering := strings.Contains(strings.ToUpper(frame.Query.Statement), "ALLOW FILTERING")
			cm.metricsCollector.RecordQueryCost(queryType, keyspace, hasAllowFiltering, float64(rateLimitDecision.Cost))
			
			// Record query complexity
			complexityLevel := cm.categorizeQueryComplexity(rateLimitDecision.Cost)
			cm.metricsCollector.RecordQueryComplexity(complexityLevel, queryType, keyspace)
		}
		
		// Record batch size if this is a batch query
		if frame.Query.Type == QueryTypeBatch {
			batchSize := cm.estimateBatchSize(frame.Query.Statement)
			cm.metricsCollector.RecordBatchSize("logged", targetNode, float64(batchSize))
		}
		
		// Record token-aware routing if applicable
		if routingDecision.TokenInfo != nil && routingDecision.TokenInfo.IsTokenAware {
			tokenRange := fmt.Sprintf("%d-%d", routingDecision.TokenInfo.Token, routingDecision.TokenInfo.Token+1000)
			cm.metricsCollector.RecordTokenAwareRoute(keyspace, table, targetNode, tokenRange)
		}
	}

	return &QueryDecision{
		Allowed:    true,
		Reason:     "query allowed",
		TargetNode: targetNode,
		Command:    frame,
	}, nil
}

// RegisterConnection registers a successful connection
func (cm *CassandraManager) RegisterConnection(conn interfaces.Connection, targetNode string) error {
	// Register with cluster manager
	if err := cm.clusterManager.RegisterConnection(conn, targetNode); err != nil {
		return err
	}

	// Update affinity
	cm.connectionRouter.UpdateAffinityOnSuccess(conn.ClientAddr, targetNode, -1)

	// Record metrics
	if cm.metricsCollector != nil {
		host, port := extractHostPort(targetNode)
		stats := cm.clusterManager.GetClusterStats()
		nodeStats, exists := stats.NodeStats[targetNode]
		
		var role, datacenter, rack string
		if exists {
			role = string(nodeStats.Role)
			datacenter = nodeStats.Datacenter
			rack = nodeStats.Rack
		}
		
		cm.metricsCollector.UpdateNodeConnections(
			targetNode,
			host,
			port,
			role,
			datacenter,
			rack,
			cm.clusterManager.getTotalActiveConnections(),
		)
		
		cm.metricsCollector.RecordCassandraOperation("connection", targetNode, "established")
	}

	return nil
}

// UnregisterConnection unregisters a connection
func (cm *CassandraManager) UnregisterConnection(connID string, targetNode string) error {
	// Get connection info before unregistering
	startTime := time.Now() // This should be from the actual connection

	// Unregister from cluster manager
	if err := cm.clusterManager.UnregisterConnection(connID, targetNode); err != nil {
		return err
	}

	// Record metrics
	if cm.metricsCollector != nil {
		duration := time.Since(startTime)
		cm.metricsCollector.RecordConnectionDuration(targetNode, "unknown", duration)
		cm.metricsCollector.RecordCassandraOperation("connection", targetNode, "closed")
	}

	return nil
}

// GetStatus returns the current status of the Cassandra manager
func (cm *CassandraManager) GetStatus() *CassandraStatus {
	clusterStats := cm.clusterManager.GetClusterStats()
	
	status := &CassandraStatus{
		ClusterStats:     clusterStats,
		HealthyNodes:     clusterStats.HealthyNodes,
		TotalNodes:       clusterStats.TotalNodes,
		TotalConnections: clusterStats.TotalConnections,
		Coordinators:     clusterStats.Coordinators,
		Seeds:            clusterStats.Seeds,
		AffinityEntries:  len(cm.connectionRouter.GetAffinityStats()),
		Datacenters:      len(clusterStats.Datacenters),
		TokenRanges:      len(clusterStats.TokenDistribution),
	}

	if cm.metricsCollector != nil {
		status.MetricsSnapshot = cm.metricsCollector.GetMetricsSnapshot()
	}

	return status
}

// startMetricsCollection starts the metrics collection loop
func (cm *CassandraManager) startMetricsCollection() {
	ticker := time.NewTicker(cm.config.Metrics.CollectionInterval)
	defer ticker.Stop()

	for {
		select {
		case <-cm.ctx.Done():
			return
		case <-ticker.C:
			cm.collectMetrics()
		}
	}
}

// startPeriodicCleanup starts periodic cleanup tasks
func (cm *CassandraManager) startPeriodicCleanup() {
	ticker := time.NewTicker(5 * time.Minute) // Cleanup every 5 minutes
	defer ticker.Stop()

	for {
		select {
		case <-cm.ctx.Done():
			return
		case <-ticker.C:
			cm.performCleanup()
		}
	}
}

// collectMetrics collects all metrics
func (cm *CassandraManager) collectMetrics() {
	if cm.metricsCollector == nil {
		return
	}

	// Collect cluster metrics
	cm.metricsCollector.CollectClusterMetrics(cm.clusterManager)

	// Collect rate limit metrics
	cm.metricsCollector.CollectRateLimitMetrics(cm.rateLimiter)

	// Collect routing metrics
	cm.metricsCollector.CollectRoutingMetrics(cm.connectionRouter)
}

// performCleanup performs periodic cleanup tasks
func (cm *CassandraManager) performCleanup() {
	// Cleanup expired affinity entries
	cm.connectionRouter.CleanupExpiredAffinity()
}

// Helper methods

func (cm *CassandraManager) categorizeQueryComplexity(cost int) string {
	switch {
	case cost <= 2:
		return "simple"
	case cost <= 10:
		return "moderate"
	case cost <= 50:
		return "complex"
	default:
		return "very_complex"
	}
}

func (cm *CassandraManager) estimateBatchSize(statement string) int {
	// Simple estimation based on semicolon count
	return strings.Count(statement, ";") + 1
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
	Command     *CassandraFrame `json:"command,omitempty"`
}

// CassandraStatus represents the overall status of the Cassandra manager
type CassandraStatus struct {
	ClusterStats      *ClusterStats             `json:"cluster_stats"`
	HealthyNodes      int                       `json:"healthy_nodes"`
	TotalNodes        int                       `json:"total_nodes"`
	TotalConnections  int                       `json:"total_connections"`
	Coordinators      int                       `json:"coordinators"`
	Seeds             int                       `json:"seeds"`
	AffinityEntries   int                       `json:"affinity_entries"`
	Datacenters       int                       `json:"datacenters"`
	TokenRanges       int                       `json:"token_ranges"`
	MetricsSnapshot   *CassandraMetricsSnapshot `json:"metrics_snapshot,omitempty"`
}

// Helper functions

func generateConnectionID() string {
	return fmt.Sprintf("cassandra_conn_%d", time.Now().UnixNano())
}

func extractClientIP(addr net.Addr) string {
	if tcpAddr, ok := addr.(*net.TCPAddr); ok {
		return tcpAddr.IP.String()
	}
	return addr.String()
}

func extractHostPort(nodeID string) (string, string) {
	parts := strings.Split(nodeID, ":")
	if len(parts) >= 2 {
		return parts[0], parts[1]
	}
	return nodeID, "9042"
}