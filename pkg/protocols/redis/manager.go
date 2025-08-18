package redis

import (
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// RedisManager integrates all Redis components for cluster rate limiting
type RedisManager struct {
	// Core components
	protocol         *RedisProtocol
	clusterManager   *ClusterManager
	connectionRouter *ConnectionRouter
	rateLimiter      *RedisRateLimiter
	metricsCollector *RedisMetricsCollector
	
	// Configuration
	config           *RedisConfig
	
	// Context
	ctx              context.Context
	cancel           context.CancelFunc
}

// RedisConfig represents complete Redis cluster configuration
type RedisConfig struct {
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

// NewRedisManager creates a new Redis cluster manager
func NewRedisManager(config *RedisConfig) (*RedisManager, error) {
	if config == nil {
		config = DefaultRedisConfig()
	}

	ctx, cancel := context.WithCancel(context.Background())

	// Create protocol handler
	protocol := NewRedisProtocol(config.Protocol)

	// Create cluster manager
	clusterManager := NewClusterManager(config.Cluster)

	// Create connection router
	router := NewConnectionRouter(clusterManager, config.Routing)

	// Create rate limiter
	rateLimiter := NewRedisRateLimiter(clusterManager, router, config.RateLimit)

	// Create metrics collector
	var metricsCollector *RedisMetricsCollector
	if config.Metrics.Enabled {
		metricsCollector = NewRedisMetricsCollector(nil)
	}

	manager := &RedisManager{
		protocol:         protocol,
		clusterManager:   clusterManager,
		connectionRouter: router,
		rateLimiter:      rateLimiter,
		metricsCollector: metricsCollector,
		config:           config,
		ctx:              ctx,
		cancel:           cancel,
	}

	return manager, nil
}

// DefaultRedisConfig returns default Redis configuration
func DefaultRedisConfig() *RedisConfig {
	return &RedisConfig{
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

// DefaultClusterConfig returns default cluster configuration
func DefaultClusterConfig() *ClusterConfig {
	return &ClusterConfig{
		Nodes: []NodeConfig{
			{
				Host:           "localhost",
				Port:           6379,
				MaxConnections: 1000,
				Role:           NodeRoleMaster,
				Priority:       1,
				Enabled:        true,
				Weight:         1.0,
			},
			{
				Host:           "localhost",
				Port:           6380,
				MaxConnections: 1000,
				Role:           NodeRoleMaster,
				Priority:       1,
				Enabled:        true,
				Weight:         1.0,
			},
			{
				Host:           "localhost",
				Port:           6381,
				MaxConnections: 1000,
				Role:           NodeRoleMaster,
				Priority:       1,
				Enabled:        true,
				Weight:         1.0,
			},
		},
		MaxTotalConnections: 10000,
		MaxConnPerNode:      1000,
		EnableClusterMode:   true,
		SlotRefreshInterval: 30 * time.Second,
		MaxRedirections:     5,
		ConnectionPooling:   true,
		PoolSize:            100,
		IdleTimeout:         5 * time.Minute,
		ConnectTimeout:      5 * time.Second,
		HealthCheckInterval: 30 * time.Second,
		HealthCheckTimeout:  5 * time.Second,
		MaxFailures:         3,
		RateLimitingEnabled: true,
		DefaultRateLimit:    1000,
		BurstLimit:          2000,
		ReadFromReplicas:    true,
		ReplicaReadOnly:     true,
	}
}

// Start starts the Redis manager
func (rm *RedisManager) Start() error {
	// Start cluster manager
	if err := rm.clusterManager.Start(rm.ctx); err != nil {
		return fmt.Errorf("failed to start cluster manager: %w", err)
	}

	// Start metrics collection if enabled
	if rm.metricsCollector != nil {
		go rm.startMetricsCollection()
	}

	// Start periodic cleanup
	go rm.startPeriodicCleanup()

	return nil
}

// Stop stops the Redis manager
func (rm *RedisManager) Stop() error {
	rm.cancel()
	
	if err := rm.clusterManager.Stop(); err != nil {
		return fmt.Errorf("failed to stop cluster manager: %w", err)
	}

	return nil
}

// ProcessConnectionRequest processes a new connection request
func (rm *RedisManager) ProcessConnectionRequest(clientAddr net.Addr, packet []byte) (*ConnectionDecision, error) {
	// First, identify if this is a Redis packet
	if !rm.protocol.Identify(packet) {
		return &ConnectionDecision{
			Allowed: false,
			Reason:  "not a valid Redis packet",
		}, nil
	}

	// Check if this is a connection request
	isConnectionRequest := rm.protocol.IsConnectionRequest(packet)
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
		Protocol:   "redis",
		Timestamp:  time.Now(),
	}

	// Route the connection
	routingDecision, err := rm.connectionRouter.RouteConnection(rm.ctx, clientAddr, connRequest)
	if err != nil {
		return &ConnectionDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("routing failed: %v", err),
		}, err
	}

	// Check rate limits
	rateLimitDecision, err := rm.rateLimiter.CheckConnectionLimit(clientAddr, routingDecision.TargetNode)
	if err != nil {
		return &ConnectionDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("rate limit check failed: %v", err),
		}, err
	}

	if !rateLimitDecision.Allowed {
		// Record rate limit hit
		if rm.metricsCollector != nil {
			rm.metricsCollector.RecordRateLimitHit(
				rateLimitDecision.LimitType,
				rateLimitDecision.Policy,
				clientAddr.String(),
			)
		}

		return &ConnectionDecision{
			Allowed:    false,
			Reason:     rateLimitDecision.Reason,
			RetryAfter: rateLimitDecision.RetryAfter,
			ErrorResponse: rm.protocol.BuildErrorResponse(interfaces.ErrorCodeMaxConnectionsReached),
		}, nil
	}

	// Check cluster capacity
	canAccept, targetNode, err := rm.clusterManager.CanAcceptConnection(clientAddr, "")
	if err != nil || !canAccept {
		errorCode := interfaces.ErrorCodeMaxConnectionsReached
		if err != nil {
			errorCode = interfaces.ErrorCodeSystemError
		}

		return &ConnectionDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("cluster capacity check failed: %v", err),
			ErrorResponse: rm.protocol.BuildErrorResponse(errorCode),
		}, nil
	}

	// Record successful routing decision
	if rm.metricsCollector != nil {
		rm.metricsCollector.RecordRoutingDecision(
			routingStrategyToString(rm.connectionRouter.routingPolicy.Strategy),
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

// ProcessCommand processes a Redis command
func (rm *RedisManager) ProcessCommand(clientAddr net.Addr, packet []byte, targetNode string) (*CommandDecision, error) {
	// Parse the command
	command, err := rm.protocol.parseCommand(packet)
	if err != nil {
		return &CommandDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("failed to parse command: %v", err),
		}, err
	}

	// Route command if needed
	routingDecision, err := rm.connectionRouter.RouteCommand(rm.ctx, clientAddr, command)
	if err != nil {
		return &CommandDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("command routing failed: %v", err),
		}, err
	}

	// Use routed target if different
	if routingDecision.TargetNode != "" && routingDecision.TargetNode != targetNode {
		targetNode = routingDecision.TargetNode
		
		// Check if this requires a redirection
		if routingDecision.SlotInfo != nil {
			return &CommandDecision{
				Allowed:     false,
				Reason:      "requires redirection",
				Redirection: &ClusterRedirection{
					Type: "MOVED",
					Slot: routingDecision.SlotInfo.Slot,
					Host: extractHostFromNodeID(targetNode),
					Port: extractPortFromNodeID(targetNode),
				},
			}, nil
		}
	}

	// Check rate limits for the command
	rateLimitDecision, err := rm.rateLimiter.CheckCommandLimit(clientAddr, command, targetNode)
	if err != nil {
		return &CommandDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("command rate limit check failed: %v", err),
		}, err
	}

	if !rateLimitDecision.Allowed {
		// Record rate limit hit
		if rm.metricsCollector != nil {
			rm.metricsCollector.RecordRateLimitHit(
				rateLimitDecision.LimitType,
				rateLimitDecision.Policy,
				clientAddr.String(),
			)
		}

		return &CommandDecision{
			Allowed:    false,
			Reason:     rateLimitDecision.Reason,
			RetryAfter: rateLimitDecision.RetryAfter,
		}, nil
	}

	// Record successful command
	if rm.metricsCollector != nil && len(command.Args) > 0 {
		cmdName := strings.ToUpper(string(command.Args[0]))
		cmdInfo := GetCommandInfo(cmdName)
		commandType := "unknown"
		if cmdInfo != nil {
			commandType = commandTypeToString(cmdInfo.Type)
		}
		
		rm.metricsCollector.RecordCommand(
			commandType,
			cmdName,
			targetNode,
			"allowed",
		)
	}

	return &CommandDecision{
		Allowed:    true,
		Reason:     "command allowed",
		TargetNode: targetNode,
		Command:    command,
	}, nil
}

// RegisterConnection registers a successful connection
func (rm *RedisManager) RegisterConnection(conn interfaces.Connection, targetNode string) error {
	// Register with cluster manager
	if err := rm.clusterManager.RegisterConnection(conn, targetNode); err != nil {
		return err
	}

	// Update affinity
	rm.connectionRouter.UpdateAffinityOnSuccess(conn.ClientAddr, targetNode, -1)

	// Record metrics
	if rm.metricsCollector != nil {
		rm.metricsCollector.UpdateNodeConnections(
			targetNode,
			extractHostFromNodeID(targetNode),
			extractPortFromNodeID(targetNode),
			"master", // would be determined from node info
			rm.clusterManager.getTotalActiveConnections(),
		)
	}

	return nil
}

// UnregisterConnection unregisters a connection
func (rm *RedisManager) UnregisterConnection(connID string, targetNode string) error {
	// Get connection info before unregistering
	startTime := time.Now() // This should be from the actual connection

	// Unregister from cluster manager
	if err := rm.clusterManager.UnregisterConnection(connID, targetNode); err != nil {
		return err
	}

	// Record metrics
	if rm.metricsCollector != nil {
		duration := time.Since(startTime)
		rm.metricsCollector.RecordConnectionDuration(targetNode, "0", duration)
	}

	return nil
}

// HandleRedirection handles cluster redirections
func (rm *RedisManager) HandleRedirection(redirection *ClusterRedirection) error {
	// Update routing information
	if err := rm.connectionRouter.HandleRedirection(redirection); err != nil {
		return err
	}

	// Record redirection metrics
	if rm.metricsCollector != nil {
		rm.metricsCollector.RecordRedirection(
			redirection.Type,
			"", // source node not provided
			fmt.Sprintf("%s:%d", redirection.Host, redirection.Port),
			fmt.Sprintf("%d", redirection.Slot),
		)
	}

	return nil
}

// GetStatus returns the current status of the Redis manager
func (rm *RedisManager) GetStatus() *RedisStatus {
	clusterStats := rm.clusterManager.GetClusterStats()
	
	status := &RedisStatus{
		ClusterStats:     clusterStats,
		HealthyNodes:     clusterStats.HealthyNodes,
		TotalNodes:       clusterStats.TotalNodes,
		TotalConnections: clusterStats.TotalConnections,
		MasterNodes:      clusterStats.MasterNodes,
		ReplicaNodes:     clusterStats.ReplicaNodes,
		SlotsAssigned:    clusterStats.SlotsAssigned,
		AffinityEntries:  len(rm.connectionRouter.GetAffinityStats()),
	}

	if rm.metricsCollector != nil {
		status.MetricsSnapshot = rm.metricsCollector.GetMetricsSnapshot()
	}

	return status
}

// startMetricsCollection starts the metrics collection loop
func (rm *RedisManager) startMetricsCollection() {
	ticker := time.NewTicker(rm.config.Metrics.CollectionInterval)
	defer ticker.Stop()

	for {
		select {
		case <-rm.ctx.Done():
			return
		case <-ticker.C:
			rm.collectMetrics()
		}
	}
}

// startPeriodicCleanup starts periodic cleanup tasks
func (rm *RedisManager) startPeriodicCleanup() {
	ticker := time.NewTicker(5 * time.Minute) // Cleanup every 5 minutes
	defer ticker.Stop()

	for {
		select {
		case <-rm.ctx.Done():
			return
		case <-ticker.C:
			rm.performCleanup()
		}
	}
}

// collectMetrics collects all metrics
func (rm *RedisManager) collectMetrics() {
	if rm.metricsCollector == nil {
		return
	}

	// Collect cluster metrics
	rm.metricsCollector.CollectClusterMetrics(rm.clusterManager)

	// Collect rate limit metrics
	rm.metricsCollector.CollectRateLimitMetrics(rm.rateLimiter)

	// Collect routing metrics
	rm.metricsCollector.CollectRoutingMetrics(rm.connectionRouter)
}

// performCleanup performs periodic cleanup tasks
func (rm *RedisManager) performCleanup() {
	// Cleanup expired affinity entries
	rm.connectionRouter.CleanupExpiredAffinity()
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

// CommandDecision represents a command decision
type CommandDecision struct {
	Allowed     bool                `json:"allowed"`
	TargetNode  string              `json:"target_node,omitempty"`
	Reason      string              `json:"reason"`
	RetryAfter  time.Duration       `json:"retry_after,omitempty"`
	Command     *RedisCommand       `json:"command,omitempty"`
	Redirection *ClusterRedirection `json:"redirection,omitempty"`
}

// RedisStatus represents the overall status of the Redis manager
type RedisStatus struct {
	ClusterStats      *ClusterStats             `json:"cluster_stats"`
	HealthyNodes      int                       `json:"healthy_nodes"`
	TotalNodes        int                       `json:"total_nodes"`
	TotalConnections  int                       `json:"total_connections"`
	MasterNodes       int                       `json:"master_nodes"`
	ReplicaNodes      int                       `json:"replica_nodes"`
	SlotsAssigned     int                       `json:"slots_assigned"`
	AffinityEntries   int                       `json:"affinity_entries"`
	MetricsSnapshot   *RedisMetricsSnapshot     `json:"metrics_snapshot,omitempty"`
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

func extractPortFromNodeID(nodeID string) int {
	parts := strings.Split(nodeID, ":")
	if len(parts) >= 2 {
		var port int
		fmt.Sscanf(parts[1], "%d", &port)
		return port
	}
	return 6379
}

func routingStrategyToString(strategy RoutingStrategy) string {
	switch strategy {
	case RoutingStrategyRoundRobin:
		return "round_robin"
	case RoutingStrategyLeastConnections:
		return "least_connections"
	case RoutingStrategyWeightedRoundRobin:
		return "weighted_round_robin"
	case RoutingStrategyClientAffinity:
		return "client_affinity"
	case RoutingStrategySlotBased:
		return "slot_based"
	case RoutingStrategyConsistentHashing:
		return "consistent_hashing"
	case RoutingStrategyGeographic:
		return "geographic"
	default:
		return "unknown"
	}
}

func commandTypeToString(cmdType CommandType) string {
	switch cmdType {
	case CommandTypeRead:
		return "read"
	case CommandTypeWrite:
		return "write"
	case CommandTypeAdmin:
		return "admin"
	case CommandTypeCluster:
		return "cluster"
	case CommandTypeConnection:
		return "connection"
	case CommandTypePubSub:
		return "pubsub"
	case CommandTypeStream:
		return "stream"
	case CommandTypeScript:
		return "script"
	case CommandTypeTransaction:
		return "transaction"
	default:
		return "unknown"
	}
}