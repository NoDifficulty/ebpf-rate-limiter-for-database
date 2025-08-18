package mongodb

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// MongoDBManager integrates all MongoDB components for cluster rate limiting
type MongoDBManager struct {
	// Core components
	protocol         *MongoDBProtocol
	clusterManager   *ClusterManager
	connectionRouter *ConnectionRouter
	rateLimiter      *MongoDBRateLimiter
	metricsCollector *MongoDBMetricsCollector
	
	// Configuration
	config           *MongoDBConfig
	
	// Context
	ctx              context.Context
	cancel           context.CancelFunc
}

// MongoDBConfig represents complete MongoDB cluster configuration
type MongoDBConfig struct {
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

// NewMongoDBManager creates a new MongoDB cluster manager
func NewMongoDBManager(config *MongoDBConfig) (*MongoDBManager, error) {
	if config == nil {
		config = DefaultMongoDBConfig()
	}

	ctx, cancel := context.WithCancel(context.Background())

	// Create protocol handler
	protocol := NewMongoDBProtocol(config.Protocol)

	// Create cluster manager
	clusterManager := NewClusterManager(config.Cluster)

	// Create connection router
	router := NewConnectionRouter(clusterManager, config.Routing)

	// Create rate limiter
	rateLimiter := NewMongoDBRateLimiter(clusterManager, router, config.RateLimit)

	// Create metrics collector
	var metricsCollector *MongoDBMetricsCollector
	if config.Metrics.Enabled {
		metricsCollector = NewMongoDBMetricsCollector(nil)
	}

	manager := &MongoDBManager{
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

// DefaultMongoDBConfig returns default MongoDB configuration
func DefaultMongoDBConfig() *MongoDBConfig {
	return &MongoDBConfig{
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
		MongosInstances: []MongosConfig{
			{
				Host:           "localhost",
				Port:           27017,
				MaxConnections: 1000,
				Priority:       1,
				Enabled:        true,
			},
		},
		MaxTotalConnections: 10000,
		MaxConnPerMongos:    1000,
		EnableSharding:      true,
		ShardKeyAware:       true,
		ConnectionPooling:   true,
		PoolSize:            100,
		IdleTimeout:         5 * time.Minute,
		HealthCheckInterval: 30 * time.Second,
		HealthCheckTimeout:  5 * time.Second,
		RateLimitingEnabled: true,
		DefaultRateLimit:    100,
		BurstLimit:          200,
	}
}

// Start starts the MongoDB manager
func (mm *MongoDBManager) Start() error {
	// Start cluster manager
	if err := mm.clusterManager.Start(mm.ctx); err != nil {
		return fmt.Errorf("failed to start cluster manager: %w", err)
	}

	// Start metrics collection if enabled
	if mm.metricsCollector != nil {
		go mm.startMetricsCollection()
	}

	return nil
}

// Stop stops the MongoDB manager
func (mm *MongoDBManager) Stop() error {
	mm.cancel()
	
	if err := mm.clusterManager.Stop(); err != nil {
		return fmt.Errorf("failed to stop cluster manager: %w", err)
	}

	return nil
}

// ProcessConnectionRequest processes a new connection request
func (mm *MongoDBManager) ProcessConnectionRequest(clientAddr net.Addr, packet []byte) (*ConnectionDecision, error) {
	// First, identify if this is a MongoDB packet
	if !mm.protocol.Identify(packet) {
		return &ConnectionDecision{
			Allowed: false,
			Reason:  "not a valid MongoDB packet",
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
		Protocol:   "mongodb",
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
	rateLimitDecision, err := mm.rateLimiter.CheckConnectionLimit(clientAddr, routingDecision.TargetMongos, "")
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
	canAccept, targetMongos, err := mm.clusterManager.CanAcceptConnection(clientAddr, routingDecision.TargetMongos)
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
			string(rune(mm.connectionRouter.routingPolicy.Strategy)),
			targetMongos,
			routingDecision.Reason,
		)
	}

	return &ConnectionDecision{
		Allowed:       true,
		TargetMongos:  targetMongos,
		Reason:        "connection allowed",
		RoutingInfo:   routingDecision,
		RateLimitInfo: rateLimitDecision,
	}, nil
}

// RegisterConnection registers a successful connection
func (mm *MongoDBManager) RegisterConnection(conn interfaces.Connection, targetMongos string) error {
	// Register with cluster manager
	if err := mm.clusterManager.RegisterConnection(conn, targetMongos); err != nil {
		return err
	}

	// Update affinity
	mm.connectionRouter.UpdateAffinityOnSuccess(conn.ClientAddr, targetMongos, "")

	// Record metrics
	if mm.metricsCollector != nil {
		mm.metricsCollector.UpdateMongosConnections(
			targetMongos,
			extractHostFromMongosID(targetMongos),
			extractPortFromMongosID(targetMongos),
			mm.clusterManager.getTotalActiveConnections(),
		)
	}

	return nil
}

// UnregisterConnection unregisters a connection
func (mm *MongoDBManager) UnregisterConnection(connID string, targetMongos string) error {
	// Get connection info before unregistering
	startTime := time.Now() // This should be from the actual connection

	// Unregister from cluster manager
	if err := mm.clusterManager.UnregisterConnection(connID, targetMongos); err != nil {
		return err
	}

	// Record metrics
	if mm.metricsCollector != nil {
		duration := time.Since(startTime)
		mm.metricsCollector.RecordConnectionDuration(targetMongos, "", duration)
	}

	return nil
}

// ProcessOperation processes a MongoDB operation
func (mm *MongoDBManager) ProcessOperation(clientAddr net.Addr, operation OperationType, database string) (*OperationDecision, error) {
	// Check rate limits for the operation
	rateLimitDecision, err := mm.rateLimiter.CheckOperationLimit(clientAddr, operation, database)
	if err != nil {
		return &OperationDecision{
			Allowed: false,
			Reason:  fmt.Sprintf("operation rate limit check failed: %v", err),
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

		return &OperationDecision{
			Allowed:    false,
			Reason:     rateLimitDecision.Reason,
			RetryAfter: rateLimitDecision.RetryAfter,
		}, nil
	}

	// Record successful operation
	if mm.metricsCollector != nil {
		mm.metricsCollector.RecordOperation(
			operationTypeToString(operation),
			database,
			"", // mongos ID would be determined from context
			"allowed",
		)
	}

	return &OperationDecision{
		Allowed: true,
		Reason:  "operation allowed",
	}, nil
}

// GetStatus returns the current status of the MongoDB manager
func (mm *MongoDBManager) GetStatus() *MongoDBStatus {
	clusterStats := mm.clusterManager.GetClusterStats()
	
	status := &MongoDBStatus{
		ClusterStats:     clusterStats,
		HealthyMongos:    clusterStats.HealthyMongos,
		TotalMongos:      clusterStats.TotalMongos,
		TotalConnections: clusterStats.TotalConnections,
		AffinityEntries:  len(mm.connectionRouter.GetAffinityStats()),
	}

	if mm.metricsCollector != nil {
		status.MetricsSnapshot = mm.metricsCollector.GetMetricsSnapshot()
	}

	return status
}

// startMetricsCollection starts the metrics collection loop
func (mm *MongoDBManager) startMetricsCollection() {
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

// collectMetrics collects all metrics
func (mm *MongoDBManager) collectMetrics() {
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

// ConnectionDecision represents a connection decision
type ConnectionDecision struct {
	Allowed       bool                  `json:"allowed"`
	TargetMongos  string                `json:"target_mongos,omitempty"`
	Reason        string                `json:"reason"`
	RetryAfter    time.Duration         `json:"retry_after,omitempty"`
	ErrorResponse []byte                `json:"error_response,omitempty"`
	RoutingInfo   *RoutingDecision      `json:"routing_info,omitempty"`
	RateLimitInfo *RateLimitDecision    `json:"rate_limit_info,omitempty"`
}

// OperationDecision represents an operation decision
type OperationDecision struct {
	Allowed    bool          `json:"allowed"`
	Reason     string        `json:"reason"`
	RetryAfter time.Duration `json:"retry_after,omitempty"`
}

// MongoDBStatus represents the overall status of the MongoDB manager
type MongoDBStatus struct {
	ClusterStats      *ClusterStats             `json:"cluster_stats"`
	HealthyMongos     int                       `json:"healthy_mongos"`
	TotalMongos       int                       `json:"total_mongos"`
	TotalConnections  int                       `json:"total_connections"`
	AffinityEntries   int                       `json:"affinity_entries"`
	MetricsSnapshot   *MongoDBMetricsSnapshot   `json:"metrics_snapshot,omitempty"`
}

// Helper functions

func generateConnectionID() string {
	return fmt.Sprintf("conn_%d", time.Now().UnixNano())
}

func extractHostFromMongosID(mongosID string) string {
	host, _ := extractHostPort(mongosID)
	return host
}

func extractPortFromMongosID(mongosID string) string {
	_, port := extractHostPort(mongosID)
	return port
}

func operationTypeToString(op OperationType) string {
	switch op {
	case OperationTypeRead:
		return "read"
	case OperationTypeWrite:
		return "write"
	case OperationTypeAdmin:
		return "admin"
	case OperationTypeQuery:
		return "query"
	case OperationTypeInsert:
		return "insert"
	case OperationTypeUpdate:
		return "update"
	case OperationTypeDelete:
		return "delete"
	case OperationTypeIndex:
		return "index"
	case OperationTypeAggregate:
		return "aggregate"
	default:
		return "unknown"
	}
}