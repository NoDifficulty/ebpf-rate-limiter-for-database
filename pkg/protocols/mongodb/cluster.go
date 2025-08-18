package mongodb

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// ClusterManager manages MongoDB cluster connections and topology
type ClusterManager struct {
	// Configuration
	config *ClusterConfig
	
	// Topology information
	topology *ClusterTopology
	
	// Connection tracking per mongos
	mongosConnections map[string]*MongosConnectionTracker
	
	// Total connection tracking
	totalConnections map[string]*ConnectionTracker
	
	// Synchronization
	mu sync.RWMutex
	
	// Health monitoring
	healthChecker *HealthChecker
	
	// Rate limiting policies
	rateLimitPolicies map[string]*RateLimitPolicy
}

// ClusterConfig represents MongoDB cluster configuration
type ClusterConfig struct {
	// Mongos configuration
	MongosInstances     []MongosConfig    `json:"mongos_instances"`
	MaxTotalConnections int               `json:"max_total_connections"`
	MaxConnPerMongos    int               `json:"max_conn_per_mongos"`
	
	// Sharding configuration
	EnableSharding      bool              `json:"enable_sharding"`
	ShardKeyAware       bool              `json:"shard_key_aware"`
	
	// Connection pooling
	ConnectionPooling   bool              `json:"connection_pooling"`
	PoolSize            int               `json:"pool_size"`
	IdleTimeout         time.Duration     `json:"idle_timeout"`
	
	// Health monitoring
	HealthCheckInterval time.Duration     `json:"health_check_interval"`
	HealthCheckTimeout  time.Duration     `json:"health_check_timeout"`
	
	// Rate limiting
	RateLimitingEnabled bool              `json:"rate_limiting_enabled"`
	DefaultRateLimit    int               `json:"default_rate_limit"`
	BurstLimit          int               `json:"burst_limit"`
}

// MongosConfig represents configuration for a mongos instance
type MongosConfig struct {
	Host               string            `json:"host"`
	Port               int               `json:"port"`
	MaxConnections     int               `json:"max_connections"`
	Priority           int               `json:"priority"`
	Tags               map[string]string `json:"tags"`
	Enabled            bool              `json:"enabled"`
}

// MongosConnectionTracker tracks connections for a specific mongos
type MongosConnectionTracker struct {
	MongosID           string            `json:"mongos_id"`
	Host               string            `json:"host"`
	Port               int               `json:"port"`
	MaxConnections     int               `json:"max_connections"`
	ActiveConnections  map[string]*ConnectionInfo `json:"active_connections"`
	QueuedRequests     int               `json:"queued_requests"`
	TotalRequests      int64             `json:"total_requests"`
	RejectedRequests   int64             `json:"rejected_requests"`
	LastHealthCheck    time.Time         `json:"last_health_check"`
	IsHealthy          bool              `json:"is_healthy"`
	mu                 sync.RWMutex
}

// ConnectionTracker tracks overall connection statistics
type ConnectionTracker struct {
	ClientAddr         net.Addr          `json:"client_addr"`
	ConnectionCount    int               `json:"connection_count"`
	LastActivity       time.Time         `json:"last_activity"`
	RateLimitTokens    int               `json:"rate_limit_tokens"`
	LastTokenRefill    time.Time         `json:"last_token_refill"`
}

// ConnectionInfo represents information about a single connection
type ConnectionInfo struct {
	ID                 string            `json:"id"`
	ClientAddr         net.Addr          `json:"client_addr"`
	MongosAddr         net.Addr          `json:"mongos_addr"`
	StartTime          time.Time         `json:"start_time"`
	LastActivity       time.Time         `json:"last_activity"`
	IsAuthenticated    bool              `json:"is_authenticated"`
	Username           string            `json:"username"`
	Database           string            `json:"database"`
	CurrentDatabase    string            `json:"current_database"`
	ConnectionState    *ConnectionState  `json:"connection_state"`
}

// RateLimitPolicy represents rate limiting policy for connections
type RateLimitPolicy struct {
	MaxConnections     int               `json:"max_connections"`
	RateLimit          int               `json:"rate_limit"`        // requests per second
	BurstLimit         int               `json:"burst_limit"`
	WindowSize         time.Duration     `json:"window_size"`
	ClientPatterns     []string          `json:"client_patterns"`   // IP patterns or CIDR
	DatabasePatterns   []string          `json:"database_patterns"` // database name patterns
	UserPatterns       []string          `json:"user_patterns"`     // username patterns
	Priority           int               `json:"priority"`          // higher number = higher priority
}

// NewClusterManager creates a new MongoDB cluster manager
func NewClusterManager(config *ClusterConfig) *ClusterManager {
	cm := &ClusterManager{
		config:            config,
		topology:          &ClusterTopology{
			MongosInstances: make(map[string]*MongosInfo),
			ShardInfo:       make(map[string]ShardInfo),
			IsSharded:       config.EnableSharding,
		},
		mongosConnections: make(map[string]*MongosConnectionTracker),
		totalConnections:  make(map[string]*ConnectionTracker),
		rateLimitPolicies: make(map[string]*RateLimitPolicy),
	}
	
	// Initialize mongos trackers
	for _, mongosConfig := range config.MongosInstances {
		if mongosConfig.Enabled {
			mongosID := fmt.Sprintf("%s:%d", mongosConfig.Host, mongosConfig.Port)
			cm.mongosConnections[mongosID] = &MongosConnectionTracker{
				MongosID:          mongosID,
				Host:              mongosConfig.Host,
				Port:              mongosConfig.Port,
				MaxConnections:    mongosConfig.MaxConnections,
				ActiveConnections: make(map[string]*ConnectionInfo),
				IsHealthy:         true,
			}
		}
	}
	
	// Initialize health checker
	cm.healthChecker = NewHealthChecker(config.HealthCheckInterval, config.HealthCheckTimeout)
	
	return cm
}

// CanAcceptConnection checks if a new connection can be accepted
func (cm *ClusterManager) CanAcceptConnection(clientAddr net.Addr, targetMongos string) (bool, string, error) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	
	// Check total connection limit
	totalActive := cm.getTotalActiveConnections()
	if totalActive >= cm.config.MaxTotalConnections {
		return false, "", fmt.Errorf("maximum total connections reached: %d", cm.config.MaxTotalConnections)
	}
	
	// Select mongos if not specified
	if targetMongos == "" {
		selectedMongos, err := cm.selectMongos(clientAddr)
		if err != nil {
			return false, "", err
		}
		targetMongos = selectedMongos
	}
	
	// Check mongos-specific limits
	mongosTracker, exists := cm.mongosConnections[targetMongos]
	if !exists {
		return false, "", fmt.Errorf("mongos instance not found: %s", targetMongos)
	}
	
	mongosTracker.mu.RLock()
	defer mongosTracker.mu.RUnlock()
	
	if !mongosTracker.IsHealthy {
		return false, "", fmt.Errorf("mongos instance is unhealthy: %s", targetMongos)
	}
	
	if len(mongosTracker.ActiveConnections) >= mongosTracker.MaxConnections {
		return false, "", fmt.Errorf("maximum connections reached for mongos %s: %d", targetMongos, mongosTracker.MaxConnections)
	}
	
	// Check rate limiting
	if cm.config.RateLimitingEnabled {
		allowed, err := cm.checkRateLimit(clientAddr)
		if err != nil {
			return false, "", err
		}
		if !allowed {
			return false, "", fmt.Errorf("rate limit exceeded for client: %s", clientAddr.String())
		}
	}
	
	return true, targetMongos, nil
}

// RegisterConnection registers a new connection
func (cm *ClusterManager) RegisterConnection(conn interfaces.Connection, targetMongos string) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	
	mongosTracker, exists := cm.mongosConnections[targetMongos]
	if !exists {
		return fmt.Errorf("mongos instance not found: %s", targetMongos)
	}
	
	mongosTracker.mu.Lock()
	defer mongosTracker.mu.Unlock()
	
	// Create connection info
	connInfo := &ConnectionInfo{
		ID:              conn.ID,
		ClientAddr:      conn.ClientAddr,
		MongosAddr:      conn.ServerAddr,
		StartTime:       conn.StartTime,
		LastActivity:    time.Now(),
		IsAuthenticated: false,
		ConnectionState: &ConnectionState{},
	}
	
	mongosTracker.ActiveConnections[conn.ID] = connInfo
	mongosTracker.TotalRequests++
	
	// Update client connection tracking
	clientKey := conn.ClientAddr.String()
	if tracker, exists := cm.totalConnections[clientKey]; exists {
		tracker.ConnectionCount++
		tracker.LastActivity = time.Now()
	} else {
		cm.totalConnections[clientKey] = &ConnectionTracker{
			ClientAddr:      conn.ClientAddr,
			ConnectionCount: 1,
			LastActivity:    time.Now(),
			RateLimitTokens: cm.config.DefaultRateLimit,
			LastTokenRefill: time.Now(),
		}
	}
	
	return nil
}

// UnregisterConnection removes a connection
func (cm *ClusterManager) UnregisterConnection(connID string, targetMongos string) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	
	mongosTracker, exists := cm.mongosConnections[targetMongos]
	if !exists {
		return fmt.Errorf("mongos instance not found: %s", targetMongos)
	}
	
	mongosTracker.mu.Lock()
	defer mongosTracker.mu.Unlock()
	
	connInfo, exists := mongosTracker.ActiveConnections[connID]
	if !exists {
		return fmt.Errorf("connection not found: %s", connID)
	}
	
	delete(mongosTracker.ActiveConnections, connID)
	
	// Update client connection tracking
	clientKey := connInfo.ClientAddr.String()
	if tracker, exists := cm.totalConnections[clientKey]; exists {
		tracker.ConnectionCount--
		if tracker.ConnectionCount <= 0 {
			delete(cm.totalConnections, clientKey)
		}
	}
	
	return nil
}

// selectMongos selects the best mongos instance for a new connection
func (cm *ClusterManager) selectMongos(clientAddr net.Addr) (string, error) {
	var bestMongos string
	var bestScore float64 = -1
	
	for mongosID, tracker := range cm.mongosConnections {
		tracker.mu.RLock()
		if !tracker.IsHealthy {
			tracker.mu.RUnlock()
			continue
		}
		
		// Calculate score based on current load and priority
		loadFactor := float64(len(tracker.ActiveConnections)) / float64(tracker.MaxConnections)
		score := 1.0 - loadFactor // Lower load = higher score
		
		tracker.mu.RUnlock()
		
		if score > bestScore {
			bestScore = score
			bestMongos = mongosID
		}
	}
	
	if bestMongos == "" {
		return "", fmt.Errorf("no healthy mongos instances available")
	}
	
	return bestMongos, nil
}

// checkRateLimit checks if the client is within rate limits
func (cm *ClusterManager) checkRateLimit(clientAddr net.Addr) (bool, error) {
	clientKey := clientAddr.String()
	
	tracker, exists := cm.totalConnections[clientKey]
	if !exists {
		return true, nil // New client, allow
	}
	
	now := time.Now()
	
	// Refill tokens based on time elapsed
	elapsed := now.Sub(tracker.LastTokenRefill)
	tokensToAdd := int(elapsed.Seconds()) * cm.config.DefaultRateLimit
	tracker.RateLimitTokens += tokensToAdd
	
	if tracker.RateLimitTokens > cm.config.BurstLimit {
		tracker.RateLimitTokens = cm.config.BurstLimit
	}
	
	tracker.LastTokenRefill = now
	
	// Check if we have tokens available
	if tracker.RateLimitTokens > 0 {
		tracker.RateLimitTokens--
		return true, nil
	}
	
	return false, nil
}

// getTotalActiveConnections returns the total number of active connections
func (cm *ClusterManager) getTotalActiveConnections() int {
	total := 0
	for _, tracker := range cm.mongosConnections {
		tracker.mu.RLock()
		total += len(tracker.ActiveConnections)
		tracker.mu.RUnlock()
	}
	return total
}

// GetClusterStats returns cluster statistics
func (cm *ClusterManager) GetClusterStats() *ClusterStats {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	
	stats := &ClusterStats{
		TotalConnections:    cm.getTotalActiveConnections(),
		MaxTotalConnections: cm.config.MaxTotalConnections,
		MongosStats:         make(map[string]*MongosStats),
		HealthyMongos:       0,
		TotalMongos:         len(cm.mongosConnections),
	}
	
	for mongosID, tracker := range cm.mongosConnections {
		tracker.mu.RLock()
		mongosStats := &MongosStats{
			MongosID:           mongosID,
			ActiveConnections:  len(tracker.ActiveConnections),
			MaxConnections:     tracker.MaxConnections,
			TotalRequests:      tracker.TotalRequests,
			RejectedRequests:   tracker.RejectedRequests,
			IsHealthy:          tracker.IsHealthy,
			LastHealthCheck:    tracker.LastHealthCheck,
		}
		stats.MongosStats[mongosID] = mongosStats
		
		if tracker.IsHealthy {
			stats.HealthyMongos++
		}
		tracker.mu.RUnlock()
	}
	
	return stats
}

// ClusterStats represents cluster statistics
type ClusterStats struct {
	TotalConnections    int                        `json:"total_connections"`
	MaxTotalConnections int                        `json:"max_total_connections"`
	MongosStats         map[string]*MongosStats    `json:"mongos_stats"`
	HealthyMongos       int                        `json:"healthy_mongos"`
	TotalMongos         int                        `json:"total_mongos"`
}

// MongosStats represents statistics for a single mongos instance
type MongosStats struct {
	MongosID          string    `json:"mongos_id"`
	ActiveConnections int       `json:"active_connections"`
	MaxConnections    int       `json:"max_connections"`
	TotalRequests     int64     `json:"total_requests"`
	RejectedRequests  int64     `json:"rejected_requests"`
	IsHealthy         bool      `json:"is_healthy"`
	LastHealthCheck   time.Time `json:"last_health_check"`
}

// Start starts the cluster manager
func (cm *ClusterManager) Start(ctx context.Context) error {
	// Start health checker
	return cm.healthChecker.Start(ctx, cm.mongosConnections)
}

// Stop stops the cluster manager
func (cm *ClusterManager) Stop() error {
	return cm.healthChecker.Stop()
}