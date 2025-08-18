package cassandra

import (
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// CassandraRateLimiter implements rate limiting for Cassandra clusters
type CassandraRateLimiter struct {
	config         *RateLimitConfig
	clusterManager *ClusterManager
	router         *ConnectionRouter
	
	// Rate limiting buckets
	globalBuckets    map[string]*TokenBucket
	clientBuckets    map[string]*TokenBucket
	nodeBuckets      map[string]*TokenBucket
	keyspaceBuckets  map[string]*TokenBucket
	tableBuckets     map[string]*TokenBucket
	queryBuckets     map[string]*TokenBucket
	costBuckets      map[string]*TokenBucket
	
	// Metrics
	rateLimitStats   *RateLimitStats
	
	// Synchronization
	mu               sync.RWMutex
}

// TokenBucket implements token bucket rate limiting
type TokenBucket struct {
	tokens          int
	maxTokens       int
	refillRate      int
	window          time.Duration
	lastRefill      time.Time
	mu              sync.Mutex
}

// RateLimitDecision represents a rate limiting decision
type RateLimitDecision struct {
	Allowed     bool          `json:"allowed"`
	Reason      string        `json:"reason"`
	RetryAfter  time.Duration `json:"retry_after,omitempty"`
	LimitType   string        `json:"limit_type"`
	Policy      string        `json:"policy"`
	Cost        int           `json:"cost,omitempty"`
	TokensUsed  int           `json:"tokens_used,omitempty"`
}

// RateLimitStats represents rate limiting statistics
type RateLimitStats struct {
	TotalRequests         int64                    `json:"total_requests"`
	AllowedRequests       int64                    `json:"allowed_requests"`
	DeniedRequests        int64                    `json:"denied_requests"`
	ConnectionDenials     int64                    `json:"connection_denials"`
	QueryDenials          int64                    `json:"query_denials"`
	LimitTypeStats        map[string]*LimitStats   `json:"limit_type_stats"`
	BucketStats           map[string]*BucketStats  `json:"bucket_stats"`
	ClientStats           map[string]*ClientStats  `json:"client_stats"`
	mu                    sync.RWMutex
}

// LimitStats represents statistics for a specific limit type
type LimitStats struct {
	Requests      int64 `json:"requests"`
	Allowed       int64 `json:"allowed"`
	Denied        int64 `json:"denied"`
	LastDenial    time.Time `json:"last_denial"`
}

// BucketStats represents statistics for a token bucket
type BucketStats struct {
	Tokens        int       `json:"tokens"`
	MaxTokens     int       `json:"max_tokens"`
	RefillRate    int       `json:"refill_rate"`
	LastRefill    time.Time `json:"last_refill"`
	TotalRefills  int64     `json:"total_refills"`
	TotalRequests int64     `json:"total_requests"`
}

// ClientStats represents statistics for a specific client
type ClientStats struct {
	TotalRequests     int64     `json:"total_requests"`
	AllowedRequests   int64     `json:"allowed_requests"`
	DeniedRequests    int64     `json:"denied_requests"`
	LastActivity      time.Time `json:"last_activity"`
	FirstSeen         time.Time `json:"first_seen"`
}

// NewCassandraRateLimiter creates a new Cassandra rate limiter
func NewCassandraRateLimiter(clusterManager *ClusterManager, router *ConnectionRouter, config *RateLimitConfig) *CassandraRateLimiter {
	if config == nil {
		config = DefaultRateLimitConfig()
	}

	rl := &CassandraRateLimiter{
		config:          config,
		clusterManager:  clusterManager,
		router:          router,
		globalBuckets:   make(map[string]*TokenBucket),
		clientBuckets:   make(map[string]*TokenBucket),
		nodeBuckets:     make(map[string]*TokenBucket),
		keyspaceBuckets: make(map[string]*TokenBucket),
		tableBuckets:    make(map[string]*TokenBucket),
		queryBuckets:    make(map[string]*TokenBucket),
		costBuckets:     make(map[string]*TokenBucket),
		rateLimitStats:  NewRateLimitStats(),
	}

	// Initialize global buckets
	rl.initializeGlobalBuckets()

	// Start periodic tasks
	go rl.runPeriodicTasks()

	return rl
}

// NewRateLimitStats creates new rate limit statistics
func NewRateLimitStats() *RateLimitStats {
	return &RateLimitStats{
		LimitTypeStats: make(map[string]*LimitStats),
		BucketStats:    make(map[string]*BucketStats),
		ClientStats:    make(map[string]*ClientStats),
	}
}

// NewTokenBucket creates a new token bucket
func NewTokenBucket(maxTokens, refillRate int, window time.Duration) *TokenBucket {
	return &TokenBucket{
		tokens:     maxTokens,
		maxTokens:  maxTokens,
		refillRate: refillRate,
		window:     window,
		lastRefill: time.Now(),
	}
}

// initializeGlobalBuckets initializes global rate limiting buckets
func (rl *CassandraRateLimiter) initializeGlobalBuckets() {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	// Global connection limit
	if rl.config.GlobalConnectionLimit > 0 {
		rl.globalBuckets["global_connections"] = NewTokenBucket(
			rl.config.GlobalConnectionLimit,
			rl.config.GlobalConnectionLimit,
			rl.config.ConnectionWindow,
		)
	}

	// Global query limit
	if rl.config.GlobalQueryLimit > 0 {
		rl.globalBuckets["global_queries"] = NewTokenBucket(
			rl.config.GlobalQueryLimit,
			rl.config.GlobalQueryLimit,
			rl.config.QueryWindow,
		)
	}

	// Query type limits
	queryTypeLimits := map[string]int{
		"select": rl.config.SelectQueryLimit,
		"insert": rl.config.InsertQueryLimit,
		"update": rl.config.UpdateQueryLimit,
		"delete": rl.config.DeleteQueryLimit,
		"ddl":    rl.config.DDLQueryLimit,
		"batch":  rl.config.BatchQueryLimit,
	}

	for queryType, limit := range queryTypeLimits {
		if limit > 0 {
			rl.globalBuckets[fmt.Sprintf("query_type_%s", queryType)] = NewTokenBucket(
				limit,
				limit,
				rl.config.QueryWindow,
			)
		}
	}

	// Cost-based limiting
	if rl.config.CostBasedLimiting && rl.config.MaxQueryCost > 0 {
		rl.costBuckets["global_cost"] = NewTokenBucket(
			rl.config.MaxQueryCost,
			rl.config.MaxQueryCost,
			rl.config.CostWindow,
		)
	}
}

// CheckConnectionLimit checks if a connection is allowed
func (rl *CassandraRateLimiter) CheckConnectionLimit(clientAddr net.Addr, nodeID string) (*RateLimitDecision, error) {
	clientIP := extractClientIP(clientAddr)
	
	rl.rateLimitStats.mu.Lock()
	rl.rateLimitStats.TotalRequests++
	rl.rateLimitStats.mu.Unlock()

	// Check global connection limit
	if decision := rl.checkGlobalConnectionLimit(); !decision.Allowed {
		rl.recordDenial("global_connection", decision.Reason, clientIP)
		return decision, nil
	}

	// Check per-client connection limit
	if decision := rl.checkClientConnectionLimit(clientIP); !decision.Allowed {
		rl.recordDenial("client_connection", decision.Reason, clientIP)
		return decision, nil
	}

	// Check per-node connection limit
	if decision := rl.checkNodeConnectionLimit(nodeID); !decision.Allowed {
		rl.recordDenial("node_connection", decision.Reason, clientIP)
		return decision, nil
	}

	// Record successful connection
	rl.recordAllowed("connection", clientIP)

	return &RateLimitDecision{
		Allowed:   true,
		Reason:    "connection allowed",
		LimitType: "connection",
		Policy:    "cassandra_cluster",
	}, nil
}

// CheckQueryLimit checks if a query is allowed
func (rl *CassandraRateLimiter) CheckQueryLimit(clientAddr net.Addr, command *CassandraFrame, nodeID string) (*RateLimitDecision, error) {
	clientIP := extractClientIP(clientAddr)
	
	rl.rateLimitStats.mu.Lock()
	rl.rateLimitStats.TotalRequests++
	rl.rateLimitStats.mu.Unlock()

	// Extract query information
	var queryType QueryType
	var keyspace, table string
	var queryCost int

	if command.Query != nil {
		queryType = command.Query.Type
		keyspace = command.Query.Keyspace
		table = command.Query.Table
		
		// Calculate query cost if cost-based limiting is enabled
		if rl.config.CostBasedLimiting {
			queryCost = rl.calculateQueryCost(command.Query)
		}
	}

	// Check global query limit
	if decision := rl.checkGlobalQueryLimit(); !decision.Allowed {
		rl.recordDenial("global_query", decision.Reason, clientIP)
		return decision, nil
	}

	// Check per-client query limit
	if decision := rl.checkClientQueryLimit(clientIP); !decision.Allowed {
		rl.recordDenial("client_query", decision.Reason, clientIP)
		return decision, nil
	}

	// Check per-node query limit
	if decision := rl.checkNodeQueryLimit(nodeID); !decision.Allowed {
		rl.recordDenial("node_query", decision.Reason, clientIP)
		return decision, nil
	}

	// Check query type limits
	if decision := rl.checkQueryTypeLimit(queryType); !decision.Allowed {
		rl.recordDenial("query_type", decision.Reason, clientIP)
		return decision, nil
	}

	// Check keyspace limits
	if keyspace != "" {
		if decision := rl.checkKeyspaceLimit(keyspace); !decision.Allowed {
			rl.recordDenial("keyspace", decision.Reason, clientIP)
			return decision, nil
		}
	}

	// Check table limits
	if table != "" {
		if decision := rl.checkTableLimit(keyspace, table); !decision.Allowed {
			rl.recordDenial("table", decision.Reason, clientIP)
			return decision, nil
		}
	}

	// Check query pattern limits
	if command.Query != nil {
		if decision := rl.checkQueryPatternLimit(command.Query.Statement); !decision.Allowed {
			rl.recordDenial("query_pattern", decision.Reason, clientIP)
			return decision, nil
		}
	}

	// Check consistency level limits
	if decision := rl.checkConsistencyLevelLimit(command.ConsistencyLevel); !decision.Allowed {
		rl.recordDenial("consistency_level", decision.Reason, clientIP)
		return decision, nil
	}

	// Check cost-based limits
	if rl.config.CostBasedLimiting && queryCost > 0 {
		if decision := rl.checkCostLimit(queryCost); !decision.Allowed {
			rl.recordDenial("query_cost", decision.Reason, clientIP)
			decision.Cost = queryCost
			return decision, nil
		}
	}

	// Record successful query
	rl.recordAllowed("query", clientIP)

	return &RateLimitDecision{
		Allowed:    true,
		Reason:     "query allowed",
		LimitType:  "query",
		Policy:     "cassandra_cluster",
		Cost:       queryCost,
		TokensUsed: 1,
	}, nil
}

// checkGlobalConnectionLimit checks global connection limits
func (rl *CassandraRateLimiter) checkGlobalConnectionLimit() *RateLimitDecision {
	rl.mu.RLock()
	bucket, exists := rl.globalBuckets["global_connections"]
	rl.mu.RUnlock()

	if !exists || !rl.config.StrictEnforcement {
		return &RateLimitDecision{Allowed: true}
	}

	if !bucket.TryConsume(1) {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     "global connection limit exceeded",
			RetryAfter: rl.calculateRetryAfter(bucket),
			LimitType:  "global_connection",
			Policy:     "cassandra_cluster",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkClientConnectionLimit checks per-client connection limits
func (rl *CassandraRateLimiter) checkClientConnectionLimit(clientIP string) *RateLimitDecision {
	if rl.config.PerClientConnectionLimit <= 0 {
		return &RateLimitDecision{Allowed: true}
	}

	bucket := rl.getOrCreateClientBucket(clientIP, "connection")
	if !bucket.TryConsume(1) {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("client connection limit exceeded for %s", clientIP),
			RetryAfter: rl.calculateRetryAfter(bucket),
			LimitType:  "client_connection",
			Policy:     "cassandra_cluster",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkNodeConnectionLimit checks per-node connection limits
func (rl *CassandraRateLimiter) checkNodeConnectionLimit(nodeID string) *RateLimitDecision {
	if rl.config.PerNodeConnectionLimit <= 0 {
		return &RateLimitDecision{Allowed: true}
	}

	bucket := rl.getOrCreateNodeBucket(nodeID, "connection")
	if !bucket.TryConsume(1) {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("node connection limit exceeded for %s", nodeID),
			RetryAfter: rl.calculateRetryAfter(bucket),
			LimitType:  "node_connection",
			Policy:     "cassandra_cluster",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkGlobalQueryLimit checks global query limits
func (rl *CassandraRateLimiter) checkGlobalQueryLimit() *RateLimitDecision {
	rl.mu.RLock()
	bucket, exists := rl.globalBuckets["global_queries"]
	rl.mu.RUnlock()

	if !exists || !rl.config.StrictEnforcement {
		return &RateLimitDecision{Allowed: true}
	}

	if !bucket.TryConsume(1) {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     "global query limit exceeded",
			RetryAfter: rl.calculateRetryAfter(bucket),
			LimitType:  "global_query",
			Policy:     "cassandra_cluster",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkClientQueryLimit checks per-client query limits
func (rl *CassandraRateLimiter) checkClientQueryLimit(clientIP string) *RateLimitDecision {
	if rl.config.PerClientQueryLimit <= 0 {
		return &RateLimitDecision{Allowed: true}
	}

	bucket := rl.getOrCreateClientBucket(clientIP, "query")
	if !bucket.TryConsume(1) {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("client query limit exceeded for %s", clientIP),
			RetryAfter: rl.calculateRetryAfter(bucket),
			LimitType:  "client_query",
			Policy:     "cassandra_cluster",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkNodeQueryLimit checks per-node query limits
func (rl *CassandraRateLimiter) checkNodeQueryLimit(nodeID string) *RateLimitDecision {
	if rl.config.PerNodeQueryLimit <= 0 {
		return &RateLimitDecision{Allowed: true}
	}

	bucket := rl.getOrCreateNodeBucket(nodeID, "query")
	if !bucket.TryConsume(1) {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("node query limit exceeded for %s", nodeID),
			RetryAfter: rl.calculateRetryAfter(bucket),
			LimitType:  "node_query",
			Policy:     "cassandra_cluster",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkQueryTypeLimit checks query type specific limits
func (rl *CassandraRateLimiter) checkQueryTypeLimit(queryType QueryType) *RateLimitDecision {
	var bucketKey string
	var limitName string

	switch queryType {
	case QueryTypeSelect:
		bucketKey = "query_type_select"
		limitName = "SELECT query"
	case QueryTypeInsert:
		bucketKey = "query_type_insert"
		limitName = "INSERT query"
	case QueryTypeUpdate:
		bucketKey = "query_type_update"
		limitName = "UPDATE query"
	case QueryTypeDelete:
		bucketKey = "query_type_delete"
		limitName = "DELETE query"
	case QueryTypeBatch:
		bucketKey = "query_type_batch"
		limitName = "BATCH query"
	default:
		if queryType.IsDDLQuery() {
			bucketKey = "query_type_ddl"
			limitName = "DDL query"
		} else {
			return &RateLimitDecision{Allowed: true}
		}
	}

	rl.mu.RLock()
	bucket, exists := rl.globalBuckets[bucketKey]
	rl.mu.RUnlock()

	if !exists {
		return &RateLimitDecision{Allowed: true}
	}

	if !bucket.TryConsume(1) {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("%s limit exceeded", limitName),
			RetryAfter: rl.calculateRetryAfter(bucket),
			LimitType:  "query_type",
			Policy:     "cassandra_cluster",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkKeyspaceLimit checks keyspace specific limits
func (rl *CassandraRateLimiter) checkKeyspaceLimit(keyspace string) *RateLimitDecision {
	limit, exists := rl.config.KeyspaceLimits[keyspace]
	if !exists {
		return &RateLimitDecision{Allowed: true}
	}

	bucket := rl.getOrCreateKeyspaceBucket(keyspace, limit)
	if !bucket.TryConsume(1) {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("keyspace limit exceeded for %s", keyspace),
			RetryAfter: rl.calculateRetryAfter(bucket),
			LimitType:  "keyspace",
			Policy:     "cassandra_cluster",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkTableLimit checks table specific limits
func (rl *CassandraRateLimiter) checkTableLimit(keyspace, table string) *RateLimitDecision {
	tableKey := fmt.Sprintf("%s.%s", keyspace, table)
	limit, exists := rl.config.TableLimits[table]
	if !exists {
		limit, exists = rl.config.TableLimits[tableKey]
		if !exists {
			return &RateLimitDecision{Allowed: true}
		}
	}

	bucket := rl.getOrCreateTableBucket(tableKey, limit)
	if !bucket.TryConsume(1) {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("table limit exceeded for %s", tableKey),
			RetryAfter: rl.calculateRetryAfter(bucket),
			LimitType:  "table",
			Policy:     "cassandra_cluster",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkQueryPatternLimit checks query pattern limits
func (rl *CassandraRateLimiter) checkQueryPatternLimit(query string) *RateLimitDecision {
	for pattern, limit := range rl.config.QueryPatternLimits {
		matches := false
		
		if strings.HasPrefix(pattern, "REGEX:") {
			// Regex pattern matching would be implemented here
			// For now, simple string contains check
			regexPattern := strings.TrimPrefix(pattern, "REGEX:")
			matches = strings.Contains(strings.ToUpper(query), strings.ToUpper(regexPattern))
		} else {
			// Exact match or simple pattern
			matches = strings.Contains(strings.ToUpper(query), strings.ToUpper(pattern))
		}
		
		if matches {
			bucket := rl.getOrCreateQueryBucket(pattern, limit)
			if !bucket.TryConsume(1) {
				return &RateLimitDecision{
					Allowed:    false,
					Reason:     fmt.Sprintf("query pattern limit exceeded for pattern: %s", pattern),
					RetryAfter: rl.calculateRetryAfter(bucket),
					LimitType:  "query_pattern",
					Policy:     "cassandra_cluster",
				}
			}
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkConsistencyLevelLimit checks consistency level limits
func (rl *CassandraRateLimiter) checkConsistencyLevelLimit(consistencyLevel ConsistencyLevel) *RateLimitDecision {
	limit, exists := rl.config.ConsistencyLevelLimits[consistencyLevel]
	if !exists {
		return &RateLimitDecision{Allowed: true}
	}

	bucketKey := fmt.Sprintf("consistency_%s", consistencyLevel.String())
	bucket := rl.getOrCreateGlobalBucket(bucketKey, limit, rl.config.QueryWindow)
	
	if !bucket.TryConsume(1) {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("consistency level limit exceeded for %s", consistencyLevel.String()),
			RetryAfter: rl.calculateRetryAfter(bucket),
			LimitType:  "consistency_level",
			Policy:     "cassandra_cluster",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkCostLimit checks cost-based limits
func (rl *CassandraRateLimiter) checkCostLimit(cost int) *RateLimitDecision {
	rl.mu.RLock()
	bucket, exists := rl.costBuckets["global_cost"]
	rl.mu.RUnlock()

	if !exists {
		return &RateLimitDecision{Allowed: true}
	}

	if !bucket.TryConsume(cost) {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("query cost limit exceeded (cost: %d)", cost),
			RetryAfter: rl.calculateRetryAfter(bucket),
			LimitType:  "query_cost",
			Policy:     "cassandra_cluster",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// calculateQueryCost calculates the cost of a query
func (rl *CassandraRateLimiter) calculateQueryCost(query *CQLQuery) int {
	baseCost := map[QueryType]int{
		QueryTypeSelect:                 1,
		QueryTypeInsert:                 2,
		QueryTypeUpdate:                 3,
		QueryTypeDelete:                 3,
		QueryTypeCreateKeyspace:         10,
		QueryTypeCreateTable:            10,
		QueryTypeCreateIndex:            15,
		QueryTypeCreateMaterializedView: 20,
		QueryTypeDropKeyspace:           15,
		QueryTypeDropTable:              15,
		QueryTypeTruncate:               10,
		QueryTypeBatch:                  5,
	}

	cost := baseCost[query.Type]
	if cost == 0 {
		cost = 1
	}

	// Analyze query complexity
	statement := strings.ToUpper(query.Statement)

	// Complex operations increase cost
	if strings.Contains(statement, " JOIN ") {
		cost *= 3
	}
	if strings.Contains(statement, " GROUP BY ") {
		cost *= 2
	}
	if strings.Contains(statement, " ORDER BY ") {
		cost *= 2
	}
	if strings.Contains(statement, " ALLOW FILTERING") {
		cost *= 5 // ALLOW FILTERING is very expensive in Cassandra
	}
	if strings.Contains(statement, "COUNT(") {
		cost *= 2
	}
	if strings.Contains(statement, " WHERE ") && !strings.Contains(statement, " TOKEN(") {
		cost *= 2 // Non-token aware queries are more expensive
	}

	return cost
}

// Helper methods for bucket management

func (rl *CassandraRateLimiter) getOrCreateClientBucket(clientIP, bucketType string) *TokenBucket {
	key := fmt.Sprintf("client_%s_%s", clientIP, bucketType)
	
	rl.mu.RLock()
	bucket, exists := rl.clientBuckets[key]
	rl.mu.RUnlock()
	
	if !exists {
		var limit int
		var window time.Duration
		
		if bucketType == "connection" {
			limit = rl.config.PerClientConnectionLimit
			window = rl.config.ConnectionWindow
		} else {
			limit = rl.config.PerClientQueryLimit
			window = rl.config.QueryWindow
		}
		
		bucket = NewTokenBucket(limit, limit, window)
		
		rl.mu.Lock()
		rl.clientBuckets[key] = bucket
		rl.mu.Unlock()
	}
	
	return bucket
}

func (rl *CassandraRateLimiter) getOrCreateNodeBucket(nodeID, bucketType string) *TokenBucket {
	key := fmt.Sprintf("node_%s_%s", nodeID, bucketType)
	
	rl.mu.RLock()
	bucket, exists := rl.nodeBuckets[key]
	rl.mu.RUnlock()
	
	if !exists {
		var limit int
		var window time.Duration
		
		if bucketType == "connection" {
			limit = rl.config.PerNodeConnectionLimit
			window = rl.config.ConnectionWindow
		} else {
			limit = rl.config.PerNodeQueryLimit
			window = rl.config.QueryWindow
		}
		
		bucket = NewTokenBucket(limit, limit, window)
		
		rl.mu.Lock()
		rl.nodeBuckets[key] = bucket
		rl.mu.Unlock()
	}
	
	return bucket
}

func (rl *CassandraRateLimiter) getOrCreateKeyspaceBucket(keyspace string, limit int) *TokenBucket {
	rl.mu.RLock()
	bucket, exists := rl.keyspaceBuckets[keyspace]
	rl.mu.RUnlock()
	
	if !exists {
		bucket = NewTokenBucket(limit, limit, rl.config.QueryWindow)
		
		rl.mu.Lock()
		rl.keyspaceBuckets[keyspace] = bucket
		rl.mu.Unlock()
	}
	
	return bucket
}

func (rl *CassandraRateLimiter) getOrCreateTableBucket(tableKey string, limit int) *TokenBucket {
	rl.mu.RLock()
	bucket, exists := rl.tableBuckets[tableKey]
	rl.mu.RUnlock()
	
	if !exists {
		bucket = NewTokenBucket(limit, limit, rl.config.QueryWindow)
		
		rl.mu.Lock()
		rl.tableBuckets[tableKey] = bucket
		rl.mu.Unlock()
	}
	
	return bucket
}

func (rl *CassandraRateLimiter) getOrCreateQueryBucket(pattern string, limit int) *TokenBucket {
	rl.mu.RLock()
	bucket, exists := rl.queryBuckets[pattern]
	rl.mu.RUnlock()
	
	if !exists {
		bucket = NewTokenBucket(limit, limit, rl.config.QueryWindow)
		
		rl.mu.Lock()
		rl.queryBuckets[pattern] = bucket
		rl.mu.Unlock()
	}
	
	return bucket
}

func (rl *CassandraRateLimiter) getOrCreateGlobalBucket(key string, limit int, window time.Duration) *TokenBucket {
	rl.mu.RLock()
	bucket, exists := rl.globalBuckets[key]
	rl.mu.RUnlock()
	
	if !exists {
		bucket = NewTokenBucket(limit, limit, window)
		
		rl.mu.Lock()
		rl.globalBuckets[key] = bucket
		rl.mu.Unlock()
	}
	
	return bucket
}

// calculateRetryAfter calculates when to retry based on bucket state
func (rl *CassandraRateLimiter) calculateRetryAfter(bucket *TokenBucket) time.Duration {
	bucket.mu.Lock()
	defer bucket.mu.Unlock()
	
	if bucket.refillRate <= 0 {
		return time.Minute // Default retry after 1 minute
	}
	
	// Calculate time until next token is available
	timePerToken := bucket.window / time.Duration(bucket.refillRate)
	timeSinceRefill := time.Since(bucket.lastRefill)
	nextRefill := timePerToken - timeSinceRefill
	
	if nextRefill <= 0 {
		return time.Second // Try again in 1 second
	}
	
	return nextRefill
}

// recordDenial records a rate limit denial
func (rl *CassandraRateLimiter) recordDenial(limitType, reason, clientIP string) {
	rl.rateLimitStats.mu.Lock()
	defer rl.rateLimitStats.mu.Unlock()
	
	rl.rateLimitStats.DeniedRequests++
	
	if strings.Contains(limitType, "connection") {
		rl.rateLimitStats.ConnectionDenials++
	} else {
		rl.rateLimitStats.QueryDenials++
	}
	
	// Update limit type stats
	if rl.rateLimitStats.LimitTypeStats[limitType] == nil {
		rl.rateLimitStats.LimitTypeStats[limitType] = &LimitStats{}
	}
	stats := rl.rateLimitStats.LimitTypeStats[limitType]
	stats.Requests++
	stats.Denied++
	stats.LastDenial = time.Now()
	
	// Update client stats
	if rl.rateLimitStats.ClientStats[clientIP] == nil {
		rl.rateLimitStats.ClientStats[clientIP] = &ClientStats{
			FirstSeen: time.Now(),
		}
	}
	clientStats := rl.rateLimitStats.ClientStats[clientIP]
	clientStats.TotalRequests++
	clientStats.DeniedRequests++
	clientStats.LastActivity = time.Now()
}

// recordAllowed records a successful request
func (rl *CassandraRateLimiter) recordAllowed(requestType, clientIP string) {
	rl.rateLimitStats.mu.Lock()
	defer rl.rateLimitStats.mu.Unlock()
	
	rl.rateLimitStats.AllowedRequests++
	
	// Update client stats
	if rl.rateLimitStats.ClientStats[clientIP] == nil {
		rl.rateLimitStats.ClientStats[clientIP] = &ClientStats{
			FirstSeen: time.Now(),
		}
	}
	clientStats := rl.rateLimitStats.ClientStats[clientIP]
	clientStats.TotalRequests++
	clientStats.AllowedRequests++
	clientStats.LastActivity = time.Now()
}

// GetStats returns rate limiting statistics
func (rl *CassandraRateLimiter) GetStats() *RateLimitStats {
	rl.rateLimitStats.mu.RLock()
	defer rl.rateLimitStats.mu.RUnlock()
	
	// Update bucket stats
	rl.updateBucketStats()
	
	// Return a copy of the stats
	statsCopy := &RateLimitStats{
		TotalRequests:     rl.rateLimitStats.TotalRequests,
		AllowedRequests:   rl.rateLimitStats.AllowedRequests,
		DeniedRequests:    rl.rateLimitStats.DeniedRequests,
		ConnectionDenials: rl.rateLimitStats.ConnectionDenials,
		QueryDenials:      rl.rateLimitStats.QueryDenials,
		LimitTypeStats:    make(map[string]*LimitStats),
		BucketStats:       make(map[string]*BucketStats),
		ClientStats:       make(map[string]*ClientStats),
	}
	
	// Copy nested maps
	for k, v := range rl.rateLimitStats.LimitTypeStats {
		statsCopy.LimitTypeStats[k] = &LimitStats{
			Requests:   v.Requests,
			Allowed:    v.Allowed,
			Denied:     v.Denied,
			LastDenial: v.LastDenial,
		}
	}
	
	for k, v := range rl.rateLimitStats.BucketStats {
		statsCopy.BucketStats[k] = &BucketStats{
			Tokens:        v.Tokens,
			MaxTokens:     v.MaxTokens,
			RefillRate:    v.RefillRate,
			LastRefill:    v.LastRefill,
			TotalRefills:  v.TotalRefills,
			TotalRequests: v.TotalRequests,
		}
	}
	
	for k, v := range rl.rateLimitStats.ClientStats {
		statsCopy.ClientStats[k] = &ClientStats{
			TotalRequests:   v.TotalRequests,
			AllowedRequests: v.AllowedRequests,
			DeniedRequests:  v.DeniedRequests,
			LastActivity:    v.LastActivity,
			FirstSeen:       v.FirstSeen,
		}
	}
	
	return statsCopy
}

// updateBucketStats updates bucket statistics
func (rl *CassandraRateLimiter) updateBucketStats() {
	rl.mu.RLock()
	defer rl.mu.RUnlock()
	
	// Update global bucket stats
	for key, bucket := range rl.globalBuckets {
		bucket.mu.Lock()
		rl.rateLimitStats.BucketStats[key] = &BucketStats{
			Tokens:     bucket.tokens,
			MaxTokens:  bucket.maxTokens,
			RefillRate: bucket.refillRate,
			LastRefill: bucket.lastRefill,
		}
		bucket.mu.Unlock()
	}
	
	// Update client bucket stats
	for key, bucket := range rl.clientBuckets {
		bucket.mu.Lock()
		rl.rateLimitStats.BucketStats[key] = &BucketStats{
			Tokens:     bucket.tokens,
			MaxTokens:  bucket.maxTokens,
			RefillRate: bucket.refillRate,
			LastRefill: bucket.lastRefill,
		}
		bucket.mu.Unlock()
	}
	
	// Update other bucket types...
}

// runPeriodicTasks runs periodic maintenance tasks
func (rl *CassandraRateLimiter) runPeriodicTasks() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	
	for range ticker.C {
		rl.performMaintenance()
	}
}

// performMaintenance performs periodic maintenance
func (rl *CassandraRateLimiter) performMaintenance() {
	// Refill all buckets
	rl.refillAllBuckets()
	
	// Clean up old client stats
	rl.cleanupOldClientStats()
}

// refillAllBuckets refills all token buckets
func (rl *CassandraRateLimiter) refillAllBuckets() {
	rl.mu.RLock()
	defer rl.mu.RUnlock()
	
	bucketMaps := []map[string]*TokenBucket{
		rl.globalBuckets,
		rl.clientBuckets,
		rl.nodeBuckets,
		rl.keyspaceBuckets,
		rl.tableBuckets,
		rl.queryBuckets,
		rl.costBuckets,
	}
	
	for _, bucketMap := range bucketMaps {
		for _, bucket := range bucketMap {
			bucket.Refill()
		}
	}
}

// cleanupOldClientStats removes old client statistics
func (rl *CassandraRateLimiter) cleanupOldClientStats() {
	rl.rateLimitStats.mu.Lock()
	defer rl.rateLimitStats.mu.Unlock()
	
	cutoff := time.Now().Add(-24 * time.Hour) // Keep stats for 24 hours
	
	for clientIP, stats := range rl.rateLimitStats.ClientStats {
		if stats.LastActivity.Before(cutoff) {
			delete(rl.rateLimitStats.ClientStats, clientIP)
		}
	}
}

// Token bucket methods

// TryConsume tries to consume tokens from the bucket
func (tb *TokenBucket) TryConsume(tokens int) bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	
	tb.refill()
	
	if tb.tokens >= tokens {
		tb.tokens -= tokens
		return true
	}
	
	return false
}

// Refill refills the token bucket based on elapsed time
func (tb *TokenBucket) Refill() {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	
	tb.refill()
}

// refill internal method to refill tokens
func (tb *TokenBucket) refill() {
	now := time.Now()
	elapsed := now.Sub(tb.lastRefill)
	
	if elapsed >= tb.window {
		// Refill completely
		tb.tokens = tb.maxTokens
		tb.lastRefill = now
	} else {
		// Partial refill based on elapsed time
		tokensToAdd := int(float64(tb.refillRate) * elapsed.Seconds() / tb.window.Seconds())
		tb.tokens = min(tb.tokens+tokensToAdd, tb.maxTokens)
		
		if tokensToAdd > 0 {
			tb.lastRefill = now
		}
	}
}

// Helper functions

func extractClientIP(addr net.Addr) string {
	if tcpAddr, ok := addr.(*net.TCPAddr); ok {
		return tcpAddr.IP.String()
	}
	return addr.String()
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}