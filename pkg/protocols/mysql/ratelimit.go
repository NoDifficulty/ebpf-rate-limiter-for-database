package mysql

import (
	"fmt"
	"net"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// MySQLRateLimiter implements MySQL-specific rate limiting
type MySQLRateLimiter struct {
	// Core components
	clusterManager   *ClusterManager
	connectionRouter *ConnectionRouter
	
	// Rate limiting policies
	policies         map[string]*RateLimitPolicy
	globalPolicy     *RateLimitPolicy
	
	// Token buckets for rate limiting
	tokenBuckets     map[string]*TokenBucket
	
	// Query tracking
	queryLimits      map[string]*QueryLimit
	
	// Database and table limits
	databaseLimits   map[string]*DatabaseLimit
	tableLimits      map[string]*TableLimit
	
	// Synchronization
	mu               sync.RWMutex
	
	// Configuration
	config           *RateLimitConfig
}

// TokenBucket represents a token bucket for rate limiting
type TokenBucket struct {
	Capacity      int           `json:"capacity"`
	Tokens        int           `json:"tokens"`
	RefillRate    int           `json:"refill_rate"`
	LastRefill    time.Time     `json:"last_refill"`
	mu            sync.Mutex
}

// QueryLimit tracks query-specific limits
type QueryLimit struct {
	QueryType         QueryType         `json:"query_type"`
	QueryPattern      string            `json:"query_pattern"`
	Limit             int               `json:"limit"`
	Window            time.Duration     `json:"window"`
	Current           int               `json:"current"`
	WindowStart       time.Time         `json:"window_start"`
	BurstAllowed      int               `json:"burst_allowed"`
	Priority          int               `json:"priority"`
	Cost              int               `json:"cost"`
	mu                sync.Mutex
}

// DatabaseLimit tracks database-specific limits
type DatabaseLimit struct {
	DatabaseName      string            `json:"database_name"`
	ConnectionLimit   int               `json:"connection_limit"`
	QueryLimit        int               `json:"query_limit"`
	CurrentConnections int              `json:"current_connections"`
	CurrentQueries    int               `json:"current_queries"`
	Window            time.Duration     `json:"window"`
	WindowStart       time.Time         `json:"window_start"`
	mu                sync.Mutex
}

// TableLimit tracks table-specific limits
type TableLimit struct {
	DatabaseName      string            `json:"database_name"`
	TableName         string            `json:"table_name"`
	QueryLimit        int               `json:"query_limit"`
	Current           int               `json:"current"`
	Window            time.Duration     `json:"window"`
	WindowStart       time.Time         `json:"window_start"`
	ReadLimit         int               `json:"read_limit"`
	WriteLimit        int               `json:"write_limit"`
	mu                sync.Mutex
}

// RateLimitDecision represents a rate limiting decision
type RateLimitDecision struct {
	Allowed       bool              `json:"allowed"`
	Reason        string            `json:"reason"`
	RetryAfter    time.Duration     `json:"retry_after"`
	TokensLeft    int               `json:"tokens_left"`
	LimitType     string            `json:"limit_type"`
	Policy        string            `json:"policy"`
	QueryType     QueryType         `json:"query_type"`
	Cost          int               `json:"cost"`
	Details       map[string]interface{} `json:"details"`
}

// RateLimitPolicy represents a custom rate limiting policy
type RateLimitPolicy struct {
	Name             string        `json:"name"`
	MaxConnections   int           `json:"max_connections"`
	RateLimit        int           `json:"rate_limit"`
	BurstLimit       int           `json:"burst_limit"`
	WindowSize       time.Duration `json:"window_size"`
	Priority         int           `json:"priority"`
	ClientPatterns   []string      `json:"client_patterns"`
	DatabasePatterns []string      `json:"database_patterns"`
	QueryPatterns    []string      `json:"query_patterns"`
	TablePatterns    []string      `json:"table_patterns"`
	QueryTypes       []QueryType   `json:"query_types"`
	TimeRestrictions *TimeRestriction `json:"time_restrictions,omitempty"`
}

// TimeRestriction represents time-based restrictions
type TimeRestriction struct {
	AllowedHours []int `json:"allowed_hours"`
	AllowedDays  []int `json:"allowed_days"`
	Timezone     string `json:"timezone"`
}

// NewMySQLRateLimiter creates a new MySQL rate limiter
func NewMySQLRateLimiter(clusterManager *ClusterManager, router *ConnectionRouter, config *RateLimitConfig) *MySQLRateLimiter {
	if config == nil {
		config = DefaultRateLimitConfig()
	}

	limiter := &MySQLRateLimiter{
		clusterManager:   clusterManager,
		connectionRouter: router,
		policies:         make(map[string]*RateLimitPolicy),
		tokenBuckets:     make(map[string]*TokenBucket),
		queryLimits:      make(map[string]*QueryLimit),
		databaseLimits:   make(map[string]*DatabaseLimit),
		tableLimits:      make(map[string]*TableLimit),
		config:           config,
		globalPolicy:     DefaultGlobalPolicy(),
	}

	// Initialize global token bucket
	limiter.tokenBuckets["global"] = NewTokenBucket(
		config.GlobalConnectionLimit,
		config.GlobalConnectionLimit,
		config.ConnectionBurst,
	)

	// Initialize database limits
	for dbName, limit := range config.DatabaseLimits {
		limiter.databaseLimits[dbName] = &DatabaseLimit{
			DatabaseName:   dbName,
			ConnectionLimit: limit,
			QueryLimit:     limit * 10, // Default query limit
			Window:         config.QueryWindow,
			WindowStart:    time.Now(),
		}
	}

	// Initialize table limits
	for tableName, limit := range config.TableLimits {
		limiter.tableLimits[tableName] = &TableLimit{
			TableName:   tableName,
			QueryLimit:  limit,
			Window:      config.QueryWindow,
			WindowStart: time.Now(),
		}
	}

	return limiter
}

// DefaultGlobalPolicy returns the default global rate limiting policy
func DefaultGlobalPolicy() *RateLimitPolicy {
	return &RateLimitPolicy{
		Name:           "global",
		MaxConnections: 10000,
		RateLimit:      1000,
		BurstLimit:     2000,
		WindowSize:     time.Minute,
		Priority:       0,
	}
}

// NewTokenBucket creates a new token bucket
func NewTokenBucket(capacity, refillRate, initialTokens int) *TokenBucket {
	return &TokenBucket{
		Capacity:   capacity,
		Tokens:     initialTokens,
		RefillRate: refillRate,
		LastRefill: time.Now(),
	}
}

// CheckConnectionLimit checks if a new connection is allowed
func (mrl *MySQLRateLimiter) CheckConnectionLimit(clientAddr net.Addr, targetNode string) (*RateLimitDecision, error) {
	mrl.mu.RLock()
	defer mrl.mu.RUnlock()

	// Check global connection limit
	if decision := mrl.checkGlobalConnectionLimit(); !decision.Allowed {
		return decision, nil
	}

	// Check per-client connection limit
	if decision := mrl.checkPerClientConnectionLimit(clientAddr); !decision.Allowed {
		return decision, nil
	}

	// Check per-node connection limit
	if targetNode != "" {
		if decision := mrl.checkPerNodeConnectionLimit(targetNode); !decision.Allowed {
			return decision, nil
		}
	}

	// Check custom policies
	if decision := mrl.checkCustomPolicies(clientAddr, "", "", ""); !decision.Allowed {
		return decision, nil
	}

	return &RateLimitDecision{
		Allowed:    true,
		Reason:     "connection allowed",
		LimitType:  "connection",
		Policy:     "default",
		TokensLeft: mrl.getTokensLeft("global"),
	}, nil
}

// CheckQueryLimit checks if a query is allowed
func (mrl *MySQLRateLimiter) CheckQueryLimit(clientAddr net.Addr, command *MySQLCommand, targetNode string) (*RateLimitDecision, error) {
	mrl.mu.RLock()
	defer mrl.mu.RUnlock()

	if command == nil {
		return &RateLimitDecision{
			Allowed:   false,
			Reason:    "empty command",
			LimitType: "query",
		}, nil
	}

	queryType := command.QueryType
	
	// Check global query limit
	if decision := mrl.checkGlobalQueryLimit(queryType); !decision.Allowed {
		return decision, nil
	}

	// Check per-client query limit
	if decision := mrl.checkPerClientQueryLimit(clientAddr, queryType); !decision.Allowed {
		return decision, nil
	}

	// Check per-node query limit
	if targetNode != "" {
		if decision := mrl.checkPerNodeQueryLimit(targetNode, queryType); !decision.Allowed {
			return decision, nil
		}
	}

	// Check query-type specific limits
	if decision := mrl.checkQueryTypeLimit(queryType); !decision.Allowed {
		return decision, nil
	}

	// Check database-specific limits
	if command.Database != "" {
		if decision := mrl.checkDatabaseLimits(command.Database, queryType); !decision.Allowed {
			return decision, nil
		}
	}

	// Check table-specific limits
	if command.Table != "" {
		if decision := mrl.checkTableLimits(command.Database, command.Table, queryType); !decision.Allowed {
			return decision, nil
		}
	}

	// Check query pattern limits
	if command.Query != "" {
		if decision := mrl.checkQueryPatternLimits(command.Query, queryType); !decision.Allowed {
			return decision, nil
		}
	}

	// Check cost-based limits
	if mrl.config.CostBasedLimiting {
		cost := mrl.calculateQueryCost(command)
		if decision := mrl.checkCostBasedLimits(clientAddr, cost); !decision.Allowed {
			decision.Cost = cost
			return decision, nil
		}
	}

	// Check custom policies
	if decision := mrl.checkCustomPolicies(clientAddr, command.Database, command.Table, command.Query); !decision.Allowed {
		return decision, nil
	}

	return &RateLimitDecision{
		Allowed:    true,
		Reason:     "query allowed",
		LimitType:  "query",
		QueryType:  queryType,
		Policy:     "default",
	}, nil
}

// checkGlobalConnectionLimit checks global connection limits
func (mrl *MySQLRateLimiter) checkGlobalConnectionLimit() *RateLimitDecision {
	bucket := mrl.tokenBuckets["global"]
	if bucket == nil {
		return &RateLimitDecision{Allowed: true}
	}

	if !bucket.TakeToken() {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     "global connection limit exceeded",
			RetryAfter: time.Second,
			LimitType:  "global_connection",
			Policy:     "global",
		}
	}

	return &RateLimitDecision{
		Allowed:    true,
		TokensLeft: bucket.Tokens,
	}
}

// checkPerClientConnectionLimit checks per-client connection limits
func (mrl *MySQLRateLimiter) checkPerClientConnectionLimit(clientAddr net.Addr) *RateLimitDecision {
	clientKey := "client_conn_" + clientAddr.String()
	
	bucket, exists := mrl.tokenBuckets[clientKey]
	if !exists {
		bucket = NewTokenBucket(
			mrl.config.PerClientConnectionLimit,
			mrl.config.PerClientConnectionLimit/60, // refill rate per second
			mrl.config.PerClientConnectionLimit,
		)
		mrl.tokenBuckets[clientKey] = bucket
	}

	if !bucket.TakeToken() {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("per-client connection limit exceeded for %s", clientAddr.String()),
			RetryAfter: time.Second * 5,
			LimitType:  "per_client_connection",
			Policy:     "per_client",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkPerNodeConnectionLimit checks per-node connection limits
func (mrl *MySQLRateLimiter) checkPerNodeConnectionLimit(nodeID string) *RateLimitDecision {
	nodeKey := "node_conn_" + nodeID
	
	bucket, exists := mrl.tokenBuckets[nodeKey]
	if !exists {
		bucket = NewTokenBucket(
			mrl.config.PerNodeConnectionLimit,
			mrl.config.PerNodeConnectionLimit/60,
			mrl.config.PerNodeConnectionLimit,
		)
		mrl.tokenBuckets[nodeKey] = bucket
	}

	if !bucket.TakeToken() {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("per-node connection limit exceeded for %s", nodeID),
			RetryAfter: time.Second * 3,
			LimitType:  "per_node_connection",
			Policy:     "per_node",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkGlobalQueryLimit checks global query limits
func (mrl *MySQLRateLimiter) checkGlobalQueryLimit(queryType QueryType) *RateLimitDecision {
	limitKey := fmt.Sprintf("global_query_%d", queryType)
	
	limit, exists := mrl.queryLimits[limitKey]
	if !exists {
		limit = &QueryLimit{
			QueryType:    queryType,
			Limit:        mrl.config.GlobalQueryLimit,
			Window:       mrl.config.QueryWindow,
			WindowStart:  time.Now(),
			BurstAllowed: mrl.config.QueryBurst,
		}
		mrl.queryLimits[limitKey] = limit
	}

	return limit.CheckLimit()
}

// checkPerClientQueryLimit checks per-client query limits
func (mrl *MySQLRateLimiter) checkPerClientQueryLimit(clientAddr net.Addr, queryType QueryType) *RateLimitDecision {
	limitKey := fmt.Sprintf("client_query_%s_%d", clientAddr.String(), queryType)
	
	limit, exists := mrl.queryLimits[limitKey]
	if !exists {
		limit = &QueryLimit{
			QueryType:    queryType,
			Limit:        mrl.config.PerClientQueryLimit,
			Window:       mrl.config.QueryWindow,
			WindowStart:  time.Now(),
			BurstAllowed: mrl.config.QueryBurst,
		}
		mrl.queryLimits[limitKey] = limit
	}

	return limit.CheckLimit()
}

// checkPerNodeQueryLimit checks per-node query limits
func (mrl *MySQLRateLimiter) checkPerNodeQueryLimit(nodeID string, queryType QueryType) *RateLimitDecision {
	limitKey := fmt.Sprintf("node_query_%s_%d", nodeID, queryType)
	
	limit, exists := mrl.queryLimits[limitKey]
	if !exists {
		limit = &QueryLimit{
			QueryType:    queryType,
			Limit:        mrl.config.PerNodeQueryLimit,
			Window:       mrl.config.QueryWindow,
			WindowStart:  time.Now(),
			BurstAllowed: mrl.config.QueryBurst,
		}
		mrl.queryLimits[limitKey] = limit
	}

	return limit.CheckLimit()
}

// checkQueryTypeLimit checks query-type specific limits
func (mrl *MySQLRateLimiter) checkQueryTypeLimit(queryType QueryType) *RateLimitDecision {
	var limit int
	
	switch queryType {
	case QueryTypeSelect, QueryTypeShow, QueryTypeDescribe, QueryTypeExplain:
		limit = mrl.config.SelectQueryLimit
	case QueryTypeInsert, QueryTypeReplace:
		limit = mrl.config.InsertQueryLimit
	case QueryTypeUpdate:
		limit = mrl.config.UpdateQueryLimit
	case QueryTypeDelete, QueryTypeTruncate:
		limit = mrl.config.DeleteQueryLimit
	case QueryTypeCreate, QueryTypeDrop, QueryTypeAlter:
		limit = mrl.config.DDLQueryLimit
	case QueryTypeSet, QueryTypeUse, QueryTypeCall:
		limit = mrl.config.AdminQueryLimit
	default:
		return &RateLimitDecision{Allowed: true}
	}

	limitKey := fmt.Sprintf("type_query_%d", queryType)
	queryLimit, exists := mrl.queryLimits[limitKey]
	if !exists {
		queryLimit = &QueryLimit{
			QueryType:    queryType,
			Limit:        limit,
			Window:       mrl.config.QueryWindow,
			WindowStart:  time.Now(),
			BurstAllowed: mrl.config.QueryBurst,
		}
		mrl.queryLimits[limitKey] = queryLimit
	}

	return queryLimit.CheckLimit()
}

// checkDatabaseLimits checks database-specific limits
func (mrl *MySQLRateLimiter) checkDatabaseLimits(database string, queryType QueryType) *RateLimitDecision {
	dbLimit, exists := mrl.databaseLimits[database]
	if !exists {
		// Check if there's a pattern match
		for pattern, limit := range mrl.config.DatabaseLimits {
			if mrl.matchesPattern(database, pattern) {
				dbLimit = &DatabaseLimit{
					DatabaseName: database,
					QueryLimit:   limit,
					Window:       mrl.config.QueryWindow,
					WindowStart:  time.Now(),
				}
				mrl.databaseLimits[database] = dbLimit
				break
			}
		}
		
		if dbLimit == nil {
			return &RateLimitDecision{Allowed: true}
		}
	}

	return dbLimit.CheckLimit(queryType)
}

// checkTableLimits checks table-specific limits
func (mrl *MySQLRateLimiter) checkTableLimits(database, table string, queryType QueryType) *RateLimitDecision {
	tableKey := fmt.Sprintf("%s.%s", database, table)
	
	tableLimit, exists := mrl.tableLimits[tableKey]
	if !exists {
		// Check if there's a pattern match
		for pattern, limit := range mrl.config.TableLimits {
			if mrl.matchesPattern(table, pattern) || mrl.matchesPattern(tableKey, pattern) {
				tableLimit = &TableLimit{
					DatabaseName: database,
					TableName:    table,
					QueryLimit:   limit,
					Window:       mrl.config.QueryWindow,
					WindowStart:  time.Now(),
				}
				mrl.tableLimits[tableKey] = tableLimit
				break
			}
		}
		
		if tableLimit == nil {
			return &RateLimitDecision{Allowed: true}
		}
	}

	return tableLimit.CheckLimit(queryType)
}

// checkQueryPatternLimits checks query pattern-based limits
func (mrl *MySQLRateLimiter) checkQueryPatternLimits(query string, queryType QueryType) *RateLimitDecision {
	for pattern, limit := range mrl.config.QueryPatternLimits {
		if mrl.matchesQueryPattern(query, pattern) {
			limitKey := fmt.Sprintf("pattern_query_%s_%d", pattern, queryType)
			
			queryLimit, exists := mrl.queryLimits[limitKey]
			if !exists {
				queryLimit = &QueryLimit{
					QueryType:     queryType,
					QueryPattern:  pattern,
					Limit:         limit,
					Window:        mrl.config.QueryWindow,
					WindowStart:   time.Now(),
					BurstAllowed:  mrl.config.QueryBurst,
				}
				mrl.queryLimits[limitKey] = queryLimit
			}

			if decision := queryLimit.CheckLimit(); !decision.Allowed {
				decision.Reason = fmt.Sprintf("query pattern limit exceeded for pattern %s", pattern)
				decision.LimitType = "query_pattern"
				return decision
			}
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkCostBasedLimits checks cost-based limits
func (mrl *MySQLRateLimiter) checkCostBasedLimits(clientAddr net.Addr, cost int) *RateLimitDecision {
	if cost > mrl.config.MaxQueryCost {
		return &RateLimitDecision{
			Allowed:   false,
			Reason:    fmt.Sprintf("query cost %d exceeds maximum allowed cost %d", cost, mrl.config.MaxQueryCost),
			LimitType: "cost_based",
		}
	}

	// Check cost-based rate limiting
	costKey := "cost_" + clientAddr.String()
	bucket, exists := mrl.tokenBuckets[costKey]
	if !exists {
		bucket = NewTokenBucket(
			mrl.config.MaxQueryCost*10, // Capacity based on cost
			mrl.config.MaxQueryCost,    // Refill rate
			mrl.config.MaxQueryCost*10, // Initial tokens
		)
		mrl.tokenBuckets[costKey] = bucket
	}

	// Try to take 'cost' number of tokens
	if !bucket.TakeTokens(cost) {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("insufficient cost tokens: need %d, have %d", cost, bucket.Tokens),
			RetryAfter: mrl.config.CostWindow,
			LimitType:  "cost_based",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkCustomPolicies checks custom rate limiting policies
func (mrl *MySQLRateLimiter) checkCustomPolicies(clientAddr net.Addr, database, table, query string) *RateLimitDecision {
	for policyName, policy := range mrl.policies {
		if mrl.matchesPolicy(policy, clientAddr, database, table, query) {
			if decision := mrl.evaluatePolicy(policy, clientAddr, database, table, query); !decision.Allowed {
				decision.Policy = policyName
				return decision
			}
		}
	}
	return &RateLimitDecision{Allowed: true}
}

// TakeToken attempts to take a token from the bucket
func (tb *TokenBucket) TakeToken() bool {
	return tb.TakeTokens(1)
}

// TakeTokens attempts to take multiple tokens from the bucket
func (tb *TokenBucket) TakeTokens(count int) bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	// Refill tokens based on elapsed time
	now := time.Now()
	elapsed := now.Sub(tb.LastRefill)
	tokensToAdd := int(elapsed.Seconds()) * tb.RefillRate

	tb.Tokens += tokensToAdd
	if tb.Tokens > tb.Capacity {
		tb.Tokens = tb.Capacity
	}
	tb.LastRefill = now

	// Try to take tokens
	if tb.Tokens >= count {
		tb.Tokens -= count
		return true
	}

	return false
}

// CheckLimit checks if the query is within limits
func (ql *QueryLimit) CheckLimit() *RateLimitDecision {
	ql.mu.Lock()
	defer ql.mu.Unlock()

	now := time.Now()

	// Reset window if needed
	if now.Sub(ql.WindowStart) > ql.Window {
		ql.Current = 0
		ql.WindowStart = now
	}

	// Check if we're within limits
	if ql.Current >= ql.Limit {
		// Check if burst is allowed
		if ql.Current < ql.Limit+ql.BurstAllowed {
			ql.Current++
			return &RateLimitDecision{
				Allowed:     true,
				Reason:      "burst allowed",
				LimitType:   "query_burst",
				QueryType:   ql.QueryType,
			}
		}

		return &RateLimitDecision{
			Allowed:     false,
			Reason:      fmt.Sprintf("query limit exceeded: %d/%d", ql.Current, ql.Limit),
			RetryAfter:  ql.Window - now.Sub(ql.WindowStart),
			LimitType:   "query",
			QueryType:   ql.QueryType,
		}
	}

	ql.Current++
	return &RateLimitDecision{
		Allowed:     true,
		QueryType:   ql.QueryType,
	}
}

// CheckLimit checks database limits
func (dl *DatabaseLimit) CheckLimit(queryType QueryType) *RateLimitDecision {
	dl.mu.Lock()
	defer dl.mu.Unlock()

	now := time.Now()

	// Reset window if needed
	if now.Sub(dl.WindowStart) > dl.Window {
		dl.CurrentQueries = 0
		dl.WindowStart = now
	}

	// Check query limit
	if dl.CurrentQueries >= dl.QueryLimit {
		return &RateLimitDecision{
			Allowed:     false,
			Reason:      fmt.Sprintf("database query limit exceeded for %s: %d/%d", dl.DatabaseName, dl.CurrentQueries, dl.QueryLimit),
			RetryAfter:  dl.Window - now.Sub(dl.WindowStart),
			LimitType:   "database",
			QueryType:   queryType,
		}
	}

	dl.CurrentQueries++
	return &RateLimitDecision{Allowed: true}
}

// CheckLimit checks table limits
func (tl *TableLimit) CheckLimit(queryType QueryType) *RateLimitDecision {
	tl.mu.Lock()
	defer tl.mu.Unlock()

	now := time.Now()

	// Reset window if needed
	if now.Sub(tl.WindowStart) > tl.Window {
		tl.Current = 0
		tl.WindowStart = now
	}

	// Determine applicable limit
	var limit int
	if queryType.IsReadQuery() && tl.ReadLimit > 0 {
		limit = tl.ReadLimit
	} else if queryType.IsWriteQuery() && tl.WriteLimit > 0 {
		limit = tl.WriteLimit
	} else {
		limit = tl.QueryLimit
	}

	if limit <= 0 {
		return &RateLimitDecision{Allowed: true}
	}

	// Check limit
	if tl.Current >= limit {
		return &RateLimitDecision{
			Allowed:     false,
			Reason:      fmt.Sprintf("table query limit exceeded for %s.%s: %d/%d", tl.DatabaseName, tl.TableName, tl.Current, limit),
			RetryAfter:  tl.Window - now.Sub(tl.WindowStart),
			LimitType:   "table",
			QueryType:   queryType,
		}
	}

	tl.Current++
	return &RateLimitDecision{Allowed: true}
}

// calculateQueryCost estimates the cost of a query
func (mrl *MySQLRateLimiter) calculateQueryCost(command *MySQLCommand) int {
	baseCost := map[QueryType]int{
		QueryTypeSelect:    1,
		QueryTypeInsert:    2,
		QueryTypeUpdate:    3,
		QueryTypeDelete:    3,
		QueryTypeCreate:    5,
		QueryTypeDrop:      5,
		QueryTypeAlter:     10,
		QueryTypeTruncate: 5,
		QueryTypeShow:     1,
		QueryTypeDescribe: 1,
		QueryTypeExplain:  1,
		QueryTypeUse:      1,
		QueryTypeSet:      1,
		QueryTypeBegin:    1,
		QueryTypeCommit:   2,
		QueryTypeRollback: 2,
		QueryTypeCall:     5,
		QueryTypeLoad:     10,
		QueryTypeReplace:  3,
		QueryTypeKill:     1,
	}

	cost := baseCost[command.QueryType]
	if cost == 0 {
		cost = 1 // default cost
	}

	// Increase cost based on query complexity
	if command.Query != "" {
		query := strings.ToUpper(command.Query)
		if strings.Contains(query, " JOIN ") {
			cost *= 2
		}
		if strings.Contains(query, " GROUP BY ") {
			cost *= 2
		}
		if strings.Contains(query, " ORDER BY ") {
			cost *= 2
		}
		if strings.Contains(query, " HAVING ") {
			cost *= 2
		}
		if strings.Contains(query, " UNION ") {
			cost *= 3
		}
		if strings.Contains(query, " SUBQUERY ") || strings.Contains(query, " EXISTS ") {
			cost *= 2
		}
	}

	return cost
}

// matchesPattern checks if a string matches a pattern (supports wildcards)
func (mrl *MySQLRateLimiter) matchesPattern(input, pattern string) bool {
	// Simple wildcard matching
	if strings.Contains(pattern, "*") {
		// Convert wildcard to regex
		regexPattern := strings.ReplaceAll(pattern, "*", ".*")
		if matched, _ := regexp.MatchString("^"+regexPattern+"$", input); matched {
			return true
		}
	}

	// Exact match
	return input == pattern
}

// matchesQueryPattern checks if a query matches a pattern
func (mrl *MySQLRateLimiter) matchesQueryPattern(query, pattern string) bool {
	query = strings.ToUpper(strings.TrimSpace(query))
	pattern = strings.ToUpper(strings.TrimSpace(pattern))
	
	// Support regex patterns
	if strings.HasPrefix(pattern, "REGEX:") {
		regexPattern := strings.TrimPrefix(pattern, "REGEX:")
		if matched, _ := regexp.MatchString(regexPattern, query); matched {
			return true
		}
	}

	return mrl.matchesPattern(query, pattern)
}

// matchesPolicy checks if a policy applies to the given parameters
func (mrl *MySQLRateLimiter) matchesPolicy(policy *RateLimitPolicy, clientAddr net.Addr, database, table, query string) bool {
	// Check client patterns
	if len(policy.ClientPatterns) > 0 {
		matched := false
		for _, pattern := range policy.ClientPatterns {
			if mrl.matchesPattern(clientAddr.String(), pattern) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	// Check database patterns
	if len(policy.DatabasePatterns) > 0 && database != "" {
		matched := false
		for _, pattern := range policy.DatabasePatterns {
			if mrl.matchesPattern(database, pattern) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	// Check table patterns
	if len(policy.TablePatterns) > 0 && table != "" {
		matched := false
		for _, pattern := range policy.TablePatterns {
			if mrl.matchesPattern(table, pattern) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	// Check query patterns
	if len(policy.QueryPatterns) > 0 && query != "" {
		matched := false
		for _, pattern := range policy.QueryPatterns {
			if mrl.matchesQueryPattern(query, pattern) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	return true
}

// evaluatePolicy evaluates a custom policy
func (mrl *MySQLRateLimiter) evaluatePolicy(policy *RateLimitPolicy, clientAddr net.Addr, database, table, query string) *RateLimitDecision {
	// Check time restrictions
	if policy.TimeRestrictions != nil {
		if !mrl.checkTimeRestrictions(policy.TimeRestrictions) {
			return &RateLimitDecision{
				Allowed:   false,
				Reason:    "access denied due to time restrictions",
				LimitType: "time_restriction",
			}
		}
	}

	// Simple policy evaluation - in practice, this would be more sophisticated
	policyKey := "policy_" + policy.Name + "_" + clientAddr.String()
	bucket, exists := mrl.tokenBuckets[policyKey]
	if !exists {
		bucket = NewTokenBucket(
			policy.RateLimit,
			policy.RateLimit/60, // refill rate per second
			policy.RateLimit,
		)
		mrl.tokenBuckets[policyKey] = bucket
	}

	if !bucket.TakeToken() {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("policy %s rate limit exceeded", policy.Name),
			RetryAfter: policy.WindowSize,
			LimitType:  "policy",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkTimeRestrictions checks if current time is within allowed restrictions
func (mrl *MySQLRateLimiter) checkTimeRestrictions(restrictions *TimeRestriction) bool {
	now := time.Now()
	
	// Convert to specified timezone if provided
	if restrictions.Timezone != "" {
		if location, err := time.LoadLocation(restrictions.Timezone); err == nil {
			now = now.In(location)
		}
	}

	// Check allowed hours
	if len(restrictions.AllowedHours) > 0 {
		currentHour := now.Hour()
		allowed := false
		for _, hour := range restrictions.AllowedHours {
			if hour == currentHour {
				allowed = true
				break
			}
		}
		if !allowed {
			return false
		}
	}

	// Check allowed days (0 = Sunday, 1 = Monday, ..., 6 = Saturday)
	if len(restrictions.AllowedDays) > 0 {
		currentDay := int(now.Weekday())
		allowed := false
		for _, day := range restrictions.AllowedDays {
			if day == currentDay {
				allowed = true
				break
			}
		}
		if !allowed {
			return false
		}
	}

	return true
}

// getTokensLeft returns the number of tokens left in a bucket
func (mrl *MySQLRateLimiter) getTokensLeft(bucketKey string) int {
	if bucket, exists := mrl.tokenBuckets[bucketKey]; exists {
		bucket.mu.Lock()
		defer bucket.mu.Unlock()
		return bucket.Tokens
	}
	return 0
}

// AddPolicy adds a custom rate limiting policy
func (mrl *MySQLRateLimiter) AddPolicy(name string, policy *RateLimitPolicy) {
	mrl.mu.Lock()
	defer mrl.mu.Unlock()
	mrl.policies[name] = policy
}

// RemovePolicy removes a rate limiting policy
func (mrl *MySQLRateLimiter) RemovePolicy(name string) {
	mrl.mu.Lock()
	defer mrl.mu.Unlock()
	delete(mrl.policies, name)
}

// GetStats returns rate limiting statistics
func (mrl *MySQLRateLimiter) GetStats() *RateLimitStats {
	mrl.mu.RLock()
	defer mrl.mu.RUnlock()

	stats := &RateLimitStats{
		TotalPolicies:    len(mrl.policies),
		TotalBuckets:     len(mrl.tokenBuckets),
		TotalQueryLimits: len(mrl.queryLimits),
		BucketStats:      make(map[string]*BucketStats),
		QueryStats:       make(map[string]*QueryLimitStats),
		DatabaseStats:    make(map[string]*DatabaseLimitStats),
		TableStats:       make(map[string]*TableLimitStats),
	}

	// Collect bucket statistics
	for bucketKey, bucket := range mrl.tokenBuckets {
		bucket.mu.Lock()
		stats.BucketStats[bucketKey] = &BucketStats{
			Capacity:    bucket.Capacity,
			Tokens:      bucket.Tokens,
			RefillRate:  bucket.RefillRate,
			LastRefill:  bucket.LastRefill,
		}
		bucket.mu.Unlock()
	}

	// Collect query limit statistics
	for limitKey, limit := range mrl.queryLimits {
		limit.mu.Lock()
		stats.QueryStats[limitKey] = &QueryLimitStats{
			QueryType:     limit.QueryType,
			QueryPattern:  limit.QueryPattern,
			Limit:         limit.Limit,
			Current:       limit.Current,
			WindowStart:   limit.WindowStart,
			BurstAllowed:  limit.BurstAllowed,
			Priority:      limit.Priority,
			Cost:          limit.Cost,
		}
		limit.mu.Unlock()
	}

	// Collect database statistics
	for dbKey, dbLimit := range mrl.databaseLimits {
		dbLimit.mu.Lock()
		stats.DatabaseStats[dbKey] = &DatabaseLimitStats{
			DatabaseName:       dbLimit.DatabaseName,
			ConnectionLimit:    dbLimit.ConnectionLimit,
			QueryLimit:         dbLimit.QueryLimit,
			CurrentConnections: dbLimit.CurrentConnections,
			CurrentQueries:     dbLimit.CurrentQueries,
			WindowStart:        dbLimit.WindowStart,
		}
		dbLimit.mu.Unlock()
	}

	// Collect table statistics
	for tableKey, tableLimit := range mrl.tableLimits {
		tableLimit.mu.Lock()
		stats.TableStats[tableKey] = &TableLimitStats{
			DatabaseName: tableLimit.DatabaseName,
			TableName:    tableLimit.TableName,
			QueryLimit:   tableLimit.QueryLimit,
			Current:      tableLimit.Current,
			WindowStart:  tableLimit.WindowStart,
			ReadLimit:    tableLimit.ReadLimit,
			WriteLimit:   tableLimit.WriteLimit,
		}
		tableLimit.mu.Unlock()
	}

	return stats
}

// RateLimitStats represents rate limiting statistics
type RateLimitStats struct {
	TotalPolicies    int                            `json:"total_policies"`
	TotalBuckets     int                            `json:"total_buckets"`
	TotalQueryLimits int                            `json:"total_query_limits"`
	BucketStats      map[string]*BucketStats        `json:"bucket_stats"`
	QueryStats       map[string]*QueryLimitStats    `json:"query_stats"`
	DatabaseStats    map[string]*DatabaseLimitStats `json:"database_stats"`
	TableStats       map[string]*TableLimitStats    `json:"table_stats"`
}

// BucketStats represents token bucket statistics
type BucketStats struct {
	Capacity   int       `json:"capacity"`
	Tokens     int       `json:"tokens"`
	RefillRate int       `json:"refill_rate"`
	LastRefill time.Time `json:"last_refill"`
}

// QueryLimitStats represents query limit statistics
type QueryLimitStats struct {
	QueryType     QueryType `json:"query_type"`
	QueryPattern  string    `json:"query_pattern"`
	Limit         int       `json:"limit"`
	Current       int       `json:"current"`
	WindowStart   time.Time `json:"window_start"`
	BurstAllowed  int       `json:"burst_allowed"`
	Priority      int       `json:"priority"`
	Cost          int       `json:"cost"`
}

// DatabaseLimitStats represents database limit statistics
type DatabaseLimitStats struct {
	DatabaseName       string    `json:"database_name"`
	ConnectionLimit    int       `json:"connection_limit"`
	QueryLimit         int       `json:"query_limit"`
	CurrentConnections int       `json:"current_connections"`
	CurrentQueries     int       `json:"current_queries"`
	WindowStart        time.Time `json:"window_start"`
}

// TableLimitStats represents table limit statistics
type TableLimitStats struct {
	DatabaseName string    `json:"database_name"`
	TableName    string    `json:"table_name"`
	QueryLimit   int       `json:"query_limit"`
	Current      int       `json:"current"`
	WindowStart  time.Time `json:"window_start"`
	ReadLimit    int       `json:"read_limit"`
	WriteLimit   int       `json:"write_limit"`
}