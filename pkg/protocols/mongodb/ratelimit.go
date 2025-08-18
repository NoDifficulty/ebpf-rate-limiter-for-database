package mongodb

import (
	"context"
	"fmt"
	"net"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// MongoDBRateLimiter implements MongoDB-specific rate limiting
type MongoDBRateLimiter struct {
	// Core components
	clusterManager   *ClusterManager
	connectionRouter *ConnectionRouter
	
	// Rate limiting policies
	policies         map[string]*RateLimitPolicy
	globalPolicy     *RateLimitPolicy
	
	// Token buckets for rate limiting
	tokenBuckets     map[string]*TokenBucket
	
	// Operation tracking
	operationLimits  map[string]*OperationLimit
	
	// Synchronization
	mu               sync.RWMutex
	
	// Configuration
	config           *RateLimitConfig
}

// RateLimitConfig represents rate limiting configuration
type RateLimitConfig struct {
	// Global limits
	GlobalConnectionLimit    int           `json:"global_connection_limit"`
	GlobalOperationLimit     int           `json:"global_operation_limit"`
	
	// Per-client limits
	PerClientConnectionLimit int           `json:"per_client_connection_limit"`
	PerClientOperationLimit  int           `json:"per_client_operation_limit"`
	
	// Per-database limits
	PerDatabaseConnectionLimit int         `json:"per_database_connection_limit"`
	PerDatabaseOperationLimit  int         `json:"per_database_operation_limit"`
	
	// Operation-specific limits
	ReadOperationLimit       int           `json:"read_operation_limit"`
	WriteOperationLimit      int           `json:"write_operation_limit"`
	AdminOperationLimit      int           `json:"admin_operation_limit"`
	
	// Time windows
	ConnectionWindow         time.Duration `json:"connection_window"`
	OperationWindow          time.Duration `json:"operation_window"`
	
	// Burst allowances
	ConnectionBurst          int           `json:"connection_burst"`
	OperationBurst           int           `json:"operation_burst"`
	
	// Policy enforcement
	StrictEnforcement        bool          `json:"strict_enforcement"`
	GracePeriod             time.Duration `json:"grace_period"`
	
	// Advanced features
	AdaptiveRateLimiting     bool          `json:"adaptive_rate_limiting"`
	QualityOfService         bool          `json:"quality_of_service"`
	PriorityBased            bool          `json:"priority_based"`
}

// TokenBucket represents a token bucket for rate limiting
type TokenBucket struct {
	Capacity      int           `json:"capacity"`
	Tokens        int           `json:"tokens"`
	RefillRate    int           `json:"refill_rate"`
	LastRefill    time.Time     `json:"last_refill"`
	mu            sync.Mutex
}

// OperationLimit tracks operation-specific limits
type OperationLimit struct {
	OperationType     OperationType     `json:"operation_type"`
	Limit             int               `json:"limit"`
	Window            time.Duration     `json:"window"`
	Current           int               `json:"current"`
	WindowStart       time.Time         `json:"window_start"`
	BurstAllowed      int               `json:"burst_allowed"`
	mu                sync.Mutex
}

// OperationType represents MongoDB operation types
type OperationType int

const (
	OperationTypeRead OperationType = iota
	OperationTypeWrite
	OperationTypeAdmin
	OperationTypeQuery
	OperationTypeInsert
	OperationTypeUpdate
	OperationTypeDelete
	OperationTypeIndex
	OperationTypeAggregate
)

// RateLimitDecision represents a rate limiting decision
type RateLimitDecision struct {
	Allowed       bool              `json:"allowed"`
	Reason        string            `json:"reason"`
	RetryAfter    time.Duration     `json:"retry_after"`
	TokensLeft    int               `json:"tokens_left"`
	LimitType     string            `json:"limit_type"`
	Policy        string            `json:"policy"`
	Details       map[string]interface{} `json:"details"`
}

// NewMongoDBRateLimiter creates a new MongoDB rate limiter
func NewMongoDBRateLimiter(clusterManager *ClusterManager, router *ConnectionRouter, config *RateLimitConfig) *MongoDBRateLimiter {
	if config == nil {
		config = DefaultRateLimitConfig()
	}

	limiter := &MongoDBRateLimiter{
		clusterManager:   clusterManager,
		connectionRouter: router,
		policies:         make(map[string]*RateLimitPolicy),
		tokenBuckets:     make(map[string]*TokenBucket),
		operationLimits:  make(map[string]*OperationLimit),
		config:           config,
		globalPolicy:     DefaultGlobalPolicy(),
	}

	// Initialize global token bucket
	limiter.tokenBuckets["global"] = NewTokenBucket(
		config.GlobalConnectionLimit,
		config.GlobalConnectionLimit,
		config.ConnectionBurst,
	)

	return limiter
}

// DefaultRateLimitConfig returns default rate limiting configuration
func DefaultRateLimitConfig() *RateLimitConfig {
	return &RateLimitConfig{
		GlobalConnectionLimit:      10000,
		GlobalOperationLimit:       100000,
		PerClientConnectionLimit:   100,
		PerClientOperationLimit:    1000,
		PerDatabaseConnectionLimit: 1000,
		PerDatabaseOperationLimit:  10000,
		ReadOperationLimit:         5000,
		WriteOperationLimit:        2000,
		AdminOperationLimit:        100,
		ConnectionWindow:           time.Minute,
		OperationWindow:            time.Second,
		ConnectionBurst:            50,
		OperationBurst:             100,
		StrictEnforcement:          false,
		GracePeriod:               30 * time.Second,
		AdaptiveRateLimiting:      true,
		QualityOfService:          true,
		PriorityBased:             true,
	}
}

// DefaultGlobalPolicy returns the default global rate limiting policy
func DefaultGlobalPolicy() *RateLimitPolicy {
	return &RateLimitPolicy{
		MaxConnections:   1000,
		RateLimit:        100,
		BurstLimit:       200,
		WindowSize:       time.Minute,
		Priority:         0,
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
func (mrl *MongoDBRateLimiter) CheckConnectionLimit(clientAddr net.Addr, targetMongos string, database string) (*RateLimitDecision, error) {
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

	// Check per-database connection limit
	if database != "" {
		if decision := mrl.checkPerDatabaseConnectionLimit(database); !decision.Allowed {
			return decision, nil
		}
	}

	// Check mongos-specific limits
	if decision := mrl.checkMongosConnectionLimit(targetMongos); !decision.Allowed {
		return decision, nil
	}

	// Check custom policies
	if decision := mrl.checkCustomPolicies(clientAddr, database); !decision.Allowed {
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

// CheckOperationLimit checks if an operation is allowed
func (mrl *MongoDBRateLimiter) CheckOperationLimit(clientAddr net.Addr, operation OperationType, database string) (*RateLimitDecision, error) {
	mrl.mu.RLock()
	defer mrl.mu.RUnlock()

	// Check global operation limit
	if decision := mrl.checkGlobalOperationLimit(operation); !decision.Allowed {
		return decision, nil
	}

	// Check per-client operation limit
	if decision := mrl.checkPerClientOperationLimit(clientAddr, operation); !decision.Allowed {
		return decision, nil
	}

	// Check per-database operation limit
	if database != "" {
		if decision := mrl.checkPerDatabaseOperationLimit(database, operation); !decision.Allowed {
			return decision, nil
		}
	}

	// Check operation-type specific limits
	if decision := mrl.checkOperationTypeLimit(operation); !decision.Allowed {
		return decision, nil
	}

	return &RateLimitDecision{
		Allowed:   true,
		Reason:    "operation allowed",
		LimitType: "operation",
		Policy:    "default",
	}, nil
}

// checkGlobalConnectionLimit checks global connection limits
func (mrl *MongoDBRateLimiter) checkGlobalConnectionLimit() *RateLimitDecision {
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
func (mrl *MongoDBRateLimiter) checkPerClientConnectionLimit(clientAddr net.Addr) *RateLimitDecision {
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

// checkPerDatabaseConnectionLimit checks per-database connection limits
func (mrl *MongoDBRateLimiter) checkPerDatabaseConnectionLimit(database string) *RateLimitDecision {
	dbKey := "db_conn_" + database
	
	bucket, exists := mrl.tokenBuckets[dbKey]
	if !exists {
		bucket = NewTokenBucket(
			mrl.config.PerDatabaseConnectionLimit,
			mrl.config.PerDatabaseConnectionLimit/60,
			mrl.config.PerDatabaseConnectionLimit,
		)
		mrl.tokenBuckets[dbKey] = bucket
	}

	if !bucket.TakeToken() {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("per-database connection limit exceeded for %s", database),
			RetryAfter: time.Second * 2,
			LimitType:  "per_database_connection",
			Policy:     "per_database",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkMongosConnectionLimit checks mongos-specific connection limits
func (mrl *MongoDBRateLimiter) checkMongosConnectionLimit(mongosID string) *RateLimitDecision {
	stats := mrl.clusterManager.GetClusterStats()
	mongosStats, exists := stats.MongosStats[mongosID]
	
	if !exists {
		return &RateLimitDecision{
			Allowed:   false,
			Reason:    "mongos instance not found",
			LimitType: "mongos_connection",
		}
	}

	if mongosStats.ActiveConnections >= mongosStats.MaxConnections {
		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("mongos connection limit exceeded for %s", mongosID),
			RetryAfter: time.Second * 3,
			LimitType:  "mongos_connection",
			Policy:     "mongos",
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkCustomPolicies checks custom rate limiting policies
func (mrl *MongoDBRateLimiter) checkCustomPolicies(clientAddr net.Addr, database string) *RateLimitDecision {
	for policyName, policy := range mrl.policies {
		if mrl.matchesPolicy(policy, clientAddr, database) {
			if decision := mrl.evaluatePolicy(policy, clientAddr, database); !decision.Allowed {
				decision.Policy = policyName
				return decision
			}
		}
	}
	return &RateLimitDecision{Allowed: true}
}

// checkGlobalOperationLimit checks global operation limits
func (mrl *MongoDBRateLimiter) checkGlobalOperationLimit(operation OperationType) *RateLimitDecision {
	limitKey := fmt.Sprintf("global_op_%d", operation)
	
	limit, exists := mrl.operationLimits[limitKey]
	if !exists {
		limit = &OperationLimit{
			OperationType: operation,
			Limit:         mrl.config.GlobalOperationLimit,
			Window:        mrl.config.OperationWindow,
			WindowStart:   time.Now(),
			BurstAllowed:  mrl.config.OperationBurst,
		}
		mrl.operationLimits[limitKey] = limit
	}

	return limit.CheckLimit()
}

// checkPerClientOperationLimit checks per-client operation limits
func (mrl *MongoDBRateLimiter) checkPerClientOperationLimit(clientAddr net.Addr, operation OperationType) *RateLimitDecision {
	limitKey := fmt.Sprintf("client_op_%s_%d", clientAddr.String(), operation)
	
	limit, exists := mrl.operationLimits[limitKey]
	if !exists {
		limit = &OperationLimit{
			OperationType: operation,
			Limit:         mrl.config.PerClientOperationLimit,
			Window:        mrl.config.OperationWindow,
			WindowStart:   time.Now(),
			BurstAllowed:  mrl.config.OperationBurst,
		}
		mrl.operationLimits[limitKey] = limit
	}

	return limit.CheckLimit()
}

// checkPerDatabaseOperationLimit checks per-database operation limits
func (mrl *MongoDBRateLimiter) checkPerDatabaseOperationLimit(database string, operation OperationType) *RateLimitDecision {
	limitKey := fmt.Sprintf("db_op_%s_%d", database, operation)
	
	limit, exists := mrl.operationLimits[limitKey]
	if !exists {
		limit = &OperationLimit{
			OperationType: operation,
			Limit:         mrl.config.PerDatabaseOperationLimit,
			Window:        mrl.config.OperationWindow,
			WindowStart:   time.Now(),
			BurstAllowed:  mrl.config.OperationBurst,
		}
		mrl.operationLimits[limitKey] = limit
	}

	return limit.CheckLimit()
}

// checkOperationTypeLimit checks operation-type specific limits
func (mrl *MongoDBRateLimiter) checkOperationTypeLimit(operation OperationType) *RateLimitDecision {
	var limit int
	
	switch operation {
	case OperationTypeRead, OperationTypeQuery:
		limit = mrl.config.ReadOperationLimit
	case OperationTypeWrite, OperationTypeInsert, OperationTypeUpdate, OperationTypeDelete:
		limit = mrl.config.WriteOperationLimit
	case OperationTypeAdmin:
		limit = mrl.config.AdminOperationLimit
	default:
		return &RateLimitDecision{Allowed: true}
	}

	limitKey := fmt.Sprintf("type_op_%d", operation)
	opLimit, exists := mrl.operationLimits[limitKey]
	if !exists {
		opLimit = &OperationLimit{
			OperationType: operation,
			Limit:         limit,
			Window:        mrl.config.OperationWindow,
			WindowStart:   time.Now(),
			BurstAllowed:  mrl.config.OperationBurst,
		}
		mrl.operationLimits[limitKey] = opLimit
	}

	return opLimit.CheckLimit()
}

// TakeToken attempts to take a token from the bucket
func (tb *TokenBucket) TakeToken() bool {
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

	// Try to take a token
	if tb.Tokens > 0 {
		tb.Tokens--
		return true
	}

	return false
}

// CheckLimit checks if the operation is within limits
func (ol *OperationLimit) CheckLimit() *RateLimitDecision {
	ol.mu.Lock()
	defer ol.mu.Unlock()

	now := time.Now()

	// Reset window if needed
	if now.Sub(ol.WindowStart) > ol.Window {
		ol.Current = 0
		ol.WindowStart = now
	}

	// Check if we're within limits
	if ol.Current >= ol.Limit {
		// Check if burst is allowed
		if ol.Current < ol.Limit+ol.BurstAllowed {
			ol.Current++
			return &RateLimitDecision{
				Allowed:   true,
				Reason:    "burst allowed",
				LimitType: "operation_burst",
			}
		}

		return &RateLimitDecision{
			Allowed:    false,
			Reason:     fmt.Sprintf("operation limit exceeded: %d/%d", ol.Current, ol.Limit),
			RetryAfter: ol.Window - now.Sub(ol.WindowStart),
			LimitType:  "operation",
		}
	}

	ol.Current++
	return &RateLimitDecision{Allowed: true}
}

// matchesPolicy checks if a policy applies to the given client and database
func (mrl *MongoDBRateLimiter) matchesPolicy(policy *RateLimitPolicy, clientAddr net.Addr, database string) bool {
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

	return true
}

// matchesPattern checks if a string matches a pattern (supports wildcards and regex)
func (mrl *MongoDBRateLimiter) matchesPattern(input, pattern string) bool {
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

// evaluatePolicy evaluates a custom policy
func (mrl *MongoDBRateLimiter) evaluatePolicy(policy *RateLimitPolicy, clientAddr net.Addr, database string) *RateLimitDecision {
	// This is a simplified implementation
	// In practice, this would be more sophisticated
	return &RateLimitDecision{Allowed: true}
}

// getTokensLeft returns the number of tokens left in a bucket
func (mrl *MongoDBRateLimiter) getTokensLeft(bucketKey string) int {
	if bucket, exists := mrl.tokenBuckets[bucketKey]; exists {
		return bucket.Tokens
	}
	return 0
}

// AddPolicy adds a custom rate limiting policy
func (mrl *MongoDBRateLimiter) AddPolicy(name string, policy *RateLimitPolicy) {
	mrl.mu.Lock()
	defer mrl.mu.Unlock()
	mrl.policies[name] = policy
}

// RemovePolicy removes a rate limiting policy
func (mrl *MongoDBRateLimiter) RemovePolicy(name string) {
	mrl.mu.Lock()
	defer mrl.mu.Unlock()
	delete(mrl.policies, name)
}