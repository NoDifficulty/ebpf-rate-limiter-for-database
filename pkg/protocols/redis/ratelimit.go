package redis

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

// RedisRateLimiter implements Redis-specific rate limiting
type RedisRateLimiter struct {
	// Core components
	clusterManager   *ClusterManager
	connectionRouter *ConnectionRouter
	
	// Rate limiting policies
	policies         map[string]*RateLimitPolicy
	globalPolicy     *RateLimitPolicy
	
	// Token buckets for rate limiting
	tokenBuckets     map[string]*TokenBucket
	
	// Command tracking
	commandLimits    map[string]*CommandLimit
	
	// Synchronization
	mu               sync.RWMutex
	
	// Configuration
	config           *RateLimitConfig
}

// RateLimitConfig represents rate limiting configuration
type RateLimitConfig struct {
	// Global limits
	GlobalConnectionLimit    int           `json:"global_connection_limit"`
	GlobalCommandLimit       int           `json:"global_command_limit"`
	
	// Per-client limits
	PerClientConnectionLimit int           `json:"per_client_connection_limit"`
	PerClientCommandLimit    int           `json:"per_client_command_limit"`
	
	// Per-node limits
	PerNodeConnectionLimit   int           `json:"per_node_connection_limit"`
	PerNodeCommandLimit      int           `json:"per_node_command_limit"`
	
	// Command-specific limits
	ReadCommandLimit         int           `json:"read_command_limit"`
	WriteCommandLimit        int           `json:"write_command_limit"`
	AdminCommandLimit        int           `json:"admin_command_limit"`
	ClusterCommandLimit      int           `json:"cluster_command_limit"`
	PubSubCommandLimit       int           `json:"pubsub_command_limit"`
	
	// Time windows
	ConnectionWindow         time.Duration `json:"connection_window"`
	CommandWindow            time.Duration `json:"command_window"`
	
	// Burst allowances
	ConnectionBurst          int           `json:"connection_burst"`
	CommandBurst             int           `json:"command_burst"`
	
	// Policy enforcement
	StrictEnforcement        bool          `json:"strict_enforcement"`
	GracePeriod             time.Duration `json:"grace_period"`
	
	// Advanced features
	AdaptiveRateLimiting     bool          `json:"adaptive_rate_limiting"`
	QualityOfService         bool          `json:"quality_of_service"`
	PriorityBased            bool          `json:"priority_based"`
	
	// Key-based limits
	KeyPatternLimits         map[string]int `json:"key_pattern_limits"`
	SlotBasedLimiting        bool          `json:"slot_based_limiting"`
}

// TokenBucket represents a token bucket for rate limiting
type TokenBucket struct {
	Capacity      int           `json:"capacity"`
	Tokens        int           `json:"tokens"`
	RefillRate    int           `json:"refill_rate"`
	LastRefill    time.Time     `json:"last_refill"`
	mu            sync.Mutex
}

// CommandLimit tracks command-specific limits
type CommandLimit struct {
	CommandType       CommandType       `json:"command_type"`
	CommandName       string            `json:"command_name"`
	Limit             int               `json:"limit"`
	Window            time.Duration     `json:"window"`
	Current           int               `json:"current"`
	WindowStart       time.Time         `json:"window_start"`
	BurstAllowed      int               `json:"burst_allowed"`
	Priority          int               `json:"priority"`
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
	CommandType   CommandType       `json:"command_type"`
	Slot          int               `json:"slot,omitempty"`
	Details       map[string]interface{} `json:"details"`
}

// NewRedisRateLimiter creates a new Redis rate limiter
func NewRedisRateLimiter(clusterManager *ClusterManager, router *ConnectionRouter, config *RateLimitConfig) *RedisRateLimiter {
	if config == nil {
		config = DefaultRateLimitConfig()
	}

	limiter := &RedisRateLimiter{
		clusterManager:   clusterManager,
		connectionRouter: router,
		policies:         make(map[string]*RateLimitPolicy),
		tokenBuckets:     make(map[string]*TokenBucket),
		commandLimits:    make(map[string]*CommandLimit),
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
		GlobalConnectionLimit:    10000,
		GlobalCommandLimit:       1000000,
		PerClientConnectionLimit: 100,
		PerClientCommandLimit:    10000,
		PerNodeConnectionLimit:   5000,
		PerNodeCommandLimit:      500000,
		ReadCommandLimit:         50000,
		WriteCommandLimit:        20000,
		AdminCommandLimit:        1000,
		ClusterCommandLimit:      5000,
		PubSubCommandLimit:       10000,
		ConnectionWindow:         time.Minute,
		CommandWindow:            time.Second,
		ConnectionBurst:          50,
		CommandBurst:             1000,
		StrictEnforcement:        false,
		GracePeriod:             30 * time.Second,
		AdaptiveRateLimiting:    true,
		QualityOfService:        true,
		PriorityBased:           true,
		KeyPatternLimits:        make(map[string]int),
		SlotBasedLimiting:       true,
	}
}

// DefaultGlobalPolicy returns the default global rate limiting policy
func DefaultGlobalPolicy() *RateLimitPolicy {
	return &RateLimitPolicy{
		MaxConnections:   10000,
		RateLimit:        1000,
		BurstLimit:       2000,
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
func (rrl *RedisRateLimiter) CheckConnectionLimit(clientAddr net.Addr, targetNode string) (*RateLimitDecision, error) {
	rrl.mu.RLock()
	defer rrl.mu.RUnlock()

	// Check global connection limit
	if decision := rrl.checkGlobalConnectionLimit(); !decision.Allowed {
		return decision, nil
	}

	// Check per-client connection limit
	if decision := rrl.checkPerClientConnectionLimit(clientAddr); !decision.Allowed {
		return decision, nil
	}

	// Check per-node connection limit
	if targetNode != "" {
		if decision := rrl.checkPerNodeConnectionLimit(targetNode); !decision.Allowed {
			return decision, nil
		}
	}

	// Check custom policies
	if decision := rrl.checkCustomPolicies(clientAddr, "", ""); !decision.Allowed {
		return decision, nil
	}

	return &RateLimitDecision{
		Allowed:    true,
		Reason:     "connection allowed",
		LimitType:  "connection",
		Policy:     "default",
		TokensLeft: rrl.getTokensLeft("global"),
	}, nil
}

// CheckCommandLimit checks if a command is allowed
func (rrl *RedisRateLimiter) CheckCommandLimit(clientAddr net.Addr, command *RedisCommand, targetNode string) (*RateLimitDecision, error) {
	rrl.mu.RLock()
	defer rrl.mu.RUnlock()

	if len(command.Args) == 0 {
		return &RateLimitDecision{
			Allowed:   false,
			Reason:    "empty command",
			LimitType: "command",
		}, nil
	}

	cmdName := strings.ToUpper(string(command.Args[0]))
	cmdInfo := GetCommandInfo(cmdName)
	if cmdInfo == nil {
		// Unknown command, allow but with low priority
		return &RateLimitDecision{
			Allowed:     true,
			Reason:      "unknown command allowed",
			LimitType:   "command",
			CommandType: CommandTypeRead, // default to read
		}, nil
	}

	// Check global command limit
	if decision := rrl.checkGlobalCommandLimit(cmdInfo.Type); !decision.Allowed {
		return decision, nil
	}

	// Check per-client command limit
	if decision := rrl.checkPerClientCommandLimit(clientAddr, cmdInfo.Type); !decision.Allowed {
		return decision, nil
	}

	// Check per-node command limit
	if targetNode != "" {
		if decision := rrl.checkPerNodeCommandLimit(targetNode, cmdInfo.Type); !decision.Allowed {
			return decision, nil
		}
	}

	// Check command-type specific limits
	if decision := rrl.checkCommandTypeLimit(cmdInfo.Type); !decision.Allowed {
		return decision, nil
	}

	// Check key-based limits
	if key, err := rrl.extractKeyFromCommand(command); err == nil && key != "" {
		if decision := rrl.checkKeyBasedLimits(key, cmdInfo.Type); !decision.Allowed {
			return decision, nil
		}
	}

	// Check slot-based limits
	if rrl.config.SlotBasedLimiting {
		if key, err := rrl.extractKeyFromCommand(command); err == nil && key != "" {
			slot := CalculateSlot(key)
			if decision := rrl.checkSlotBasedLimits(slot, cmdInfo.Type); !decision.Allowed {
				decision.Slot = slot
				return decision, nil
			}
		}
	}

	return &RateLimitDecision{
		Allowed:     true,
		Reason:      "command allowed",
		LimitType:   "command",
		CommandType: cmdInfo.Type,
		Policy:      "default",
	}, nil
}

// checkGlobalConnectionLimit checks global connection limits
func (rrl *RedisRateLimiter) checkGlobalConnectionLimit() *RateLimitDecision {
	bucket := rrl.tokenBuckets["global"]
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
func (rrl *RedisRateLimiter) checkPerClientConnectionLimit(clientAddr net.Addr) *RateLimitDecision {
	clientKey := "client_conn_" + clientAddr.String()
	
	bucket, exists := rrl.tokenBuckets[clientKey]
	if !exists {
		bucket = NewTokenBucket(
			rrl.config.PerClientConnectionLimit,
			rrl.config.PerClientConnectionLimit/60, // refill rate per second
			rrl.config.PerClientConnectionLimit,
		)
		rrl.tokenBuckets[clientKey] = bucket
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
func (rrl *RedisRateLimiter) checkPerNodeConnectionLimit(nodeID string) *RateLimitDecision {
	nodeKey := "node_conn_" + nodeID
	
	bucket, exists := rrl.tokenBuckets[nodeKey]
	if !exists {
		bucket = NewTokenBucket(
			rrl.config.PerNodeConnectionLimit,
			rrl.config.PerNodeConnectionLimit/60,
			rrl.config.PerNodeConnectionLimit,
		)
		rrl.tokenBuckets[nodeKey] = bucket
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

// checkGlobalCommandLimit checks global command limits
func (rrl *RedisRateLimiter) checkGlobalCommandLimit(commandType CommandType) *RateLimitDecision {
	limitKey := fmt.Sprintf("global_cmd_%d", commandType)
	
	limit, exists := rrl.commandLimits[limitKey]
	if !exists {
		limit = &CommandLimit{
			CommandType:  commandType,
			Limit:        rrl.config.GlobalCommandLimit,
			Window:       rrl.config.CommandWindow,
			WindowStart:  time.Now(),
			BurstAllowed: rrl.config.CommandBurst,
		}
		rrl.commandLimits[limitKey] = limit
	}

	return limit.CheckLimit()
}

// checkPerClientCommandLimit checks per-client command limits
func (rrl *RedisRateLimiter) checkPerClientCommandLimit(clientAddr net.Addr, commandType CommandType) *RateLimitDecision {
	limitKey := fmt.Sprintf("client_cmd_%s_%d", clientAddr.String(), commandType)
	
	limit, exists := rrl.commandLimits[limitKey]
	if !exists {
		limit = &CommandLimit{
			CommandType:  commandType,
			Limit:        rrl.config.PerClientCommandLimit,
			Window:       rrl.config.CommandWindow,
			WindowStart:  time.Now(),
			BurstAllowed: rrl.config.CommandBurst,
		}
		rrl.commandLimits[limitKey] = limit
	}

	return limit.CheckLimit()
}

// checkPerNodeCommandLimit checks per-node command limits
func (rrl *RedisRateLimiter) checkPerNodeCommandLimit(nodeID string, commandType CommandType) *RateLimitDecision {
	limitKey := fmt.Sprintf("node_cmd_%s_%d", nodeID, commandType)
	
	limit, exists := rrl.commandLimits[limitKey]
	if !exists {
		limit = &CommandLimit{
			CommandType:  commandType,
			Limit:        rrl.config.PerNodeCommandLimit,
			Window:       rrl.config.CommandWindow,
			WindowStart:  time.Now(),
			BurstAllowed: rrl.config.CommandBurst,
		}
		rrl.commandLimits[limitKey] = limit
	}

	return limit.CheckLimit()
}

// checkCommandTypeLimit checks command-type specific limits
func (rrl *RedisRateLimiter) checkCommandTypeLimit(commandType CommandType) *RateLimitDecision {
	var limit int
	
	switch commandType {
	case CommandTypeRead:
		limit = rrl.config.ReadCommandLimit
	case CommandTypeWrite:
		limit = rrl.config.WriteCommandLimit
	case CommandTypeAdmin:
		limit = rrl.config.AdminCommandLimit
	case CommandTypeCluster:
		limit = rrl.config.ClusterCommandLimit
	case CommandTypePubSub:
		limit = rrl.config.PubSubCommandLimit
	default:
		return &RateLimitDecision{Allowed: true}
	}

	limitKey := fmt.Sprintf("type_cmd_%d", commandType)
	cmdLimit, exists := rrl.commandLimits[limitKey]
	if !exists {
		cmdLimit = &CommandLimit{
			CommandType:  commandType,
			Limit:        limit,
			Window:       rrl.config.CommandWindow,
			WindowStart:  time.Now(),
			BurstAllowed: rrl.config.CommandBurst,
		}
		rrl.commandLimits[limitKey] = cmdLimit
	}

	return cmdLimit.CheckLimit()
}

// checkKeyBasedLimits checks key pattern-based limits
func (rrl *RedisRateLimiter) checkKeyBasedLimits(key string, commandType CommandType) *RateLimitDecision {
	for pattern, limit := range rrl.config.KeyPatternLimits {
		if rrl.matchesPattern(key, pattern) {
			limitKey := fmt.Sprintf("key_pattern_%s_%d", pattern, commandType)
			
			cmdLimit, exists := rrl.commandLimits[limitKey]
			if !exists {
				cmdLimit = &CommandLimit{
					CommandType:  commandType,
					Limit:        limit,
					Window:       rrl.config.CommandWindow,
					WindowStart:  time.Now(),
					BurstAllowed: rrl.config.CommandBurst,
				}
				rrl.commandLimits[limitKey] = cmdLimit
			}

			if decision := cmdLimit.CheckLimit(); !decision.Allowed {
				decision.Reason = fmt.Sprintf("key pattern limit exceeded for pattern %s", pattern)
				decision.LimitType = "key_pattern"
				return decision
			}
		}
	}

	return &RateLimitDecision{Allowed: true}
}

// checkSlotBasedLimits checks slot-based limits
func (rrl *RedisRateLimiter) checkSlotBasedLimits(slot int, commandType CommandType) *RateLimitDecision {
	// Implement slot-based rate limiting
	// This could be useful for preventing hotspots on specific slots
	limitKey := fmt.Sprintf("slot_%d_%d", slot, commandType)
	
	// Use a reasonable default limit per slot
	slotLimit := rrl.config.GlobalCommandLimit / 16384 // Distribute across all slots
	
	cmdLimit, exists := rrl.commandLimits[limitKey]
	if !exists {
		cmdLimit = &CommandLimit{
			CommandType:  commandType,
			Limit:        slotLimit,
			Window:       rrl.config.CommandWindow,
			WindowStart:  time.Now(),
			BurstAllowed: slotLimit / 10, // 10% burst
		}
		rrl.commandLimits[limitKey] = cmdLimit
	}

	if decision := cmdLimit.CheckLimit(); !decision.Allowed {
		decision.Reason = fmt.Sprintf("slot-based limit exceeded for slot %d", slot)
		decision.LimitType = "slot_based"
		return decision
	}

	return &RateLimitDecision{Allowed: true}
}

// checkCustomPolicies checks custom rate limiting policies
func (rrl *RedisRateLimiter) checkCustomPolicies(clientAddr net.Addr, command string, key string) *RateLimitDecision {
	for policyName, policy := range rrl.policies {
		if rrl.matchesPolicy(policy, clientAddr, command, key) {
			if decision := rrl.evaluatePolicy(policy, clientAddr, command, key); !decision.Allowed {
				decision.Policy = policyName
				return decision
			}
		}
	}
	return &RateLimitDecision{Allowed: true}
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

// CheckLimit checks if the command is within limits
func (cl *CommandLimit) CheckLimit() *RateLimitDecision {
	cl.mu.Lock()
	defer cl.mu.Unlock()

	now := time.Now()

	// Reset window if needed
	if now.Sub(cl.WindowStart) > cl.Window {
		cl.Current = 0
		cl.WindowStart = now
	}

	// Check if we're within limits
	if cl.Current >= cl.Limit {
		// Check if burst is allowed
		if cl.Current < cl.Limit+cl.BurstAllowed {
			cl.Current++
			return &RateLimitDecision{
				Allowed:     true,
				Reason:      "burst allowed",
				LimitType:   "command_burst",
				CommandType: cl.CommandType,
			}
		}

		return &RateLimitDecision{
			Allowed:     false,
			Reason:      fmt.Sprintf("command limit exceeded: %d/%d", cl.Current, cl.Limit),
			RetryAfter:  cl.Window - now.Sub(cl.WindowStart),
			LimitType:   "command",
			CommandType: cl.CommandType,
		}
	}

	cl.Current++
	return &RateLimitDecision{
		Allowed:     true,
		CommandType: cl.CommandType,
	}
}

// extractKeyFromCommand extracts the key from a Redis command
func (rrl *RedisRateLimiter) extractKeyFromCommand(command *RedisCommand) (string, error) {
	if len(command.Args) == 0 {
		return "", fmt.Errorf("empty command")
	}

	cmdName := strings.ToUpper(string(command.Args[0]))
	cmdInfo := GetCommandInfo(cmdName)
	
	if cmdInfo == nil || len(cmdInfo.KeyPositions) == 0 {
		return "", fmt.Errorf("no key positions defined for command %s", cmdName)
	}

	// Get first key position
	keyPos := cmdInfo.KeyPositions[0]
	if keyPos <= 0 || keyPos >= len(command.Args) {
		return "", fmt.Errorf("invalid key position %d for command %s", keyPos, cmdName)
	}

	return string(command.Args[keyPos]), nil
}

// matchesPattern checks if a string matches a pattern (supports wildcards and regex)
func (rrl *RedisRateLimiter) matchesPattern(input, pattern string) bool {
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

// matchesPolicy checks if a policy applies to the given parameters
func (rrl *RedisRateLimiter) matchesPolicy(policy *RateLimitPolicy, clientAddr net.Addr, command string, key string) bool {
	// Check client patterns
	if len(policy.ClientPatterns) > 0 {
		matched := false
		for _, pattern := range policy.ClientPatterns {
			if rrl.matchesPattern(clientAddr.String(), pattern) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	// Check command patterns
	if len(policy.CommandPatterns) > 0 && command != "" {
		matched := false
		for _, pattern := range policy.CommandPatterns {
			if rrl.matchesPattern(command, pattern) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	// Check key patterns
	if len(policy.KeyPatterns) > 0 && key != "" {
		matched := false
		for _, pattern := range policy.KeyPatterns {
			if rrl.matchesPattern(key, pattern) {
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
func (rrl *RedisRateLimiter) evaluatePolicy(policy *RateLimitPolicy, clientAddr net.Addr, command string, key string) *RateLimitDecision {
	// This is a simplified implementation
	// In practice, this would be more sophisticated
	return &RateLimitDecision{Allowed: true}
}

// getTokensLeft returns the number of tokens left in a bucket
func (rrl *RedisRateLimiter) getTokensLeft(bucketKey string) int {
	if bucket, exists := rrl.tokenBuckets[bucketKey]; exists {
		bucket.mu.Lock()
		defer bucket.mu.Unlock()
		return bucket.Tokens
	}
	return 0
}

// AddPolicy adds a custom rate limiting policy
func (rrl *RedisRateLimiter) AddPolicy(name string, policy *RateLimitPolicy) {
	rrl.mu.Lock()
	defer rrl.mu.Unlock()
	rrl.policies[name] = policy
}

// RemovePolicy removes a rate limiting policy
func (rrl *RedisRateLimiter) RemovePolicy(name string) {
	rrl.mu.Lock()
	defer rrl.mu.Unlock()
	delete(rrl.policies, name)
}

// GetStats returns rate limiting statistics
func (rrl *RedisRateLimiter) GetStats() *RateLimitStats {
	rrl.mu.RLock()
	defer rrl.mu.RUnlock()

	stats := &RateLimitStats{
		TotalPolicies:    len(rrl.policies),
		TotalBuckets:     len(rrl.tokenBuckets),
		TotalLimits:      len(rrl.commandLimits),
		BucketStats:      make(map[string]*BucketStats),
		CommandStats:     make(map[string]*CommandLimitStats),
	}

	// Collect bucket statistics
	for bucketKey, bucket := range rrl.tokenBuckets {
		bucket.mu.Lock()
		stats.BucketStats[bucketKey] = &BucketStats{
			Capacity:    bucket.Capacity,
			Tokens:      bucket.Tokens,
			RefillRate:  bucket.RefillRate,
			LastRefill:  bucket.LastRefill,
		}
		bucket.mu.Unlock()
	}

	// Collect command limit statistics
	for limitKey, limit := range rrl.commandLimits {
		limit.mu.Lock()
		stats.CommandStats[limitKey] = &CommandLimitStats{
			CommandType:  limit.CommandType,
			Limit:        limit.Limit,
			Current:      limit.Current,
			WindowStart:  limit.WindowStart,
			BurstAllowed: limit.BurstAllowed,
		}
		limit.mu.Unlock()
	}

	return stats
}

// RateLimitStats represents rate limiting statistics
type RateLimitStats struct {
	TotalPolicies int                            `json:"total_policies"`
	TotalBuckets  int                            `json:"total_buckets"`
	TotalLimits   int                            `json:"total_limits"`
	BucketStats   map[string]*BucketStats        `json:"bucket_stats"`
	CommandStats  map[string]*CommandLimitStats  `json:"command_stats"`
}

// BucketStats represents token bucket statistics
type BucketStats struct {
	Capacity   int       `json:"capacity"`
	Tokens     int       `json:"tokens"`
	RefillRate int       `json:"refill_rate"`
	LastRefill time.Time `json:"last_refill"`
}

// CommandLimitStats represents command limit statistics
type CommandLimitStats struct {
	CommandType  CommandType `json:"command_type"`
	Limit        int         `json:"limit"`
	Current      int         `json:"current"`
	WindowStart  time.Time   `json:"window_start"`
	BurstAllowed int         `json:"burst_allowed"`
}