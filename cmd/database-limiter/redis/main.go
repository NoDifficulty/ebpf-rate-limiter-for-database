package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/config"
	"github.com/ebpf-ratelimit/db-limiter/pkg/core"
	"github.com/ebpf-ratelimit/db-limiter/pkg/protocols/redis"
)

func main() {
	log.Printf("Starting Redis-specific rate limiter...")

	// Load configuration optimized for Redis
	cfg := config.DefaultConfig()
	
	// Enable only Redis
	cfg.Databases.Redis.Enabled = true
	cfg.Databases.Redis.Ports = []int{6379, 6380, 6381}
	cfg.Databases.Redis.MaxConnections = 10000
	
	// Disable other databases for focused deployment
	cfg.Databases.MongoDB.Enabled = false
	cfg.Databases.MySQL.Enabled = false
	cfg.Databases.Cassandra.Enabled = false

	// Create the main rate limiter
	factory := core.NewFactory(cfg)
	rateLimiter, err := factory.CreateDatabaseRateLimiter()
	if err != nil {
		log.Fatalf("Failed to create rate limiter: %v", err)
	}

	// Create Redis-specific configuration
	redisConfig := &redis.RedisConfig{
		Protocol: redis.DefaultConfig(),
		Cluster:  redis.DefaultClusterConfig(),
		Routing:  redis.DefaultRoutingPolicy(),
		RateLimit: &redis.RateLimitConfig{
			GlobalConnectionLimit:    10000,
			GlobalQueryLimit:         1000000,
			PerClientConnectionLimit: 100,
			PerClientQueryLimit:      10000,
			PerNodeConnectionLimit:   5000,
			PerNodeQueryLimit:        500000,
			ReadQueryLimit:           80000,
			WriteQueryLimit:          40000,
			AdminQueryLimit:          5000,
			PublishSubscribeLimit:    20000,
			ConnectionWindow:         time.Minute,
			QueryWindow:              time.Second,
			ConnectionBurst:          50,
			QueryBurst:               1000,
			StrictEnforcement:        false,
			GracePeriod:              30 * time.Second,
			AdaptiveRateLimiting:     true,
			QualityOfService:         true,
			PriorityBased:            true,
			DatabaseLimits: map[string]int{
				"0":  10000, // Default database
				"1":  8000,
				"2":  6000,
				"15": 2000,  // Common test database
			},
			KeyPatternLimits: map[string]int{
				"user:*":     10000,
				"session:*":  15000,
				"cache:*":    20000,
				"temp:*":     5000,
			},
			CommandLimits: map[string]int{
				"GET":        50000,
				"SET":        30000,
				"MGET":       10000,
				"MSET":       8000,
				"HGET":       20000,
				"HSET":       15000,
				"LPUSH":      10000,
				"RPUSH":      10000,
				"SADD":       12000,
				"ZADD":       8000,
				"PUBLISH":    5000,
				"SUBSCRIBE":  2000,
				"EVAL":       1000,
				"FLUSHALL":   10,
			},
			CostBasedLimiting: true,
			MaxQueryCost:      500,
			CostWindow:        time.Minute,
		},
		Metrics: &redis.MetricsConfig{
			Enabled:            true,
			CollectionInterval: 30 * time.Second,
			RetentionPeriod:    24 * time.Hour,
			ExportPrometheus:   true,
			ExportJSON:         false,
		},
	}

	// Create Redis cluster manager
	redisManager, err := redis.NewRedisManager(redisConfig)
	if err != nil {
		log.Fatalf("Failed to create Redis manager: %v", err)
	}

	// Register Redis protocol with the main rate limiter
	redisProtocol := redis.NewRedisProtocol(redisConfig.Protocol)
	rateLimiter.RegisterProtocolHandler(redisProtocol)

	// Set up graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle shutdown signals
	go func() {
		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
		<-sigChan
		
		log.Println("Received shutdown signal, stopping gracefully...")
		cancel()
	}()

	// Start the main rate limiter
	log.Println("Starting main rate limiter...")
	if err := rateLimiter.Start(); err != nil {
		log.Fatalf("Failed to start rate limiter: %v", err)
	}

	// Start Redis cluster manager
	log.Println("Starting Redis cluster manager...")
	if err := redisManager.Start(); err != nil {
		log.Fatalf("Failed to start Redis manager: %v", err)
	}

	log.Printf("Redis rate limiter started successfully")
	log.Printf("Monitoring Redis on ports: %v", cfg.Databases.Redis.Ports)
	log.Printf("Metrics available at: %s%s", cfg.Server.ListenAddress, cfg.Server.MetricsPath)

	// Wait for shutdown signal
	<-ctx.Done()

	// Stop components
	log.Println("Stopping Redis cluster manager...")
	if err := redisManager.Stop(); err != nil {
		log.Printf("Error stopping Redis manager: %v", err)
	}

	log.Println("Stopping main rate limiter...")
	if err := rateLimiter.Stop(); err != nil {
		log.Printf("Error stopping rate limiter: %v", err)
	} else {
		log.Println("Redis rate limiter stopped successfully")
	}
}