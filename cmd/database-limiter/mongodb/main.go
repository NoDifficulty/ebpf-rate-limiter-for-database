package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/config"
	"github.com/ebpf-ratelimit/db-limiter/pkg/core"
	"github.com/ebpf-ratelimit/db-limiter/pkg/protocols/mongodb"
)

func main() {
	log.Printf("Starting MongoDB-specific rate limiter...")

	// Load configuration optimized for MongoDB
	cfg := config.DefaultConfig()
	
	// Enable only MongoDB
	cfg.Databases.MongoDB.Enabled = true
	cfg.Databases.MongoDB.Ports = []int{27017, 27018, 27019}
	cfg.Databases.MongoDB.MaxConnections = 10000
	
	// Disable other databases for focused deployment
	cfg.Databases.Redis.Enabled = false
	cfg.Databases.MySQL.Enabled = false
	cfg.Databases.Cassandra.Enabled = false

	// Create the main rate limiter
	factory := core.NewFactory(cfg)
	rateLimiter, err := factory.CreateDatabaseRateLimiter()
	if err != nil {
		log.Fatalf("Failed to create rate limiter: %v", err)
	}

	// Create MongoDB-specific configuration
	mongoConfig := &mongodb.MongoDBConfig{
		Protocol: mongodb.DefaultConfig(),
		Cluster:  mongodb.DefaultClusterConfig(),
		Routing:  mongodb.DefaultRoutingPolicy(),
		RateLimit: &mongodb.RateLimitConfig{
			GlobalConnectionLimit:    10000,
			GlobalQueryLimit:         1000000,
			PerClientConnectionLimit: 100,
			PerClientQueryLimit:      10000,
			PerNodeConnectionLimit:   5000,
			PerNodeQueryLimit:        500000,
			SelectQueryLimit:         50000,
			InsertQueryLimit:         20000,
			UpdateQueryLimit:         15000,
			DeleteQueryLimit:         10000,
			DDLQueryLimit:            1000,
			AdminQueryLimit:          500,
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
				"admin":       1000,
				"test":        10000,
				"production":  5000,
				"staging":     2000,
				"development": 1000,
			},
			CollectionLimits: map[string]int{
				"users":        5000,
				"orders":       3000,
				"products":     2000,
				"logs":         1000,
				"sessions":     8000,
			},
			QueryPatternLimits: map[string]int{
				"find":      20000,
				"insert":    10000,
				"update":    8000,
				"delete":    5000,
				"aggregate": 3000,
			},
			CostBasedLimiting: true,
			MaxQueryCost:      1000,
			CostWindow:        time.Minute,
		},
		Metrics: &mongodb.MetricsConfig{
			Enabled:            true,
			CollectionInterval: 30 * time.Second,
			RetentionPeriod:    24 * time.Hour,
			ExportPrometheus:   true,
			ExportJSON:         false,
		},
	}

	// Create MongoDB cluster manager
	mongoManager, err := mongodb.NewMongoDBManager(mongoConfig)
	if err != nil {
		log.Fatalf("Failed to create MongoDB manager: %v", err)
	}

	// Register MongoDB protocol with the main rate limiter
	mongoProtocol := mongodb.NewMongoDBProtocol(mongoConfig.Protocol)
	rateLimiter.RegisterProtocolHandler(mongoProtocol)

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

	// Start MongoDB cluster manager
	log.Println("Starting MongoDB cluster manager...")
	if err := mongoManager.Start(); err != nil {
		log.Fatalf("Failed to start MongoDB manager: %v", err)
	}

	log.Printf("MongoDB rate limiter started successfully")
	log.Printf("Monitoring MongoDB on ports: %v", cfg.Databases.MongoDB.Ports)
	log.Printf("Metrics available at: %s%s", cfg.Server.ListenAddress, cfg.Server.MetricsPath)

	// Wait for shutdown signal
	<-ctx.Done()

	// Stop components
	log.Println("Stopping MongoDB cluster manager...")
	if err := mongoManager.Stop(); err != nil {
		log.Printf("Error stopping MongoDB manager: %v", err)
	}

	log.Println("Stopping main rate limiter...")
	if err := rateLimiter.Stop(); err != nil {
		log.Printf("Error stopping rate limiter: %v", err)
	} else {
		log.Println("MongoDB rate limiter stopped successfully")
	}
}