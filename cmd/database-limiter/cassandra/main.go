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
	"github.com/ebpf-ratelimit/db-limiter/pkg/protocols/cassandra"
)

func main() {
	log.Printf("Starting Cassandra-specific rate limiter...")

	// Load configuration optimized for Cassandra
	cfg := config.DefaultConfig()
	
	// Enable only Cassandra
	cfg.Databases.Cassandra.Enabled = true
	cfg.Databases.Cassandra.Ports = []int{9042, 9043, 9044}
	cfg.Databases.Cassandra.MaxConnections = 10000
	
	// Disable other databases for focused deployment
	cfg.Databases.MongoDB.Enabled = false
	cfg.Databases.Redis.Enabled = false
	cfg.Databases.MySQL.Enabled = false

	// Create the main rate limiter
	factory := core.NewFactory(cfg)
	rateLimiter, err := factory.CreateDatabaseRateLimiter()
	if err != nil {
		log.Fatalf("Failed to create rate limiter: %v", err)
	}

	// Create Cassandra-specific configuration
	cassandraConfig := &cassandra.CassandraConfig{
		Protocol: cassandra.DefaultConfig(),
		Cluster:  cassandra.DefaultClusterConfig(),
		Routing:  cassandra.DefaultRoutingPolicy(),
		RateLimit: &cassandra.RateLimitConfig{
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
			BatchQueryLimit:          5000,
			ConnectionWindow:         time.Minute,
			QueryWindow:              time.Second,
			ConnectionBurst:          50,
			QueryBurst:               1000,
			StrictEnforcement:        false,
			GracePeriod:              30 * time.Second,
			AdaptiveRateLimiting:     true,
			QualityOfService:         true,
			PriorityBased:            true,
			KeyspaceLimits: map[string]int{
				"system":      1000,
				"test":        10000,
				"production":  5000,
				"staging":     2000,
				"development": 1000,
			},
			TableLimits: map[string]int{
				"users":     5000,
				"orders":    3000,
				"products":  2000,
				"logs":      1000,
				"sessions":  8000,
			},
			QueryPatternLimits: map[string]int{
				"SELECT * FROM users WHERE id = ?":     1000,
				"INSERT INTO orders":                    500,
				"UPDATE users SET last_login = ?":      2000,
				"REGEX:SELECT .* FROM .* WHERE .*":     100,
			},
			ConsistencyLevelLimits: map[cassandra.ConsistencyLevel]int{
				cassandra.ConsistencyAll:    100,
				cassandra.ConsistencyQuorum: 1000,
				cassandra.ConsistencyOne:    10000,
			},
			CostBasedLimiting:  true,
			MaxQueryCost:       1000,
			CostWindow:         time.Minute,
			TokenBasedLimiting: true,
			DatacenterLimits: map[string]int{
				"datacenter1": 8000,
				"datacenter2": 5000,
			},
		},
		Metrics: &cassandra.MetricsConfig{
			Enabled:            true,
			CollectionInterval: 30 * time.Second,
			RetentionPeriod:    24 * time.Hour,
			ExportPrometheus:   true,
			ExportJSON:         false,
		},
	}

	// Create Cassandra cluster manager
	cassandraManager, err := cassandra.NewCassandraManager(cassandraConfig)
	if err != nil {
		log.Fatalf("Failed to create Cassandra manager: %v", err)
	}

	// Register Cassandra protocol with the main rate limiter
	cassandraProtocol := cassandra.NewCassandraProtocol(cassandraConfig.Protocol)
	rateLimiter.RegisterProtocolHandler(cassandraProtocol)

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

	// Start Cassandra cluster manager
	log.Println("Starting Cassandra cluster manager...")
	if err := cassandraManager.Start(); err != nil {
		log.Fatalf("Failed to start Cassandra manager: %v", err)
	}

	log.Printf("Cassandra rate limiter started successfully")
	log.Printf("Monitoring Cassandra on ports: %v", cfg.Databases.Cassandra.Ports)
	log.Printf("Metrics available at: %s%s", cfg.Server.ListenAddress, cfg.Server.MetricsPath)

	// Wait for shutdown signal
	<-ctx.Done()

	// Stop components
	log.Println("Stopping Cassandra cluster manager...")
	if err := cassandraManager.Stop(); err != nil {
		log.Printf("Error stopping Cassandra manager: %v", err)
	}

	log.Println("Stopping main rate limiter...")
	if err := rateLimiter.Stop(); err != nil {
		log.Printf("Error stopping rate limiter: %v", err)
	} else {
		log.Println("Cassandra rate limiter stopped successfully")
	}
}