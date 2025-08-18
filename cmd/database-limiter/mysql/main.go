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
	"github.com/ebpf-ratelimit/db-limiter/pkg/protocols/mysql"
)

func main() {
	log.Printf("Starting MySQL-specific rate limiter...")

	// Load configuration optimized for MySQL
	cfg := config.DefaultConfig()
	
	// Enable only MySQL
	cfg.Databases.MySQL.Enabled = true
	cfg.Databases.MySQL.Ports = []int{3306, 3307, 3308}
	cfg.Databases.MySQL.MaxConnections = 10000
	
	// Disable other databases for focused deployment
	cfg.Databases.MongoDB.Enabled = false
	cfg.Databases.Redis.Enabled = false
	cfg.Databases.Cassandra.Enabled = false

	// Create the main rate limiter
	factory := core.NewFactory(cfg)
	rateLimiter, err := factory.CreateDatabaseRateLimiter()
	if err != nil {
		log.Fatalf("Failed to create rate limiter: %v", err)
	}

	// Create MySQL-specific configuration
	mysqlConfig := &mysql.MySQLConfig{
		Protocol: mysql.DefaultConfig(),
		Cluster:  mysql.DefaultClusterConfig(),
		Routing:  mysql.DefaultRoutingPolicy(),
		RateLimit: &mysql.RateLimitConfig{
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
				"mysql":       1000,
				"test":        10000,
				"production":  5000,
				"staging":     2000,
				"development": 1000,
			},
			TableLimits: map[string]int{
				"users":    5000,
				"orders":   3000,
				"products": 2000,
				"logs":     1000,
				"sessions": 8000,
			},
			QueryPatternLimits: map[string]int{
				"SELECT * FROM users WHERE id = ?":     1000,
				"INSERT INTO orders":                    500,
				"UPDATE users SET last_login = ?":      2000,
				"REGEX:SELECT .* FROM .* WHERE .*":     100,
			},
			CostBasedLimiting: true,
			MaxQueryCost:      1000,
			CostWindow:        time.Minute,
		},
		Metrics: &mysql.MetricsConfig{
			Enabled:            true,
			CollectionInterval: 30 * time.Second,
			RetentionPeriod:    24 * time.Hour,
			ExportPrometheus:   true,
			ExportJSON:         false,
		},
	}

	// Create MySQL cluster manager
	mysqlManager, err := mysql.NewMySQLManager(mysqlConfig)
	if err != nil {
		log.Fatalf("Failed to create MySQL manager: %v", err)
	}

	// Register MySQL protocol with the main rate limiter
	mysqlProtocol := mysql.NewMySQLProtocol(mysqlConfig.Protocol)
	rateLimiter.RegisterProtocolHandler(mysqlProtocol)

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

	// Start MySQL cluster manager
	log.Println("Starting MySQL cluster manager...")
	if err := mysqlManager.Start(); err != nil {
		log.Fatalf("Failed to start MySQL manager: %v", err)
	}

	log.Printf("MySQL rate limiter started successfully")
	log.Printf("Monitoring MySQL on ports: %v", cfg.Databases.MySQL.Ports)
	log.Printf("Metrics available at: %s%s", cfg.Server.ListenAddress, cfg.Server.MetricsPath)

	// Wait for shutdown signal
	<-ctx.Done()

	// Stop components
	log.Println("Stopping MySQL cluster manager...")
	if err := mysqlManager.Stop(); err != nil {
		log.Printf("Error stopping MySQL manager: %v", err)
	}

	log.Println("Stopping main rate limiter...")
	if err := rateLimiter.Stop(); err != nil {
		log.Printf("Error stopping rate limiter: %v", err)
	} else {
		log.Println("MySQL rate limiter stopped successfully")
	}
}