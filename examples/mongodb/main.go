package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/config"
	"github.com/ebpf-ratelimit/db-limiter/pkg/core"
	"github.com/ebpf-ratelimit/db-limiter/pkg/protocols/mongodb"
)

func main() {
	// Load main framework configuration
	cfg := config.DefaultConfig()
	
	// Enable MongoDB in the configuration
	cfg.Databases.MongoDB.Enabled = true
	cfg.Databases.MongoDB.Ports = []int{27017, 27018, 27019}
	cfg.Databases.MongoDB.MaxConnections = 5000

	// Create the main rate limiter
	factory := core.NewFactory(cfg)
	rateLimiter, err := factory.CreateDatabaseRateLimiter()
	if err != nil {
		log.Fatalf("Failed to create rate limiter: %v", err)
	}

	// Create MongoDB-specific configuration
	mongoConfig := &mongodb.MongoDBConfig{
		Protocol: &mongodb.Config{
			DefaultPort:       27017,
			MaxBSONSize:       16777216,
			HandshakeTimeout:  10 * time.Second,
			ClusterMode:       true,
			MongosEnabled:     true,
			MaxConnPerMongos:  1000,
			ShardingEnabled:   true,
		},
		Cluster: &mongodb.ClusterConfig{
			MongosInstances: []mongodb.MongosConfig{
				{
					Host:           "localhost",
					Port:           27017,
					MaxConnections: 1000,
					Priority:       1,
					Enabled:        true,
					Tags:           map[string]string{"datacenter": "dc1", "rack": "r1"},
				},
				{
					Host:           "localhost",
					Port:           27018,
					MaxConnections: 1000,
					Priority:       1,
					Enabled:        true,
					Tags:           map[string]string{"datacenter": "dc1", "rack": "r2"},
				},
				{
					Host:           "localhost",
					Port:           27019,
					MaxConnections: 800,
					Priority:       2,
					Enabled:        true,
					Tags:           map[string]string{"datacenter": "dc2", "rack": "r1"},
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
		},
		Routing: &mongodb.RoutingPolicy{
			Strategy:           mongodb.RoutingStrategyLeastConnections,
			EnableAffinity:     true,
			AffinityTimeout:    30 * time.Minute,
			LoadBalancing:      mongodb.LoadBalancingModeAdaptive,
			FailoverEnabled:    true,
			FailoverTimeout:    5 * time.Second,
			ShardKeyAware:      true,
			ReadPreference:     mongodb.ReadPreferencePrimaryPreferred,
			WriteConcern: mongodb.WriteConcern{
				W:        "majority",
				J:        true,
				WTimeout: 10000,
			},
		},
		RateLimit: &mongodb.RateLimitConfig{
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

	log.Printf("MongoDB cluster rate limiter started successfully")
	log.Printf("Monitoring mongos instances:")
	for _, mongos := range mongoConfig.Cluster.MongosInstances {
		if mongos.Enabled {
			log.Printf("  - %s:%d (max connections: %d, priority: %d)", 
				mongos.Host, mongos.Port, mongos.MaxConnections, mongos.Priority)
		}
	}
	log.Printf("Metrics available at: %s", cfg.Server.ListenAddress+cfg.Server.MetricsPath)

	// Start demonstration of rate limiting
	go demonstrateRateLimiting(mongoManager)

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
		log.Println("Rate limiter stopped successfully")
	}
}

// demonstrateRateLimiting shows how the MongoDB rate limiting works
func demonstrateRateLimiting(mongoManager *mongodb.MongoDBManager) {
	// Wait a bit for the system to start up
	time.Sleep(5 * time.Second)

	log.Println("=== Demonstrating MongoDB Cluster Rate Limiting ===")

	// Simulate MongoDB handshake packet
	handshakePacket := createMockMongoDBHandshakePacket()

	// Simulate different client connections
	clients := []string{
		"192.168.1.100:12345",
		"192.168.1.101:23456", 
		"192.168.1.102:34567",
		"10.0.0.50:45678",
		"10.0.0.51:56789",
	}

	for i, clientStr := range clients {
		clientAddr, _ := net.ResolveTCPAddr("tcp", clientStr)
		
		log.Printf("\n--- Testing client %d: %s ---", i+1, clientStr)

		// Test connection request
		decision, err := mongoManager.ProcessConnectionRequest(clientAddr, handshakePacket)
		if err != nil {
			log.Printf("Error processing connection: %v", err)
			continue
		}

		if decision.Allowed {
			log.Printf("✓ Connection ALLOWED to mongos: %s", decision.TargetMongos)
			log.Printf("  Reason: %s", decision.Reason)
			
			if decision.RoutingInfo != nil {
				log.Printf("  Routing strategy: %s (confidence: %.2f)", 
					decision.RoutingInfo.Reason, decision.RoutingInfo.Confidence)
			}

			// Test some operations
			testOperations := []mongodb.OperationType{
				mongodb.OperationTypeQuery,
				mongodb.OperationTypeInsert,
				mongodb.OperationTypeUpdate,
			}

			for _, op := range testOperations {
				opDecision, err := mongoManager.ProcessOperation(clientAddr, op, "testdb")
				if err != nil {
					log.Printf("  Operation %s ERROR: %v", mongodb.OperationTypeToString(op), err)
				} else if opDecision.Allowed {
					log.Printf("  ✓ Operation %s ALLOWED", mongodb.OperationTypeToString(op))
				} else {
					log.Printf("  ✗ Operation %s DENIED: %s", mongodb.OperationTypeToString(op), opDecision.Reason)
				}
			}

		} else {
			log.Printf("✗ Connection DENIED: %s", decision.Reason)
			if decision.RetryAfter > 0 {
				log.Printf("  Retry after: %v", decision.RetryAfter)
			}
		}

		// Show current status
		status := mongoManager.GetStatus()
		log.Printf("  Cluster status: %d/%d healthy mongos, %d total connections", 
			status.HealthyMongos, status.TotalMongos, status.TotalConnections)

		time.Sleep(1 * time.Second)
	}

	// Test rate limiting by making many rapid requests
	log.Println("\n--- Testing Rate Limiting with Rapid Requests ---")
	rapidClient, _ := net.ResolveTCPAddr("tcp", "192.168.1.200:60000")
	
	allowedCount := 0
	deniedCount := 0
	
	for i := 0; i < 20; i++ {
		decision, _ := mongoManager.ProcessConnectionRequest(rapidClient, handshakePacket)
		if decision.Allowed {
			allowedCount++
		} else {
			deniedCount++
		}
		time.Sleep(100 * time.Millisecond)
	}
	
	log.Printf("Rapid requests result: %d allowed, %d denied", allowedCount, deniedCount)

	// Show final cluster status
	log.Println("\n--- Final Cluster Status ---")
	status := mongoManager.GetStatus()
	log.Printf("Total mongos instances: %d", status.TotalMongos)
	log.Printf("Healthy mongos instances: %d", status.HealthyMongos)
	log.Printf("Total connections: %d", status.TotalConnections)
	log.Printf("Client affinity entries: %d", status.AffinityEntries)

	if status.ClusterStats != nil {
		for mongosID, stats := range status.ClusterStats.MongosStats {
			log.Printf("Mongos %s: %d/%d connections, healthy: %v", 
				mongosID, stats.ActiveConnections, stats.MaxConnections, stats.IsHealthy)
		}
	}
}

// createMockMongoDBHandshakePacket creates a mock MongoDB isMaster/hello packet for testing
func createMockMongoDBHandshakePacket() []byte {
	// This is a simplified mock packet - in practice, you'd want a proper MongoDB packet
	// MongoDB OP_MSG with isMaster command
	packet := make([]byte, 100)
	
	// Message length (little endian)
	packet[0] = 100
	packet[1] = 0
	packet[2] = 0
	packet[3] = 0
	
	// Request ID
	packet[4] = 1
	packet[5] = 0
	packet[6] = 0
	packet[7] = 0
	
	// Response to
	packet[8] = 0
	packet[9] = 0
	packet[10] = 0
	packet[11] = 0
	
	// Op code (OP_MSG = 2013)
	packet[12] = 213  // 2013 & 0xFF
	packet[13] = 7    // (2013 >> 8) & 0xFF
	packet[14] = 0
	packet[15] = 0
	
	// Mock payload with "isMaster" string
	isMasterStr := "isMaster"
	copy(packet[16:], []byte(isMasterStr))
	
	return packet
}

// Helper function to convert operation type to string (would be in the actual package)
func (op mongodb.OperationType) String() string {
	switch op {
	case mongodb.OperationTypeQuery:
		return "query"
	case mongodb.OperationTypeInsert:
		return "insert"
	case mongodb.OperationTypeUpdate:
		return "update"
	default:
		return "unknown"
	}
}