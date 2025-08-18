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
	"github.com/ebpf-ratelimit/db-limiter/pkg/protocols/cassandra"
)

func main() {
	// Load main framework configuration
	cfg := config.DefaultConfig()
	
	// Enable Cassandra in the configuration
	cfg.Databases.Cassandra.Enabled = true
	cfg.Databases.Cassandra.Ports = []int{9042, 9043, 9044}
	cfg.Databases.Cassandra.MaxConnections = 10000

	// Create the main rate limiter
	factory := core.NewFactory(cfg)
	rateLimiter, err := factory.CreateDatabaseRateLimiter()
	if err != nil {
		log.Fatalf("Failed to create rate limiter: %v", err)
	}

	// Create Cassandra-specific configuration
	cassandraConfig := &cassandra.CassandraConfig{
		Protocol: &cassandra.Config{
			DefaultPort:       9042,
			MaxFrameLength:    268435456,
			PingInterval:      30 * time.Second,
			ClusterMode:       true,
			ClusterEnabled:    true,
			MaxQueryLength:    1048576,
			SupportedVersions: []string{"3.0", "3.11", "4.0"},
			EnableSSL:         false,
			ConnectTimeout:    10 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      30 * time.Second,
			ProtocolVersion:   4,
			Compression:       "none",
		},
		Cluster: &cassandra.ClusterConfig{
			Nodes: []cassandra.NodeConfig{
				{
					Host:               "localhost",
					Port:               9042,
					Username:           "cassandra",
					Password:           "cassandra",
					Keyspace:           "test",
					Role:               cassandra.NodeRoleCoordinator,
					MaxConnections:     1000,
					Priority:           1,
					Weight:             1.0,
					Enabled:            true,
					Tags:               map[string]string{"datacenter": "dc1", "rack": "rack1"},
					Datacenter:         "datacenter1",
					Rack:               "rack1",
					Token:              1000,
					TokenRanges:        []cassandra.TokenRange{{Start: 0, End: 1000}},
					IsCoordinator:      true,
					IsSeed:             true,
					HealthCheckEnabled: true,
				},
				{
					Host:               "localhost",
					Port:               9043,
					Username:           "cassandra",
					Password:           "cassandra",
					Keyspace:           "test",
					Role:               cassandra.NodeRoleCoordinator,
					MaxConnections:     1000,
					Priority:           1,
					Weight:             1.0,
					Enabled:            true,
					Tags:               map[string]string{"datacenter": "dc1", "rack": "rack2"},
					Datacenter:         "datacenter1",
					Rack:               "rack2",
					Token:              2000,
					TokenRanges:        []cassandra.TokenRange{{Start: 1001, End: 2000}},
					IsCoordinator:      true,
					IsSeed:             false,
					HealthCheckEnabled: true,
				},
				{
					Host:               "localhost",
					Port:               9044,
					Username:           "cassandra",
					Password:           "cassandra",
					Keyspace:           "test",
					Role:               cassandra.NodeRoleNormal,
					MaxConnections:     800,
					Priority:           2,
					Weight:             0.8,
					Enabled:            true,
					Tags:               map[string]string{"datacenter": "dc2", "rack": "rack1"},
					Datacenter:         "datacenter2",
					Rack:               "rack1",
					Token:              3000,
					TokenRanges:        []cassandra.TokenRange{{Start: 2001, End: 3000}},
					IsCoordinator:      false,
					IsSeed:             false,
					HealthCheckEnabled: true,
				},
			},
			MaxTotalConnections:     10000,
			MaxConnPerNode:          1000,
			EnableClusterMode:       true,
			HealthCheckInterval:     30 * time.Second,
			HealthCheckTimeout:      5 * time.Second,
			MaxFailures:             3,
			ConnectionPooling:       true,
			PoolSize:                100,
			IdleTimeout:             5 * time.Minute,
			ConnectTimeout:          10 * time.Second,
			ReadTimeout:             30 * time.Second,
			WriteTimeout:            30 * time.Second,
			RateLimitingEnabled:     true,
			DefaultRateLimit:        1000,
			BurstLimit:              2000,
			TokenAware:              true,
			PreferLocalReplicas:     true,
			AutoFailover:            true,
			FailoverTimeout:         30 * time.Second,
			ConsistencyLevel:        cassandra.ConsistencyOne,
			ReplicationFactor:       3,
			Datacenter:              "datacenter1",
			LocalDatacenterOnly:     false,
		},
		Routing: &cassandra.RoutingPolicy{
			Strategy:            cassandra.RoutingStrategyTokenAware,
			LoadBalancing:       cassandra.LoadBalancingModeAdaptive,
			TokenAware:          true,
			DatacenterAware:     true,
			RackAware:           false,
			LocalDatacenter:     "datacenter1",
			MaxRetries:          3,
			RetryDelay:          100 * time.Millisecond,
			HealthCheckEnabled:  true,
			CircuitBreaker:      true,
			CircuitBreakerConfig: &cassandra.CircuitBreakerConfig{
				FailureThreshold: 5,
				RecoveryTimeout:  30 * time.Second,
				HalfOpenRequests: 3,
				SuccessThreshold: 2,
			},
			FailoverEnabled:          true,
			FailoverTimeout:          5 * time.Second,
			PreferLocalReplicas:      true,
			ReplicaSelectionStrategy: "token_aware",
		},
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

	log.Printf("Cassandra cluster rate limiter started successfully")
	log.Printf("Monitoring Cassandra cluster nodes:")
	for _, node := range cassandraConfig.Cluster.Nodes {
		if node.Enabled {
			log.Printf("  - %s:%d (role: %s, datacenter: %s, rack: %s, max connections: %d)", 
				node.Host, node.Port, node.Role, node.Datacenter, node.Rack, node.MaxConnections)
		}
	}
	log.Printf("Metrics available at: %s", cfg.Server.ListenAddress+cfg.Server.MetricsPath)

	// Start demonstration of rate limiting
	go demonstrateRateLimiting(cassandraManager)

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
		log.Println("Rate limiter stopped successfully")
	}
}

// demonstrateRateLimiting shows how the Cassandra rate limiting works
func demonstrateRateLimiting(cassandraManager *cassandra.CassandraManager) {
	// Wait a bit for the system to start up
	time.Sleep(5 * time.Second)

	log.Println("=== Demonstrating Cassandra Cluster Rate Limiting ===")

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

		// Test connection request with STARTUP frame
		startupPacket := createMockCassandraStartupPacket()
		decision, err := cassandraManager.ProcessConnectionRequest(clientAddr, startupPacket)
		if err != nil {
			log.Printf("Error processing connection: %v", err)
			continue
		}

		if decision.Allowed {
			log.Printf("✓ Connection ALLOWED to node: %s", decision.TargetNode)
			log.Printf("  Reason: %s", decision.Reason)
			
			if decision.RoutingInfo != nil {
				log.Printf("  Routing strategy: %s (confidence: %.2f)", 
					decision.RoutingInfo.Strategy, decision.RoutingInfo.Confidence)
				
				if decision.RoutingInfo.TokenInfo != nil {
					log.Printf("  Token: %d, Token-aware: %t", 
						decision.RoutingInfo.TokenInfo.Token, decision.RoutingInfo.TokenInfo.IsTokenAware)
				}
			}

			// Test various CQL queries
			testQueries := []struct {
				name   string
				packet []byte
			}{
				{"SELECT * FROM users WHERE id = ?", createMockCassandraQuery("SELECT * FROM users WHERE id = ?")},
				{"INSERT INTO orders (id, user_id, total) VALUES (?, ?, ?)", createMockCassandraQuery("INSERT INTO orders (id, user_id, total) VALUES (?, ?, ?)")},
				{"UPDATE users SET last_login = ? WHERE id = ?", createMockCassandraQuery("UPDATE users SET last_login = ? WHERE id = ?")},
				{"DELETE FROM sessions WHERE expired < ?", createMockCassandraQuery("DELETE FROM sessions WHERE expired < ?")},
				{"SELECT COUNT(*) FROM products", createMockCassandraQuery("SELECT COUNT(*) FROM products")},
				{"CREATE TABLE temp_table (id UUID PRIMARY KEY)", createMockCassandraQuery("CREATE TABLE temp_table (id UUID PRIMARY KEY)")},
				{"SELECT * FROM logs WHERE date = ? ALLOW FILTERING", createMockCassandraQuery("SELECT * FROM logs WHERE date = ? ALLOW FILTERING")},
				{"USE production", createMockCassandraQuery("USE production")},
				{"BEGIN BATCH INSERT INTO users VALUES (1, 'John'); INSERT INTO users VALUES (2, 'Jane'); APPLY BATCH", createMockCassandraQuery("BEGIN BATCH INSERT INTO users VALUES (1, 'John'); INSERT INTO users VALUES (2, 'Jane'); APPLY BATCH")},
				{"DESCRIBE TABLE users", createMockCassandraQuery("DESCRIBE TABLE users")},
			}

			for _, testQuery := range testQueries {
				queryDecision, err := cassandraManager.ProcessQuery(clientAddr, testQuery.packet, decision.TargetNode)
				if err != nil {
					log.Printf("  Query %s ERROR: %v", testQuery.name, err)
				} else if queryDecision.Allowed {
					targetNode := queryDecision.TargetNode
					if targetNode == "" {
						targetNode = decision.TargetNode
					}
					
					log.Printf("  ✓ Query %s ALLOWED → %s", testQuery.name, targetNode)
					
					if queryDecision.Command != nil && queryDecision.Command.Query != nil {
						query := queryDecision.Command.Query
						log.Printf("    Query type: %s, Keyspace: %s, Table: %s", 
							query.Type.String(), query.Keyspace, query.Table)
					}
				} else {
					log.Printf("  ✗ Query %s DENIED: %s", testQuery.name, queryDecision.Reason)
					if queryDecision.RetryAfter > 0 {
						log.Printf("    Retry after: %v", queryDecision.RetryAfter)
					}
				}
			}

		} else {
			log.Printf("✗ Connection DENIED: %s", decision.Reason)
			if decision.RetryAfter > 0 {
				log.Printf("  Retry after: %v", decision.RetryAfter)
			}
		}

		// Show current status
		status := cassandraManager.GetStatus()
		log.Printf("  Cluster status: %d/%d healthy nodes, %d total connections", 
			status.HealthyNodes, status.TotalNodes, status.TotalConnections)
		log.Printf("  Coordinators/Seeds: %d/%d, Datacenters: %d, Token ranges: %d", 
			status.Coordinators, status.Seeds, status.Datacenters, status.TokenRanges)

		time.Sleep(1 * time.Second)
	}

	// Test rate limiting with rapid queries
	log.Println("\n--- Testing Rate Limiting with Rapid Queries ---")
	rapidClient, _ := net.ResolveTCPAddr("tcp", "192.168.1.200:60000")
	
	// First establish connection
	startupPacket := createMockCassandraStartupPacket()
	connDecision, _ := cassandraManager.ProcessConnectionRequest(rapidClient, startupPacket)
	
	if connDecision.Allowed {
		allowedCount := 0
		deniedCount := 0
		
		for i := 0; i < 100; i++ {
			query := fmt.Sprintf("SELECT * FROM users WHERE id = %d", i)
			queryPacket := createMockCassandraQuery(query)
			queryDecision, _ := cassandraManager.ProcessQuery(rapidClient, queryPacket, connDecision.TargetNode)
			if queryDecision.Allowed {
				allowedCount++
			} else {
				deniedCount++
			}
			time.Sleep(10 * time.Millisecond)
		}
		
		log.Printf("Rapid queries result: %d allowed, %d denied", allowedCount, deniedCount)
	}

	// Test token-aware routing
	log.Println("\n--- Testing Token-Aware Routing ---")
	testClient, _ := net.ResolveTCPAddr("tcp", "192.168.1.300:60001")
	
	tokenAwareQueries := []struct {
		query            string
		expectedBehavior string
	}{
		{"SELECT * FROM users WHERE id = 123", "should route to token-appropriate node"},
		{"INSERT INTO orders (id, user_id) VALUES (456, 123)", "should route to token-appropriate node"},
		{"SELECT * FROM system.local", "should route to any coordinator"},
		{"CREATE KEYSPACE test_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}", "should route to coordinator"},
	}

	startupPacket = createMockCassandraStartupPacket()
	connDecision, _ = cassandraManager.ProcessConnectionRequest(testClient, startupPacket)
	
	if connDecision.Allowed {
		for _, test := range tokenAwareQueries {
			queryPacket := createMockCassandraQuery(test.query)
			queryDecision, _ := cassandraManager.ProcessQuery(testClient, queryPacket, "")
			
			if queryDecision.Allowed {
				log.Printf("Query: %s → %s (%s)", test.query, queryDecision.TargetNode, test.expectedBehavior)
			} else {
				log.Printf("Query: %s → DENIED: %s", test.query, queryDecision.Reason)
			}
		}
	}

	// Show final cluster status
	log.Println("\n--- Final Cluster Status ---")
	status := cassandraManager.GetStatus()
	log.Printf("Total nodes: %d", status.TotalNodes)
	log.Printf("Healthy nodes: %d", status.HealthyNodes)
	log.Printf("Coordinators: %d", status.Coordinators)
	log.Printf("Seeds: %d", status.Seeds)
	log.Printf("Total connections: %d", status.TotalConnections)
	log.Printf("Client affinity entries: %d", status.AffinityEntries)
	log.Printf("Datacenters: %d", status.Datacenters)
	log.Printf("Token ranges: %d", status.TokenRanges)

	if status.ClusterStats != nil {
		for nodeID, stats := range status.ClusterStats.NodeStats {
			log.Printf("Node %s: %d/%d connections, healthy: %v, role: %s, datacenter: %s", 
				nodeID, stats.ActiveConnections, stats.MaxConnections, 
				stats.IsHealthy, stats.Role, stats.Datacenter)
		}
	}
}

// createMockCassandraStartupPacket creates a mock Cassandra STARTUP packet
func createMockCassandraStartupPacket() []byte {
	// Cassandra STARTUP frame
	// Version 4, no flags, stream 0, STARTUP opcode (0x01)
	header := []byte{0x04, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x16}
	
	// STARTUP body: map with CQL_VERSION
	body := []byte{
		0x00, 0x01, // map size = 1
		0x00, 0x0B, // key length = 11
	}
	body = append(body, []byte("CQL_VERSION")...) // key = "CQL_VERSION"
	body = append(body, []byte{0x00, 0x05}...)    // value length = 5
	body = append(body, []byte("3.0.0")...)       // value = "3.0.0"
	
	return append(header, body...)
}

// createMockCassandraQuery creates a mock Cassandra query packet
func createMockCassandraQuery(query string) []byte {
	// Cassandra QUERY frame
	// Version 4, no flags, stream 1, QUERY opcode (0x07)
	queryBytes := []byte(query)
	bodyLength := 4 + len(queryBytes) + 2 + 1 // query length + query + consistency + flags
	
	header := []byte{0x04, 0x00, 0x00, 0x01, 0x07}
	header = append(header, []byte{
		byte(bodyLength >> 24),
		byte(bodyLength >> 16),
		byte(bodyLength >> 8),
		byte(bodyLength),
	}...)
	
	// QUERY body
	body := []byte{
		byte(len(queryBytes) >> 24),
		byte(len(queryBytes) >> 16),
		byte(len(queryBytes) >> 8),
		byte(len(queryBytes)),
	}
	body = append(body, queryBytes...)    // query string
	body = append(body, []byte{0x00, 0x01}...) // consistency level = ONE
	body = append(body, 0x00)             // flags = 0
	
	return append(header, body...)
}

// Helper function to demonstrate cost-based rate limiting
func demonstrateCostBasedLimiting() {
	log.Println("\n--- Cassandra Query Cost Examples ---")
	
	queries := []string{
		"SELECT id FROM users WHERE id = ?",                    // Low cost
		"SELECT * FROM users WHERE id = ?",                     // Low cost
		"SELECT * FROM users WHERE email = ? ALLOW FILTERING", // High cost (ALLOW FILTERING)
		"SELECT u.*, o.* FROM users u, orders o WHERE u.id = o.user_id", // High cost (no JOIN syntax, but cross-table)
		"SELECT COUNT(*) FROM users",                           // Medium cost
		"CREATE MATERIALIZED VIEW user_by_email AS SELECT * FROM users WHERE email IS NOT NULL PRIMARY KEY (email, id)", // Very high cost
		"BEGIN BATCH INSERT INTO users VALUES (1, 'test'); UPDATE users SET name = 'test2' WHERE id = 1; APPLY BATCH", // Batch cost
	}
	
	for _, query := range queries {
		// In a real implementation, we would calculate actual costs
		log.Printf("Query: %s", query)
		log.Printf("  Estimated cost: [would be calculated based on complexity]")
	}
}