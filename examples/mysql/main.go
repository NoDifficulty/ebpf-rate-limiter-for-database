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
	"github.com/ebpf-ratelimit/db-limiter/pkg/protocols/mysql"
)

func main() {
	// Load main framework configuration
	cfg := config.DefaultConfig()
	
	// Enable MySQL in the configuration
	cfg.Databases.MySQL.Enabled = true
	cfg.Databases.MySQL.Ports = []int{3306, 3307, 3308}
	cfg.Databases.MySQL.MaxConnections = 10000

	// Create the main rate limiter
	factory := core.NewFactory(cfg)
	rateLimiter, err := factory.CreateDatabaseRateLimiter()
	if err != nil {
		log.Fatalf("Failed to create rate limiter: %v", err)
	}

	// Create MySQL-specific configuration
	mysqlConfig := &mysql.MySQLConfig{
		Protocol: &mysql.Config{
			DefaultPort:       3306,
			MaxPacketSize:     16777216,
			PingInterval:      30 * time.Second,
			ClusterMode:       true,
			ClusterEnabled:    true,
			MaxQueryLength:    1048576,
			SupportedVersions: []string{"5.7", "8.0", "8.1"},
			EnableSSL:         false,
			ConnectTimeout:    10 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      30 * time.Second,
		},
		Cluster: &mysql.ClusterConfig{
			Nodes: []mysql.NodeConfig{
				{
					Host:           "localhost",
					Port:           3306,
					Username:       "root",
					Password:       "password",
					Database:       "test",
					Role:           mysql.NodeRoleMaster,
					MaxConnections: 1000,
					Priority:       1,
					Weight:         1.0,
					Enabled:        true,
					ReadOnly:       false,
					Tags:           map[string]string{"datacenter": "dc1", "rack": "r1"},
				},
				{
					Host:           "localhost",
					Port:           3307,
					Username:       "root",
					Password:       "password",
					Database:       "test",
					Role:           mysql.NodeRoleMaster,
					MaxConnections: 1000,
					Priority:       1,
					Weight:         1.0,
					Enabled:        true,
					ReadOnly:       false,
					Tags:           map[string]string{"datacenter": "dc1", "rack": "r2"},
				},
				{
					Host:           "localhost",
					Port:           3308,
					Username:       "root",
					Password:       "password",
					Database:       "test",
					Role:           mysql.NodeRoleSlave,
					MaxConnections: 800,
					Priority:       2,
					Weight:         0.8,
					Enabled:        true,
					ReadOnly:       true,
					Tags:           map[string]string{"datacenter": "dc2", "rack": "r1", "master": "localhost:3306"},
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
			ReadWriteSplit:          true,
			PreferLocalRead:         false,
			AutoFailover:            true,
			FailoverTimeout:         30 * time.Second,
			ReplicationLagThreshold: 5 * time.Second,
		},
		Routing: &mysql.RoutingPolicy{
			Strategy:            mysql.RoutingStrategyReadWriteSplit,
			LoadBalancing:       mysql.LoadBalancingModeAdaptive,
			ReadPreference:      mysql.ReadPreferenceMasterPreferred,
			EnableAffinity:      true,
			AffinityTimeout:     30 * time.Minute,
			FailoverEnabled:     true,
			FailoverTimeout:     5 * time.Second,
			MaxRetries:          3,
			RetryDelay:          100 * time.Millisecond,
			HealthCheckEnabled:  true,
			CircuitBreaker:      true,
			CircuitBreakerConfig: &mysql.CircuitBreakerConfig{
				FailureThreshold: 5,
				RecoveryTimeout:  30 * time.Second,
				HalfOpenRequests: 3,
				SuccessThreshold: 2,
			},
		},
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
			GracePeriod:             30 * time.Second,
			AdaptiveRateLimiting:    true,
			QualityOfService:        true,
			PriorityBased:           true,
			DatabaseLimits: map[string]int{
				"test":        10000,
				"production":  5000,
				"staging":     2000,
				"development": 1000,
			},
			TableLimits: map[string]int{
				"users":        5000,
				"orders":       3000,
				"products":     2000,
				"logs":         1000,
				"sessions":     8000,
			},
			QueryPatternLimits: map[string]int{
				"SELECT * FROM users WHERE id = ?":     1000,
				"INSERT INTO orders":                    500,
				"UPDATE users SET last_login = ?":      2000,
				"REGEX:SELECT .* FROM .* WHERE .*":     100,
			},
			CostBasedLimiting:       true,
			MaxQueryCost:            1000,
			CostWindow:              time.Minute,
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

	log.Printf("MySQL cluster rate limiter started successfully")
	log.Printf("Monitoring MySQL cluster nodes:")
	for _, node := range mysqlConfig.Cluster.Nodes {
		if node.Enabled {
			log.Printf("  - %s:%d (role: %s, max connections: %d, priority: %d)", 
				node.Host, node.Port, node.Role, node.MaxConnections, node.Priority)
		}
	}
	log.Printf("Metrics available at: %s", cfg.Server.ListenAddress+cfg.Server.MetricsPath)

	// Start demonstration of rate limiting
	go demonstrateRateLimiting(mysqlManager)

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
		log.Println("Rate limiter stopped successfully")
	}
}

// demonstrateRateLimiting shows how the MySQL rate limiting works
func demonstrateRateLimiting(mysqlManager *mysql.MySQLManager) {
	// Wait a bit for the system to start up
	time.Sleep(5 * time.Second)

	log.Println("=== Demonstrating MySQL Cluster Rate Limiting ===")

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

		// Test connection request with authentication
		authPacket := createMockMySQLAuthPacket("testuser", "testpass", "testdb")
		decision, err := mysqlManager.ProcessConnectionRequest(clientAddr, authPacket)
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
			}

			// Test various MySQL queries
			testQueries := []struct {
				name   string
				packet []byte
			}{
				{"SELECT * FROM users WHERE id = 123", createMockMySQLQuery("SELECT * FROM users WHERE id = 123")},
				{"INSERT INTO orders (user_id, amount) VALUES (123, 99.99)", createMockMySQLQuery("INSERT INTO orders (user_id, amount) VALUES (123, 99.99)")},
				{"UPDATE users SET last_login = NOW() WHERE id = 123", createMockMySQLQuery("UPDATE users SET last_login = NOW() WHERE id = 123")},
				{"DELETE FROM sessions WHERE expired < NOW()", createMockMySQLQuery("DELETE FROM sessions WHERE expired < NOW()")},
				{"SELECT COUNT(*) FROM products", createMockMySQLQuery("SELECT COUNT(*) FROM products")},
				{"CREATE TABLE temp_table (id INT)", createMockMySQLQuery("CREATE TABLE temp_table (id INT)")},
				{"SHOW TABLES", createMockMySQLQuery("SHOW TABLES")},
				{"USE production", createMockMySQLQuery("USE production")},
				{"BEGIN", createMockMySQLQuery("BEGIN")},
				{"COMMIT", createMockMySQLQuery("COMMIT")},
			}

			for _, testQuery := range testQueries {
				queryDecision, err := mysqlManager.ProcessQuery(clientAddr, testQuery.packet, decision.TargetNode)
				if err != nil {
					log.Printf("  Query %s ERROR: %v", testQuery.name, err)
				} else if queryDecision.Allowed {
					targetNode := queryDecision.TargetNode
					if targetNode == "" {
						targetNode = decision.TargetNode
					}
					
					log.Printf("  ✓ Query %s ALLOWED → %s", testQuery.name, targetNode)
					
					if queryDecision.Command != nil {
						log.Printf("    Query type: %s, Database: %s, Table: %s", 
							queryDecision.Command.QueryType.String(), 
							queryDecision.Command.Database, 
							queryDecision.Command.Table)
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
		status := mysqlManager.GetStatus()
		log.Printf("  Cluster status: %d/%d healthy nodes, %d total connections", 
			status.HealthyNodes, status.TotalNodes, status.TotalConnections)
		log.Printf("  Master/Slave nodes: %d/%d, Affinity entries: %d", 
			status.MasterNodes, status.SlaveNodes, status.AffinityEntries)

		time.Sleep(1 * time.Second)
	}

	// Test rate limiting with rapid queries
	log.Println("\n--- Testing Rate Limiting with Rapid Queries ---")
	rapidClient, _ := net.ResolveTCPAddr("tcp", "192.168.1.200:60000")
	
	// First establish connection
	authPacket := createMockMySQLAuthPacket("rapiduser", "rapidpass", "test")
	connDecision, _ := mysqlManager.ProcessConnectionRequest(rapidClient, authPacket)
	
	if connDecision.Allowed {
		allowedCount := 0
		deniedCount := 0
		
		for i := 0; i < 100; i++ {
			query := fmt.Sprintf("SELECT * FROM users WHERE id = %d", i)
			queryPacket := createMockMySQLQuery(query)
			queryDecision, _ := mysqlManager.ProcessQuery(rapidClient, queryPacket, connDecision.TargetNode)
			if queryDecision.Allowed {
				allowedCount++
			} else {
				deniedCount++
			}
			time.Sleep(10 * time.Millisecond)
		}
		
		log.Printf("Rapid queries result: %d allowed, %d denied", allowedCount, deniedCount)
	}

	// Test different query types and their routing
	log.Println("\n--- Testing Query Type Routing ---")
	testClient, _ := net.ResolveTCPAddr("tcp", "192.168.1.300:60001")
	
	queryTypes := []struct {
		query       string
		expectedNode string
	}{
		{"SELECT * FROM users", "should route to read replica"},
		{"INSERT INTO logs (message) VALUES ('test')", "should route to master"},
		{"UPDATE users SET email = 'new@email.com'", "should route to master"},
		{"DELETE FROM temp_data WHERE created < '2023-01-01'", "should route to master"},
		{"CREATE INDEX idx_user_email ON users(email)", "should route to master"},
		{"SHOW PROCESSLIST", "can route to any node"},
	}

	authPacket = createMockMySQLAuthPacket("testuser", "testpass", "test")
	connDecision, _ = mysqlManager.ProcessConnectionRequest(testClient, authPacket)
	
	if connDecision.Allowed {
		for _, test := range queryTypes {
			queryPacket := createMockMySQLQuery(test.query)
			queryDecision, _ := mysqlManager.ProcessQuery(testClient, queryPacket, "")
			
			if queryDecision.Allowed {
				log.Printf("Query: %s → %s (%s)", test.query, queryDecision.TargetNode, test.expectedNode)
			} else {
				log.Printf("Query: %s → DENIED: %s", test.query, queryDecision.Reason)
			}
		}
	}

	// Show final cluster status
	log.Println("\n--- Final Cluster Status ---")
	status := mysqlManager.GetStatus()
	log.Printf("Total nodes: %d", status.TotalNodes)
	log.Printf("Healthy nodes: %d", status.HealthyNodes)
	log.Printf("Master nodes: %d", status.MasterNodes)
	log.Printf("Slave nodes: %d", status.SlaveNodes)
	log.Printf("Total connections: %d", status.TotalConnections)
	log.Printf("Client affinity entries: %d", status.AffinityEntries)

	if status.ClusterStats != nil {
		for nodeID, stats := range status.ClusterStats.NodeStats {
			log.Printf("Node %s: %d/%d connections, healthy: %v, role: %s", 
				nodeID, stats.ActiveConnections, stats.MaxConnections, 
				stats.IsHealthy, stats.Role)
			if stats.ReplicationLag > 0 {
				log.Printf("  Replication lag: %v", stats.ReplicationLag)
			}
		}
	}
}

// createMockMySQLAuthPacket creates a mock MySQL authentication packet
func createMockMySQLAuthPacket(username, password, database string) []byte {
	// Simplified MySQL authentication packet
	// In a real implementation, this would be properly formatted
	payload := fmt.Sprintf("auth:%s:%s:%s", username, password, database)
	
	// MySQL packet header (4 bytes) + payload
	packet := make([]byte, 4+len(payload))
	
	// Packet length (3 bytes, little endian)
	length := len(payload)
	packet[0] = byte(length)
	packet[1] = byte(length >> 8)
	packet[2] = byte(length >> 16)
	
	// Sequence number
	packet[3] = 0x01
	
	// Payload (simplified authentication data)
	copy(packet[4:], payload)
	
	return packet
}

// createMockMySQLQuery creates a mock MySQL query packet
func createMockMySQLQuery(query string) []byte {
	// MySQL query packet: header + command type + query
	payload := append([]byte{0x03}, []byte(query)...) // 0x03 = COM_QUERY
	
	// MySQL packet header (4 bytes) + payload
	packet := make([]byte, 4+len(payload))
	
	// Packet length (3 bytes, little endian)
	length := len(payload)
	packet[0] = byte(length)
	packet[1] = byte(length >> 8)
	packet[2] = byte(length >> 16)
	
	// Sequence number
	packet[3] = 0x00
	
	// Payload
	copy(packet[4:], payload)
	
	return packet
}

// Helper function to demonstrate cost-based rate limiting
func demonstrateCostBasedLimiting() {
	log.Println("\n--- MySQL Query Cost Examples ---")
	
	queries := []string{
		"SELECT id FROM users WHERE id = 123",                    // Low cost
		"SELECT * FROM users",                                     // Medium cost
		"SELECT u.*, o.* FROM users u JOIN orders o ON u.id = o.user_id", // High cost
		"SELECT COUNT(*) FROM users GROUP BY country ORDER BY COUNT(*)", // Very high cost
		"CREATE INDEX idx_complex ON users(email, country, created_at)", // DDL high cost
	}
	
	for _, query := range queries {
		// In a real implementation, we would calculate actual costs
		log.Printf("Query: %s", query)
		log.Printf("  Estimated cost: [would be calculated based on complexity]")
	}
}