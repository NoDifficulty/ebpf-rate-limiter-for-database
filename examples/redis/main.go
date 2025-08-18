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
	"github.com/ebpf-ratelimit/db-limiter/pkg/protocols/redis"
)

func main() {
	// Load main framework configuration
	cfg := config.DefaultConfig()
	
	// Enable Redis in the configuration
	cfg.Databases.Redis.Enabled = true
	cfg.Databases.Redis.Ports = []int{6379, 6380, 6381}
	cfg.Databases.Redis.MaxConnections = 10000

	// Create the main rate limiter
	factory := core.NewFactory(cfg)
	rateLimiter, err := factory.CreateDatabaseRateLimiter()
	if err != nil {
		log.Fatalf("Failed to create rate limiter: %v", err)
	}

	// Create Redis-specific configuration
	redisConfig := &redis.RedisConfig{
		Protocol: &redis.Config{
			DefaultPort:       6379,
			MaxCommandLength:  512000000,
			PingInterval:      30 * time.Second,
			ClusterMode:       true,
			ClusterEnabled:    true,
			MaxKeyLength:      512000000,
			MaxValueLength:    512000000,
			SupportedVersions: []string{"6.0", "6.2", "7.0", "7.2"},
		},
		Cluster: &redis.ClusterConfig{
			Nodes: []redis.NodeConfig{
				{
					Host:           "localhost",
					Port:           6379,
					MaxConnections: 1000,
					Role:           redis.NodeRoleMaster,
					Priority:       1,
					Enabled:        true,
					Weight:         1.0,
					Tags:           map[string]string{"datacenter": "dc1", "rack": "r1"},
				},
				{
					Host:           "localhost",
					Port:           6380,
					MaxConnections: 1000,
					Role:           redis.NodeRoleMaster,
					Priority:       1,
					Enabled:        true,
					Weight:         1.0,
					Tags:           map[string]string{"datacenter": "dc1", "rack": "r2"},
				},
				{
					Host:           "localhost",
					Port:           6381,
					MaxConnections: 1000,
					Role:           redis.NodeRoleMaster,
					Priority:       1,
					Enabled:        true,
					Weight:         1.0,
					Tags:           map[string]string{"datacenter": "dc2", "rack": "r1"},
				},
				{
					Host:           "localhost",
					Port:           6382,
					MaxConnections: 800,
					Role:           redis.NodeRoleReplica,
					Priority:       2,
					Enabled:        true,
					Weight:         0.8,
					Tags:           map[string]string{"datacenter": "dc1", "rack": "r1", "replica_of": "localhost:6379"},
				},
				{
					Host:           "localhost",
					Port:           6383,
					MaxConnections: 800,
					Role:           redis.NodeRoleReplica,
					Priority:       2,
					Enabled:        true,
					Weight:         0.8,
					Tags:           map[string]string{"datacenter": "dc1", "rack": "r2", "replica_of": "localhost:6380"},
				},
			},
			MaxTotalConnections: 10000,
			MaxConnPerNode:      1000,
			EnableClusterMode:   true,
			SlotRefreshInterval: 30 * time.Second,
			MaxRedirections:     5,
			ConnectionPooling:   true,
			PoolSize:            100,
			IdleTimeout:         5 * time.Minute,
			ConnectTimeout:      5 * time.Second,
			HealthCheckInterval: 30 * time.Second,
			HealthCheckTimeout:  5 * time.Second,
			MaxFailures:         3,
			RateLimitingEnabled: true,
			DefaultRateLimit:    1000,
			BurstLimit:          2000,
			ReadFromReplicas:    true,
			ReplicaReadOnly:     true,
		},
		Routing: &redis.RoutingPolicy{
			Strategy:           redis.RoutingStrategySlotBased,
			EnableAffinity:     true,
			AffinityTimeout:    30 * time.Minute,
			LoadBalancing:      redis.LoadBalancingModeAdaptive,
			FailoverEnabled:    true,
			FailoverTimeout:    5 * time.Second,
			SlotAware:          true,
			ReadPreference:     redis.ReadPreferenceMasterPreferred,
			MaxRedirections:    5,
			RedirectionTimeout: 1 * time.Second,
		},
		RateLimit: &redis.RateLimitConfig{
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
			KeyPatternLimits: map[string]int{
				"user:*":     1000,
				"session:*":  5000,
				"cache:*":    10000,
				"temp:*":     2000,
			},
			SlotBasedLimiting: true,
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

	log.Printf("Redis cluster rate limiter started successfully")
	log.Printf("Monitoring Redis cluster nodes:")
	for _, node := range redisConfig.Cluster.Nodes {
		if node.Enabled {
			log.Printf("  - %s:%d (role: %s, max connections: %d, priority: %d)", 
				node.Host, node.Port, node.Role, node.MaxConnections, node.Priority)
		}
	}
	log.Printf("Metrics available at: %s", cfg.Server.ListenAddress+cfg.Server.MetricsPath)

	// Start demonstration of rate limiting
	go demonstrateRateLimiting(redisManager)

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
		log.Println("Rate limiter stopped successfully")
	}
}

// demonstrateRateLimiting shows how the Redis rate limiting works
func demonstrateRateLimiting(redisManager *redis.RedisManager) {
	// Wait a bit for the system to start up
	time.Sleep(5 * time.Second)

	log.Println("=== Demonstrating Redis Cluster Rate Limiting ===")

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

		// Test connection request with AUTH command
		authPacket := createMockRedisAuthPacket("mypassword")
		decision, err := redisManager.ProcessConnectionRequest(clientAddr, authPacket)
		if err != nil {
			log.Printf("Error processing connection: %v", err)
			continue
		}

		if decision.Allowed {
			log.Printf("✓ Connection ALLOWED to node: %s", decision.TargetNode)
			log.Printf("  Reason: %s", decision.Reason)
			
			if decision.RoutingInfo != nil {
				log.Printf("  Routing strategy: %s (confidence: %.2f)", 
					decision.RoutingInfo.Reason, decision.RoutingInfo.Confidence)
			}

			// Test various Redis commands
			testCommands := []struct {
				name   string
				packet []byte
			}{
				{"GET user:123", createMockRedisCommand("GET", "user:123")},
				{"SET user:123 value", createMockRedisCommand("SET", "user:123", "value")},
				{"HGET session:abc field", createMockRedisCommand("HGET", "session:abc", "field")},
				{"LPUSH cache:list item", createMockRedisCommand("LPUSH", "cache:list", "item")},
				{"ZADD temp:sorted 1 member", createMockRedisCommand("ZADD", "temp:sorted", "1", "member")},
				{"CLUSTER NODES", createMockRedisCommand("CLUSTER", "NODES")},
			}

			for _, testCmd := range testCommands {
				cmdDecision, err := redisManager.ProcessCommand(clientAddr, testCmd.packet, decision.TargetNode)
				if err != nil {
					log.Printf("  Command %s ERROR: %v", testCmd.name, err)
				} else if cmdDecision.Allowed {
					targetNode := cmdDecision.TargetNode
					if targetNode == "" {
						targetNode = decision.TargetNode
					}
					
					// Check for slot-based routing
					slotInfo := ""
					if cmdDecision.Command != nil && len(cmdDecision.Command.Args) > 1 {
						key := string(cmdDecision.Command.Args[1])
						slot := redis.CalculateSlot(key)
						slotInfo = fmt.Sprintf(" (slot: %d)", slot)
					}
					
					log.Printf("  ✓ Command %s ALLOWED → %s%s", testCmd.name, targetNode, slotInfo)
					
					if cmdDecision.Redirection != nil {
						log.Printf("    → Redirection: %s slot %d to %s:%d", 
							cmdDecision.Redirection.Type, cmdDecision.Redirection.Slot, 
							cmdDecision.Redirection.Host, cmdDecision.Redirection.Port)
					}
				} else {
					log.Printf("  ✗ Command %s DENIED: %s", testCmd.name, cmdDecision.Reason)
					if cmdDecision.RetryAfter > 0 {
						log.Printf("    Retry after: %v", cmdDecision.RetryAfter)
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
		status := redisManager.GetStatus()
		log.Printf("  Cluster status: %d/%d healthy nodes, %d total connections", 
			status.HealthyNodes, status.TotalNodes, status.TotalConnections)
		log.Printf("  Slots assigned: %d, Master/Replica nodes: %d/%d", 
			status.SlotsAssigned, status.MasterNodes, status.ReplicaNodes)

		time.Sleep(1 * time.Second)
	}

	// Test rate limiting with rapid commands
	log.Println("\n--- Testing Rate Limiting with Rapid Commands ---")
	rapidClient, _ := net.ResolveTCPAddr("tcp", "192.168.1.200:60000")
	
	// First establish connection
	authPacket := createMockRedisAuthPacket("mypassword")
	connDecision, _ := redisManager.ProcessConnectionRequest(rapidClient, authPacket)
	
	if connDecision.Allowed {
		allowedCount := 0
		deniedCount := 0
		
		for i := 0; i < 50; i++ {
			key := fmt.Sprintf("rapid_key_%d", i)
			cmdPacket := createMockRedisCommand("GET", key)
			cmdDecision, _ := redisManager.ProcessCommand(rapidClient, cmdPacket, connDecision.TargetNode)
			if cmdDecision.Allowed {
				allowedCount++
			} else {
				deniedCount++
			}
			time.Sleep(50 * time.Millisecond)
		}
		
		log.Printf("Rapid commands result: %d allowed, %d denied", allowedCount, deniedCount)
	}

	// Test slot distribution
	log.Println("\n--- Testing Slot Distribution ---")
	slotDistribution := make(map[string]int)
	
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("test_key_%d", i)
		slot := redis.CalculateSlot(key)
		cmdPacket := createMockRedisCommand("GET", key)
		
		cmdDecision, _ := redisManager.ProcessCommand(rapidClient, cmdPacket, "")
		if cmdDecision.Allowed && cmdDecision.TargetNode != "" {
			slotDistribution[cmdDecision.TargetNode]++
			log.Printf("Key '%s' → slot %d → node %s", key, slot, cmdDecision.TargetNode)
		}
	}
	
	log.Println("Slot distribution across nodes:")
	for node, count := range slotDistribution {
		log.Printf("  %s: %d commands", node, count)
	}

	// Show final cluster status
	log.Println("\n--- Final Cluster Status ---")
	status := redisManager.GetStatus()
	log.Printf("Total nodes: %d", status.TotalNodes)
	log.Printf("Healthy nodes: %d", status.HealthyNodes)
	log.Printf("Master nodes: %d", status.MasterNodes)
	log.Printf("Replica nodes: %d", status.ReplicaNodes)
	log.Printf("Total connections: %d", status.TotalConnections)
	log.Printf("Slots assigned: %d", status.SlotsAssigned)
	log.Printf("Client affinity entries: %d", status.AffinityEntries)

	if status.ClusterStats != nil {
		for nodeID, stats := range status.ClusterStats.NodeStats {
			log.Printf("Node %s: %d/%d connections, healthy: %v, role: %s", 
				nodeID, stats.ActiveConnections, stats.MaxConnections, 
				stats.IsHealthy, stats.Role)
		}
	}
}

// createMockRedisAuthPacket creates a mock Redis AUTH command packet
func createMockRedisAuthPacket(password string) []byte {
	// AUTH command in RESP format: *2\r\n$4\r\nAUTH\r\n$<len>\r\n<password>\r\n
	return []byte(fmt.Sprintf("*2\r\n$4\r\nAUTH\r\n$%d\r\n%s\r\n", len(password), password))
}

// createMockRedisCommand creates a mock Redis command packet
func createMockRedisCommand(args ...string) []byte {
	// Build RESP array command
	result := fmt.Sprintf("*%d\r\n", len(args))
	
	for _, arg := range args {
		result += fmt.Sprintf("$%d\r\n%s\r\n", len(arg), arg)
	}
	
	return []byte(result)
}

// Helper function to demonstrate slot calculation
func demonstrateSlotCalculation() {
	log.Println("\n--- Redis Slot Calculation Examples ---")
	
	testKeys := []string{
		"user:123",
		"session:abc",
		"cache:data",
		"{user:123}:profile",  // Hash tag example
		"{user:123}:settings", // Same hash tag, same slot
		"temp:item",
		"counter",
	}
	
	for _, key := range testKeys {
		slot := redis.CalculateSlot(key)
		log.Printf("Key '%s' → Slot %d", key, slot)
	}
}