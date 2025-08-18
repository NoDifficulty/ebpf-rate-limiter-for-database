# Redis Cluster Rate Limiting Example

This example demonstrates how to use the eBPF rate limiter framework with Redis cluster mode support.

## Features Demonstrated

### 🏗️ **Redis Cluster Architecture**
- **Multi-Node Support**: Intelligent routing across Redis cluster nodes
- **Slot-Based Routing**: Automatic routing based on Redis cluster slots (16384 slots)
- **Master/Replica Configuration**: Support for both master and replica nodes
- **Health Monitoring**: Continuous health checks with automatic failover
- **Client Affinity**: Sticky connections for improved performance

### 🛡️ **Advanced Rate Limiting**
- **Multi-Level Limits**: Global, per-client, per-node, and per-command-type limits
- **Command-Type Limits**: Different limits for read, write, admin, cluster, and pub/sub commands
- **Key Pattern Limits**: Pattern-based rate limiting (e.g., `user:*`, `session:*`)
- **Slot-Based Limiting**: Prevent hotspots on specific hash slots
- **Token Bucket Algorithm**: Smooth rate limiting with burst capacity

### 📊 **Comprehensive Monitoring**
- **Real-time Metrics**: Connection counts, command rates, health status
- **Prometheus Integration**: Full metrics export for monitoring systems
- **Performance Tracking**: Response times, queue wait times, routing latency
- **Cluster Topology**: Node and slot distribution monitoring
- **Redirection Tracking**: MOVED/ASK redirection statistics

### 🎯 **Intelligent Routing**
- **Strategy-Based**: Multiple routing algorithms (slot-based, least connections, round-robin)
- **Slot-Aware**: Route commands based on Redis hash slots
- **Redirection Handling**: Automatic handling of MOVED/ASK responses
- **Load Balancing**: Distribute load across healthy nodes
- **Failover Support**: Automatic failover to healthy nodes

## Configuration

### Redis Cluster Nodes
```go
Nodes: []redis.NodeConfig{
    {
        Host:           "localhost",
        Port:           6379,
        MaxConnections: 1000,
        Role:           redis.NodeRoleMaster,
        Priority:       1,
        Enabled:        true,
        Weight:         1.0,
        Tags:           map[string]string{"datacenter": "dc1"},
    },
    // Additional nodes...
}
```

### Rate Limiting Policies
```go
RateLimit: &redis.RateLimitConfig{
    GlobalConnectionLimit:    10000,
    PerClientConnectionLimit: 100,
    PerNodeConnectionLimit:   5000,
    ReadCommandLimit:         50000,
    WriteCommandLimit:        20000,
    AdminCommandLimit:        1000,
    KeyPatternLimits: map[string]int{
        "user:*":     1000,
        "session:*":  5000,
        "cache:*":    10000,
    },
}
```

### Routing Configuration
```go
Routing: &redis.RoutingPolicy{
    Strategy:           redis.RoutingStrategySlotBased,
    EnableAffinity:     true,
    AffinityTimeout:    30 * time.Minute,
    LoadBalancing:      redis.LoadBalancingModeAdaptive,
    FailoverEnabled:    true,
    SlotAware:          true,
    ReadPreference:     redis.ReadPreferenceMasterPreferred,
}
```

## Running the Example

```bash
# Navigate to the example directory
cd examples/redis

# Build and run
go build -o redis-example .
./redis-example
```

## Expected Output

The example will demonstrate:

1. **Startup**: Initialization of Redis cluster nodes and health checks
2. **Connection Routing**: How clients are routed to different nodes
3. **Slot-Based Routing**: Commands routed based on key hash slots
4. **Rate Limiting**: Enforcement of various rate limiting policies
5. **Load Testing**: Rapid command execution to trigger rate limits
6. **Slot Distribution**: How keys map to different slots and nodes

```
=== Redis Cluster Rate Limiter Started ===
Monitoring Redis cluster nodes:
  - localhost:6379 (role: master, max connections: 1000, priority: 1)
  - localhost:6380 (role: master, max connections: 1000, priority: 1)
  - localhost:6381 (role: master, max connections: 1000, priority: 1)
  - localhost:6382 (role: replica, max connections: 800, priority: 2)
  - localhost:6383 (role: replica, max connections: 800, priority: 2)

--- Testing client 1: 192.168.1.100:12345 ---
✓ Connection ALLOWED to node: localhost:6379
  Routing strategy: slot-based routing (confidence: 0.95)
  ✓ Command GET user:123 ALLOWED → localhost:6380 (slot: 5474)
  ✓ Command SET user:123 value ALLOWED → localhost:6380 (slot: 5474)
  ✓ Command HGET session:abc field ALLOWED → localhost:6381 (slot: 8388)

--- Testing Rate Limiting with Rapid Commands ---
Rapid commands result: 45 allowed, 5 denied

--- Testing Slot Distribution ---
Key 'test_key_0' → slot 7186 → node localhost:6380
Key 'test_key_1' → slot 9842 → node localhost:6381
Key 'test_key_2' → slot 1234 → node localhost:6379

--- Final Cluster Status ---
Total nodes: 5
Healthy nodes: 5
Master nodes: 3
Replica nodes: 2
Total connections: 1247
Slots assigned: 16384
```

## Redis Protocol Support

The implementation includes:

- **RESP Protocol**: Full support for Redis Serialization Protocol (RESP2/RESP3)
- **Command Parsing**: Detection and parsing of Redis commands
- **Cluster Commands**: Support for CLUSTER, ASKING, READONLY commands
- **Authentication**: AUTH and HELLO command support
- **Error Responses**: RESP-compliant error messages

## Hash Slot Distribution

Redis cluster uses 16384 hash slots distributed across master nodes:

```go
// Calculate slot for a key
slot := redis.CalculateSlot("user:123") // Returns slot number 0-16383

// Hash tags for related keys
slot1 := redis.CalculateSlot("{user:123}:profile")  // Same slot
slot2 := redis.CalculateSlot("{user:123}:settings") // Same slot as profile
```

## Metrics Available

### Connection Metrics
- `redis_limiter_node_connections` - Connections per node
- `redis_limiter_cluster_connections` - Total cluster connections
- `redis_limiter_connections_by_database` - Per-database connections

### Command Metrics  
- `redis_limiter_commands_total` - Total commands by type
- `redis_limiter_command_duration_seconds` - Command latency
- `redis_limiter_command_errors_total` - Command errors

### Rate Limiting Metrics
- `redis_limiter_rate_limit_hits_total` - Rate limit violations
- `redis_limiter_token_bucket_tokens` - Available tokens

### Cluster Metrics
- `redis_limiter_node_health` - Node health status
- `redis_limiter_cluster_topology_info` - Cluster topology
- `redis_limiter_slot_distribution` - Slot distribution across nodes
- `redis_limiter_redirections_total` - MOVED/ASK redirections

### Performance Metrics
- `redis_limiter_routing_latency_seconds` - Routing decision latency
- `redis_limiter_command_response_time_seconds` - Command response times
- `redis_limiter_keyspace_hits_total` - Successful key lookups
- `redis_limiter_keyspace_misses_total` - Failed key lookups

## Integration with Main Framework

This Redis implementation seamlessly integrates with the main eBPF rate limiting framework:

1. **Protocol Registration**: Redis protocol handler registers with the main limiter
2. **Metrics Integration**: Redis metrics are exported alongside system metrics  
3. **Configuration**: Redis settings are part of the unified configuration
4. **Resource Monitoring**: Inherits system resource awareness from the framework

## Production Considerations

### Security
- **Input Validation**: All Redis packets are validated before processing
- **Command Filtering**: Support for command blacklisting/whitelisting
- **Resource Limits**: Strict bounds on memory and CPU usage
- **Error Handling**: Graceful degradation under attack conditions

### Performance
- **Zero-Copy Parsing**: Efficient RESP parsing without unnecessary allocations
- **Slot Caching**: Cached slot-to-node mappings for faster routing
- **Connection Pooling**: Reuse of connections to reduce overhead
- **Lock-Free Paths**: Optimized data structures for high concurrency

### Monitoring
- **Health Checks**: Continuous monitoring of node availability
- **Performance Metrics**: Detailed latency and throughput measurements
- **Alerting**: Integration with monitoring systems for automated alerts
- **Topology Tracking**: Real-time cluster topology updates

## Redis Cluster Commands

The implementation supports key Redis cluster operations:

### Connection Commands
- `AUTH <password>` - Authenticate client
- `HELLO [protocol-version]` - RESP3 handshake
- `PING` - Test connectivity
- `QUIT` - Close connection

### Cluster Commands
- `CLUSTER NODES` - Get cluster topology
- `CLUSTER SLOTS` - Get slot assignments
- `CLUSTER INFO` - Get cluster state
- `ASKING` - Allow query in importing slot
- `READONLY` - Enable read from replica
- `READWRITE` - Disable read from replica

### Data Commands
All standard Redis commands are supported with automatic slot-based routing:
- String commands: `GET`, `SET`, `MGET`, `MSET`
- Hash commands: `HGET`, `HSET`, `HMGET`, `HMSET`
- List commands: `LPUSH`, `RPUSH`, `LPOP`, `RPOP`
- Set commands: `SADD`, `SREM`, `SISMEMBER`
- Sorted Set commands: `ZADD`, `ZREM`, `ZSCORE`

## Cluster Redirections

The system automatically handles Redis cluster redirections:

- **MOVED**: Permanent slot migration, updates routing tables
- **ASK**: Temporary redirection, doesn't update permanent mappings
- **TRYAGAIN**: Temporary failure, implements retry logic

This example provides a complete foundation for deploying Redis cluster rate limiting in production environments.