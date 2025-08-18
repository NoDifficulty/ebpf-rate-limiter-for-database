# MongoDB Cluster Rate Limiting Example

This example demonstrates how to use the eBPF rate limiter framework with MongoDB cluster mode (mongos) support.

## Features Demonstrated

### 🏗️ **MongoDB Cluster Architecture**
- **Mongos Router Support**: Intelligent routing to multiple mongos instances
- **Health Monitoring**: Continuous health checks for mongos instances  
- **Load Balancing**: Multiple routing strategies (round-robin, least connections, weighted)
- **Client Affinity**: Sticky connections for improved performance

### 🛡️ **Advanced Rate Limiting**
- **Multi-Level Limits**: Global, per-client, per-database, and per-mongos limits
- **Operation-Type Limits**: Different limits for read, write, and admin operations
- **Token Bucket Algorithm**: Smooth rate limiting with burst capacity
- **Adaptive Policies**: Dynamic adjustment based on system load

### 📊 **Comprehensive Monitoring**
- **Real-time Metrics**: Connection counts, operation rates, health status
- **Prometheus Integration**: Full metrics export for monitoring systems
- **Performance Tracking**: Response times, queue wait times, routing latency
- **Cluster Topology**: Shard and mongos instance monitoring

### 🎯 **Intelligent Routing**
- **Strategy-Based**: Multiple routing algorithms available
- **Shard-Aware**: Route based on shard keys (when available)
- **Geographic**: Location-based routing support
- **Failover**: Automatic failover to healthy instances

## Configuration

### Mongos Instances
```go
MongosInstances: []mongodb.MongosConfig{
    {
        Host:           "localhost",
        Port:           27017,
        MaxConnections: 1000,
        Priority:       1,
        Enabled:        true,
        Tags:           map[string]string{"datacenter": "dc1"},
    },
    // Additional mongos instances...
}
```

### Rate Limiting Policies
```go
RateLimit: &mongodb.RateLimitConfig{
    GlobalConnectionLimit:      10000,
    PerClientConnectionLimit:   100,
    PerDatabaseConnectionLimit: 1000,
    ReadOperationLimit:         5000,
    WriteOperationLimit:        2000,
    AdminOperationLimit:        100,
}
```

### Routing Configuration
```go
Routing: &mongodb.RoutingPolicy{
    Strategy:           mongodb.RoutingStrategyLeastConnections,
    EnableAffinity:     true,
    AffinityTimeout:    30 * time.Minute,
    LoadBalancing:      mongodb.LoadBalancingModeAdaptive,
    FailoverEnabled:    true,
}
```

## Running the Example

```bash
# Navigate to the example directory
cd examples/mongodb

# Build and run
go build -o mongodb-example .
./mongodb-example
```

## Expected Output

The example will demonstrate:

1. **Startup**: Initialization of mongos instances and health checks
2. **Connection Routing**: How clients are routed to different mongos instances
3. **Rate Limiting**: Enforcement of various rate limiting policies
4. **Load Testing**: Rapid connection attempts to trigger rate limits
5. **Metrics**: Real-time cluster statistics and performance data

```
=== MongoDB Cluster Rate Limiter Started ===
Monitoring mongos instances:
  - localhost:27017 (max connections: 1000, priority: 1)
  - localhost:27018 (max connections: 1000, priority: 1)  
  - localhost:27019 (max connections: 800, priority: 2)

--- Testing client 1: 192.168.1.100:12345 ---
✓ Connection ALLOWED to mongos: localhost:27017
  Reason: least connections (245)
  Routing strategy: least connections (confidence: 0.85)
  ✓ Operation query ALLOWED
  ✓ Operation insert ALLOWED
  ✓ Operation update ALLOWED

--- Testing Rate Limiting with Rapid Requests ---
Rapid requests result: 15 allowed, 5 denied

--- Final Cluster Status ---
Total mongos instances: 3
Healthy mongos instances: 3
Total connections: 1247
Client affinity entries: 12
```

## MongoDB Wire Protocol Support

The implementation includes:

- **Protocol Detection**: Automatic identification of MongoDB packets
- **Command Parsing**: Detection of isMaster/hello handshake commands
- **Operation Classification**: Categorization of different operation types
- **Error Responses**: Protocol-compliant error messages

## Metrics Available

### Connection Metrics
- `mongodb_limiter_mongos_connections` - Connections per mongos
- `mongodb_limiter_cluster_connections` - Total cluster connections
- `mongodb_limiter_connections_by_database` - Per-database connections

### Operation Metrics  
- `mongodb_limiter_operations_total` - Total operations by type
- `mongodb_limiter_operation_duration_seconds` - Operation latency
- `mongodb_limiter_operation_errors_total` - Operation errors

### Rate Limiting Metrics
- `mongodb_limiter_rate_limit_hits_total` - Rate limit violations
- `mongodb_limiter_token_bucket_tokens` - Available tokens

### Health & Routing Metrics
- `mongodb_limiter_mongos_health` - Mongos health status
- `mongodb_limiter_routing_decisions_total` - Routing decisions
- `mongodb_limiter_affinity_hits_total` - Client affinity usage

## Integration with Main Framework

This MongoDB implementation seamlessly integrates with the main eBPF rate limiting framework:

1. **Protocol Registration**: MongoDB protocol handler registers with the main limiter
2. **Metrics Integration**: MongoDB metrics are exported alongside system metrics  
3. **Configuration**: MongoDB settings are part of the unified configuration
4. **Resource Monitoring**: Inherits system resource awareness from the framework

## Production Considerations

### Security
- **Input Validation**: All MongoDB packets are validated before processing
- **Resource Limits**: Strict bounds on memory and CPU usage
- **Error Handling**: Graceful degradation under attack conditions

### Performance
- **Zero-Copy Parsing**: Efficient packet processing without unnecessary allocations
- **Lock-Free Paths**: Optimized data structures for high concurrency
- **Connection Pooling**: Reuse of connections to reduce overhead

### Monitoring
- **Health Checks**: Continuous monitoring of mongos availability
- **Performance Metrics**: Detailed latency and throughput measurements
- **Alerting**: Integration with monitoring systems for automated alerts

This example provides a complete foundation for deploying MongoDB cluster rate limiting in production environments.