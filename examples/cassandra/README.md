# Cassandra Cluster Rate Limiting Example

This example demonstrates how to use the eBPF rate limiter framework with Cassandra cluster support including token-aware routing, datacenter awareness, consistency-level routing, and advanced rate limiting policies.

## Features Demonstrated

### 🏗️ **Cassandra Cluster Architecture**
- **Token-Aware Routing**: Intelligent routing based on Cassandra's token ring for optimal data locality
- **Datacenter Awareness**: Route queries to local datacenters for reduced latency
- **Rack Awareness**: Optional rack-aware routing for improved fault tolerance
- **Coordinator Selection**: Smart selection of coordinator nodes for write operations
- **Health Monitoring**: Continuous health checks with automatic failover
- **Load Balancing**: Multiple strategies including token-aware, least connections, and adaptive

### 🛡️ **Advanced Rate Limiting**
- **Multi-Level Limits**: Global, per-client, per-node, per-keyspace, and per-table limits
- **Query-Type Limits**: Different limits for SELECT, INSERT, UPDATE, DELETE, DDL, and batch queries
- **Consistency Level Limits**: Rate limiting based on Cassandra consistency levels (ONE, QUORUM, ALL, etc.)
- **Keyspace Pattern Limits**: Pattern-based rate limiting (e.g., `production.*`, `test_*`)
- **Query Pattern Limits**: Regex-based query pattern matching and limiting
- **Cost-Based Limiting**: Query complexity analysis with cost-based rate limiting for expensive operations
- **Token-Based Limiting**: Rate limiting based on token ranges and data distribution

### 📊 **Comprehensive Monitoring**
- **Real-time Metrics**: Connection counts, query rates, health status, token distribution
- **Prometheus Integration**: Full metrics export for monitoring systems
- **Performance Tracking**: Response times, routing latency, query costs
- **Query Analytics**: Query type distribution, slow query tracking, complexity analysis
- **Cluster Topology**: Node roles, datacenter distribution, token ring health
- **Token Ring Metrics**: Token distribution, replica health, consistency level usage

### 🎯 **Intelligent Routing**
- **Token-Aware**: Route queries to nodes owning the data tokens for optimal performance
- **Consistency-Based**: Route based on consistency level requirements and replica availability
- **Query-Type Based**: Different routing for reads vs writes vs DDL operations
- **Datacenter-Aware**: Prefer local datacenter replicas for reduced latency
- **Load-Balanced**: Distribute load across healthy nodes using various algorithms
- **Circuit Breaker**: Automatic failover when nodes become unavailable

## Configuration

### Cassandra Cluster Nodes
```go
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
        Datacenter:         "datacenter1",
        Rack:               "rack1",
        Token:              1000,
        TokenRanges:        []cassandra.TokenRange{{Start: 0, End: 1000}},
        IsCoordinator:      true,
        IsSeed:             true,
    },
    // Additional nodes...
}
```

### Rate Limiting Policies
```go
RateLimit: &cassandra.RateLimitConfig{
    GlobalConnectionLimit:    10000,
    GlobalQueryLimit:         1000000,
    PerClientConnectionLimit: 100,
    PerClientQueryLimit:      10000,
    SelectQueryLimit:         50000,
    InsertQueryLimit:         20000,
    UpdateQueryLimit:         15000,
    DeleteQueryLimit:         10000,
    DDLQueryLimit:            1000,
    BatchQueryLimit:          5000,
    KeyspaceLimits: map[string]int{
        "production":  5000,
        "staging":     2000,
        "development": 1000,
    },
    TableLimits: map[string]int{
        "users":    5000,
        "orders":   3000,
        "logs":     1000,
    },
    QueryPatternLimits: map[string]int{
        "SELECT * FROM users WHERE id = ?": 1000,
        "REGEX:SELECT .* ALLOW FILTERING":  100,
    },
    ConsistencyLevelLimits: map[cassandra.ConsistencyLevel]int{
        cassandra.ConsistencyAll:    100,
        cassandra.ConsistencyQuorum: 1000,
        cassandra.ConsistencyOne:    10000,
    },
    CostBasedLimiting:  true,
    MaxQueryCost:       1000,
    TokenBasedLimiting: true,
}
```

### Routing Configuration
```go
Routing: &cassandra.RoutingPolicy{
    Strategy:            cassandra.RoutingStrategyTokenAware,
    LoadBalancing:       cassandra.LoadBalancingModeAdaptive,
    TokenAware:          true,
    DatacenterAware:     true,
    LocalDatacenter:     "datacenter1",
    MaxRetries:          3,
    HealthCheckEnabled:  true,
    CircuitBreaker:      true,
    FailoverEnabled:     true,
    PreferLocalReplicas: true,
    CircuitBreakerConfig: &cassandra.CircuitBreakerConfig{
        FailureThreshold: 5,
        RecoveryTimeout:  30 * time.Second,
    },
}
```

## Running the Example

```bash
# Navigate to the example directory
cd examples/cassandra

# Build and run
go build -o cassandra-example .
./cassandra-example
```

## Expected Output

The example will demonstrate:

1. **Startup**: Initialization of Cassandra cluster nodes and token ring
2. **Token-Aware Routing**: How queries are routed based on token ownership
3. **Connection Routing**: How clients are routed to appropriate coordinator nodes
4. **Rate Limiting**: Enforcement of various rate limiting policies
5. **Load Testing**: Rapid query execution to trigger rate limits
6. **Query Type Analysis**: Different routing for different CQL operations

```
=== Cassandra Cluster Rate Limiter Started ===
Monitoring Cassandra cluster nodes:
  - localhost:9042 (role: coordinator, datacenter: datacenter1, rack: rack1, max connections: 1000)
  - localhost:9043 (role: coordinator, datacenter: datacenter1, rack: rack2, max connections: 1000)
  - localhost:9044 (role: normal, datacenter: datacenter2, rack: rack1, max connections: 800)

--- Testing client 1: 192.168.1.100:12345 ---
✓ Connection ALLOWED to node: localhost:9042
  Routing strategy: token_aware (confidence: 0.95)
  Token: 1234567890, Token-aware: true
  ✓ Query SELECT * FROM users WHERE id = ? ALLOWED → localhost:9042
    Query type: SELECT, Keyspace: users, Table: users
  ✓ Query INSERT INTO orders (id, user_id, total) VALUES (?, ?, ?) ALLOWED → localhost:9042
    Query type: INSERT, Keyspace: orders, Table: orders
  ✓ Query UPDATE users SET last_login = ? WHERE id = ? ALLOWED → localhost:9042
    Query type: UPDATE, Keyspace: users, Table: users

--- Testing Rate Limiting with Rapid Queries ---
Rapid queries result: 85 allowed, 15 denied

--- Testing Token-Aware Routing ---
Query: SELECT * FROM users WHERE id = 123 → localhost:9042 (should route to token-appropriate node)
Query: INSERT INTO orders (id, user_id) VALUES (456, 123) → localhost:9042 (should route to token-appropriate node)
Query: SELECT * FROM system.local → localhost:9043 (should route to any coordinator)
Query: CREATE KEYSPACE test_ks → localhost:9042 (should route to coordinator)

--- Final Cluster Status ---
Total nodes: 3
Healthy nodes: 3
Coordinators: 2
Seeds: 1
Total connections: 1247
Client affinity entries: 5
Datacenters: 2
Token ranges: 3
Node localhost:9042: 456/1000 connections, healthy: true, role: coordinator, datacenter: datacenter1
Node localhost:9043: 234/1000 connections, healthy: true, role: coordinator, datacenter: datacenter1
Node localhost:9044: 557/800 connections, healthy: true, role: normal, datacenter: datacenter2
```

## Cassandra Protocol Support

The implementation includes:

- **Cassandra Native Protocol**: Full support for Cassandra binary protocol versions 3-5
- **CQL Parsing**: Detection and parsing of CQL statements with query type classification
- **Frame Processing**: Complete frame validation, parsing, and error response generation
- **Consistency Levels**: Support for all Cassandra consistency levels
- **Token Ring**: Token-aware routing using Cassandra's consistent hashing
- **Batch Operations**: Support for logged and unlogged batch statements

## Query Type Classification

Cassandra queries are classified into categories for routing and rate limiting:

```go
// Read queries (can route to any replica)
QueryTypeSelect, QueryTypeDescribe, QueryTypeExplain, QueryTypeList

// Write queries (route to coordinators)
QueryTypeInsert, QueryTypeUpdate, QueryTypeDelete

// DDL queries (route to coordinators)
QueryTypeCreateKeyspace, QueryTypeCreateTable, QueryTypeCreateIndex,
QueryTypeCreateMaterializedView, QueryTypeDropKeyspace, QueryTypeDropTable

// Batch queries (route to coordinators)
QueryTypeBatch

// Admin queries (route to coordinators)
QueryTypeUse, QueryTypeGrant, QueryTypeRevoke, QueryTypeCreateRole
```

## Token Ring and Data Distribution

The system implements Cassandra's token ring for data-aware routing:

- **Token Calculation**: Consistent hashing of keyspace.table combinations
- **Token Ranges**: Each node owns specific token ranges
- **Replica Selection**: RF-aware replica selection for consistency levels
- **Load Distribution**: Token-based load balancing across the cluster
- **Datacenter Awareness**: Cross-datacenter replication and routing

## Cost-Based Rate Limiting

Queries are assigned costs based on complexity:

```go
// Base costs by query type
SELECT: 1, INSERT: 2, UPDATE: 3, DELETE: 3, DDL: 5-20

// Complexity multipliers
ALLOW FILTERING: 5x, COUNT(*): 2x, Materialized Views: 3x
Cross-table queries: 3x, Secondary indexes: 2x

// Example costs:
"SELECT id FROM users WHERE id = ?"                     → Cost: 1
"SELECT * FROM users WHERE email = ? ALLOW FILTERING"   → Cost: 10
"CREATE MATERIALIZED VIEW user_by_email AS ..."         → Cost: 60
"SELECT COUNT(*) FROM large_table"                      → Cost: 4
```

## Metrics Available

### Connection Metrics
- `cassandra_limiter_node_connections` - Connections per node
- `cassandra_limiter_cluster_connections` - Total cluster connections
- `cassandra_limiter_connections_by_keyspace` - Per-keyspace connections

### Query Metrics  
- `cassandra_limiter_queries_total` - Total queries by type
- `cassandra_limiter_query_duration_seconds` - Query latency
- `cassandra_limiter_query_errors_total` - Query errors
- `cassandra_limiter_consistency_level_queries_total` - Queries by consistency level

### Rate Limiting Metrics
- `cassandra_limiter_rate_limit_hits_total` - Rate limit violations
- `cassandra_limiter_token_bucket_tokens` - Available tokens

### Cluster Metrics
- `cassandra_limiter_node_health` - Node health status
- `cassandra_limiter_cluster_topology_info` - Cluster topology
- `cassandra_limiter_token_distribution` - Token distribution across nodes

### Routing Metrics
- `cassandra_limiter_routing_decisions_total` - Routing decisions
- `cassandra_limiter_token_aware_routes_total` - Token-aware routing decisions
- `cassandra_limiter_routing_latency_seconds` - Routing decision latency

### Performance Metrics
- `cassandra_limiter_query_response_time_seconds` - Query response times
- `cassandra_limiter_slow_queries_total` - Slow query count
- `cassandra_limiter_query_cost_distribution` - Query cost distribution

## Advanced Features

### Consistency Level Routing
```go
// Route based on consistency requirements
ConsistencyLevelLimits: map[cassandra.ConsistencyLevel]int{
    cassandra.ConsistencyAll:         100,  // Expensive, limit heavily
    cassandra.ConsistencyQuorum:      1000, // Moderate cost
    cassandra.ConsistencyLocalQuorum: 2000, // Prefer local quorum
    cassandra.ConsistencyOne:         10000, // Cheapest, allow more
}
```

### Token-Based Sharding
```go
// Route based on token ownership
TokenBasedLimiting: true,
TokenRanges: []cassandra.TokenRange{
    {Start: 0, End: 1000},      // Node 1 owns tokens 0-1000
    {Start: 1001, End: 2000},   // Node 2 owns tokens 1001-2000
    {Start: 2001, End: 3000},   // Node 3 owns tokens 2001-3000
}
```

### Datacenter-Aware Routing
```go
DatacenterLimits: map[string]int{
    "datacenter1": 8000,  // Primary datacenter
    "datacenter2": 5000,  // Secondary datacenter
}
LocalDatacenter: "datacenter1",
PreferLocalReplicas: true,
```

### Circuit Breaker Configuration
```go
CircuitBreakerConfig: &cassandra.CircuitBreakerConfig{
    FailureThreshold: 5,           // Open after 5 failures
    RecoveryTimeout:  30 * time.Second, // Try again after 30s
    HalfOpenRequests: 3,           // Test with 3 requests
    SuccessThreshold: 2,           // Close after 2 successes
}
```

## Integration with Main Framework

This Cassandra implementation seamlessly integrates with the main eBPF rate limiting framework:

1. **Protocol Registration**: Cassandra protocol handler registers with the main limiter
2. **Metrics Integration**: Cassandra metrics are exported alongside system metrics  
3. **Configuration**: Cassandra settings are part of the unified configuration
4. **Resource Monitoring**: Inherits system resource awareness from the framework

## Production Considerations

### Security
- **Input Validation**: All Cassandra frames are validated before processing
- **Query Filtering**: Support for query blacklisting/whitelisting based on patterns
- **Resource Limits**: Strict bounds on memory and CPU usage for large clusters
- **Authentication**: Secure credential handling and validation

### Performance
- **Connection Pooling**: Efficient connection reuse and management per node
- **Query Caching**: Cache parsed queries and routing decisions
- **Token Ring Optimization**: Efficient token ring lookups with binary search
- **Batch Processing**: Efficient batch processing of health checks and metrics

### Monitoring
- **Health Checks**: Continuous monitoring of node and token ring health
- **Performance Metrics**: Detailed latency and throughput measurements per datacenter
- **Alerting**: Integration with monitoring systems for automated cluster alerts
- **Cluster Topology**: Real-time cluster state and token distribution tracking

## Cassandra-Specific Commands

The implementation supports key Cassandra operations:

### Connection Commands
- `STARTUP` - Client authentication and protocol negotiation
- `OPTIONS` - Query server capabilities
- `AUTH_RESPONSE` - Authentication responses

### Query Commands
All standard CQL commands are supported with intelligent routing:
- `SELECT` statements → Route to appropriate replicas based on consistency level
- `INSERT`, `UPDATE`, `DELETE` statements → Route to coordinators
- `CREATE`, `ALTER`, `DROP` statements → Route to coordinators
- `BATCH` statements → Route to coordinators with cost-based limiting
- `USE` statements → Update client keyspace context

### Administrative Commands
- `DESCRIBE` - Describe schema objects
- `LIST` - List permissions and roles
- `GRANT`, `REVOKE` - Permission management
- `CREATE/DROP ROLE` - Role management

### Advanced Operations
- **Prepared Statements**: Full support for prepared statement caching and execution
- **Batch Operations**: Logged and unlogged batch statement processing
- **Materialized Views**: Cost-aware routing for expensive MV operations
- **Secondary Indexes**: Routing awareness for index-based queries

This example provides a complete foundation for deploying Cassandra cluster rate limiting in production environments with comprehensive monitoring, intelligent token-aware routing, and advanced rate limiting capabilities tailored specifically for Cassandra's architecture and query patterns.