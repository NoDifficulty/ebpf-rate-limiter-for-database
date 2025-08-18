# MySQL Cluster Rate Limiting Example

This example demonstrates how to use the eBPF rate limiter framework with MySQL cluster support including master-slave replication, read/write splitting, and advanced rate limiting policies.

## Features Demonstrated

### 🏗️ **MySQL Cluster Architecture**
- **Master-Slave Configuration**: Support for master and slave nodes with automatic failover
- **Read/Write Splitting**: Intelligent routing of read queries to slaves and write queries to masters
- **Health Monitoring**: Continuous health checks with replication lag monitoring
- **Load Balancing**: Multiple strategies including round-robin, least connections, and adaptive
- **Client Affinity**: Sticky connections for improved performance and consistency

### 🛡️ **Advanced Rate Limiting**
- **Multi-Level Limits**: Global, per-client, per-node, per-database, and per-table limits
- **Query-Type Limits**: Different limits for SELECT, INSERT, UPDATE, DELETE, DDL, and admin queries
- **Database Pattern Limits**: Pattern-based rate limiting (e.g., `production.*`, `test_*`)
- **Query Pattern Limits**: Regex-based query pattern matching and limiting
- **Cost-Based Limiting**: Query complexity analysis with cost-based rate limiting
- **Time-Based Restrictions**: Hour and day-based access controls

### 📊 **Comprehensive Monitoring**
- **Real-time Metrics**: Connection counts, query rates, health status, replication lag
- **Prometheus Integration**: Full metrics export for monitoring systems
- **Performance Tracking**: Response times, queue wait times, routing latency
- **Query Analytics**: Query type distribution, slow query tracking, error rates
- **Cluster Topology**: Node status, master-slave relationships, load distribution

### 🎯 **Intelligent Routing**
- **Strategy-Based**: Multiple routing algorithms (read/write split, query type, database-based)
- **Health-Aware**: Route traffic away from unhealthy or high-latency nodes
- **Circuit Breaker**: Automatic failover when nodes become unavailable
- **Replication-Aware**: Route reads to slaves with acceptable replication lag
- **Database Sharding**: Route queries based on database or table patterns

## Configuration

### MySQL Cluster Nodes
```go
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
    },
    {
        Host:           "localhost",
        Port:           3307,
        Role:           mysql.NodeRoleSlave,
        MaxConnections: 800,
        Priority:       2,
        Weight:         0.8,
        ReadOnly:       true,
    },
    // Additional nodes...
}
```

### Rate Limiting Policies
```go
RateLimit: &mysql.RateLimitConfig{
    GlobalConnectionLimit:    10000,
    GlobalQueryLimit:         1000000,
    PerClientConnectionLimit: 100,
    PerClientQueryLimit:      10000,
    SelectQueryLimit:         50000,
    InsertQueryLimit:         20000,
    UpdateQueryLimit:         15000,
    DeleteQueryLimit:         10000,
    DDLQueryLimit:            1000,
    DatabaseLimits: map[string]int{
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
        "REGEX:SELECT .* FROM .* WHERE .*": 100,
    },
    CostBasedLimiting: true,
    MaxQueryCost:      1000,
}
```

### Routing Configuration
```go
Routing: &mysql.RoutingPolicy{
    Strategy:            mysql.RoutingStrategyReadWriteSplit,
    LoadBalancing:       mysql.LoadBalancingModeAdaptive,
    ReadPreference:      mysql.ReadPreferenceMasterPreferred,
    EnableAffinity:      true,
    AffinityTimeout:     30 * time.Minute,
    FailoverEnabled:     true,
    CircuitBreaker:      true,
    CircuitBreakerConfig: &mysql.CircuitBreakerConfig{
        FailureThreshold: 5,
        RecoveryTimeout:  30 * time.Second,
    },
}
```

## Running the Example

```bash
# Navigate to the example directory
cd examples/mysql

# Build and run
go build -o mysql-example .
./mysql-example
```

## Expected Output

The example will demonstrate:

1. **Startup**: Initialization of MySQL cluster nodes and health checks
2. **Connection Routing**: How clients are routed to different nodes
3. **Read/Write Splitting**: Query routing based on operation type
4. **Rate Limiting**: Enforcement of various rate limiting policies
5. **Load Testing**: Rapid query execution to trigger rate limits
6. **Query Type Analysis**: Different routing for different query types

```
=== MySQL Cluster Rate Limiter Started ===
Monitoring MySQL cluster nodes:
  - localhost:3306 (role: master, max connections: 1000, priority: 1)
  - localhost:3307 (role: master, max connections: 1000, priority: 1)
  - localhost:3308 (role: slave, max connections: 800, priority: 2)

--- Testing client 1: 192.168.1.100:12345 ---
✓ Connection ALLOWED to node: localhost:3306
  Routing strategy: read_write_split (confidence: 0.95)
  ✓ Query SELECT * FROM users WHERE id = 123 ALLOWED → localhost:3308
    Query type: SELECT, Database: test, Table: users
  ✓ Query INSERT INTO orders (user_id, amount) VALUES (123, 99.99) ALLOWED → localhost:3306
    Query type: INSERT, Database: test, Table: orders
  ✓ Query UPDATE users SET last_login = NOW() WHERE id = 123 ALLOWED → localhost:3306
    Query type: UPDATE, Database: test, Table: users

--- Testing Rate Limiting with Rapid Queries ---
Rapid queries result: 85 allowed, 15 denied

--- Testing Query Type Routing ---
Query: SELECT * FROM users → localhost:3308 (should route to read replica)
Query: INSERT INTO logs (message) VALUES ('test') → localhost:3306 (should route to master)
Query: UPDATE users SET email = 'new@email.com' → localhost:3306 (should route to master)
Query: CREATE INDEX idx_user_email ON users(email) → localhost:3306 (should route to master)

--- Final Cluster Status ---
Total nodes: 3
Healthy nodes: 3
Master nodes: 2
Slave nodes: 1
Total connections: 1247
Client affinity entries: 5
Node localhost:3306: 456/1000 connections, healthy: true, role: master
Node localhost:3307: 234/1000 connections, healthy: true, role: master
Node localhost:3308: 557/800 connections, healthy: true, role: slave
  Replication lag: 150ms
```

## MySQL Protocol Support

The implementation includes:

- **MySQL Wire Protocol**: Full support for MySQL client-server protocol
- **Authentication**: Standard MySQL authentication with username/password
- **Query Parsing**: Detection and parsing of SQL statements
- **Command Types**: Support for all MySQL command types (COM_QUERY, COM_PREPARE, etc.)
- **Error Responses**: MySQL-compliant error messages with proper error codes
- **Transaction Support**: BEGIN, COMMIT, ROLLBACK transaction handling

## Query Type Classification

MySQL queries are classified into categories for routing and rate limiting:

```go
// Read queries (can route to slaves)
QueryTypeSelect, QueryTypeShow, QueryTypeDescribe, QueryTypeExplain

// Write queries (must route to master)
QueryTypeInsert, QueryTypeUpdate, QueryTypeDelete, QueryTypeReplace

// DDL queries (master only)
QueryTypeCreate, QueryTypeDrop, QueryTypeAlter, QueryTypeTruncate

// Transaction queries (master for consistency)
QueryTypeBegin, QueryTypeCommit, QueryTypeRollback

// Admin queries (any node)
QueryTypeUse, QueryTypeSet, QueryTypeCall
```

## Replication and Failover

The system monitors MySQL replication health:

- **Replication Lag Monitoring**: Continuous monitoring of slave lag
- **Health Checks**: Regular `SHOW SLAVE STATUS` and `SHOW MASTER STATUS` queries
- **Automatic Failover**: Promote slaves to masters when needed
- **Read Preference**: Configure whether to prefer masters or slaves for reads
- **Lag Thresholds**: Configure maximum acceptable replication lag

## Cost-Based Rate Limiting

Queries are assigned costs based on complexity:

```go
// Base costs by query type
SELECT: 1, INSERT: 2, UPDATE: 3, DELETE: 3, CREATE: 5, DROP: 5

// Complexity multipliers
JOIN: 2x, GROUP BY: 2x, ORDER BY: 2x, UNION: 3x, Subqueries: 2x

// Example costs:
"SELECT id FROM users WHERE id = 123"                    → Cost: 1
"SELECT * FROM users"                                     → Cost: 1
"SELECT u.*, o.* FROM users u JOIN orders o ON u.id = o.user_id" → Cost: 2
"SELECT COUNT(*) FROM users GROUP BY country ORDER BY COUNT(*)"  → Cost: 4
```

## Metrics Available

### Connection Metrics
- `mysql_limiter_node_connections` - Connections per node
- `mysql_limiter_cluster_connections` - Total cluster connections
- `mysql_limiter_connections_by_database` - Per-database connections

### Query Metrics  
- `mysql_limiter_queries_total` - Total queries by type
- `mysql_limiter_query_duration_seconds` - Query latency
- `mysql_limiter_query_errors_total` - Query errors

### Rate Limiting Metrics
- `mysql_limiter_rate_limit_hits_total` - Rate limit violations
- `mysql_limiter_token_bucket_tokens` - Available tokens

### Cluster Metrics
- `mysql_limiter_node_health` - Node health status
- `mysql_limiter_replication_lag_seconds` - Replication lag
- `mysql_limiter_cluster_topology_info` - Cluster topology

### Performance Metrics
- `mysql_limiter_routing_latency_seconds` - Routing decision latency
- `mysql_limiter_query_response_time_seconds` - Query response times
- `mysql_limiter_slow_queries_total` - Slow query count

## Advanced Features

### Database and Table Sharding
```go
// Route based on database pattern
DatabaseLimits: map[string]int{
    "user_db_*":     5000,  // All user databases
    "analytics_*":   1000,  // Analytics databases
    "temp_*":        100,   // Temporary databases
}

// Route based on table pattern
TableLimits: map[string]int{
    "user_data":     3000,
    "session_*":     5000,  // All session tables
    "cache_*":       10000, // Cache tables
}
```

### Time-Based Access Control
```go
TimeRestrictions: &mysql.TimeRestriction{
    AllowedHours: []int{9, 10, 11, 12, 13, 14, 15, 16, 17}, // Business hours
    AllowedDays:  []int{1, 2, 3, 4, 5},                     // Weekdays only
    Timezone:     "America/New_York",
}
```

### Circuit Breaker Configuration
```go
CircuitBreakerConfig: &mysql.CircuitBreakerConfig{
    FailureThreshold: 5,           // Open after 5 failures
    RecoveryTimeout:  30 * time.Second, // Try again after 30s
    HalfOpenRequests: 3,           // Test with 3 requests
    SuccessThreshold: 2,           // Close after 2 successes
}
```

## Integration with Main Framework

This MySQL implementation seamlessly integrates with the main eBPF rate limiting framework:

1. **Protocol Registration**: MySQL protocol handler registers with the main limiter
2. **Metrics Integration**: MySQL metrics are exported alongside system metrics  
3. **Configuration**: MySQL settings are part of the unified configuration
4. **Resource Monitoring**: Inherits system resource awareness from the framework

## Production Considerations

### Security
- **Input Validation**: All MySQL packets are validated before processing
- **Query Filtering**: Support for query blacklisting/whitelisting
- **Resource Limits**: Strict bounds on memory and CPU usage
- **Authentication**: Secure credential handling and validation

### Performance
- **Connection Pooling**: Efficient connection reuse and management
- **Query Caching**: Cache parsed queries and routing decisions
- **Lock-Free Paths**: Optimized data structures for high concurrency
- **Batch Processing**: Efficient batch processing of health checks and metrics

### Monitoring
- **Health Checks**: Continuous monitoring of node and replication health
- **Performance Metrics**: Detailed latency and throughput measurements
- **Alerting**: Integration with monitoring systems for automated alerts
- **Cluster Topology**: Real-time cluster state tracking

## MySQL Cluster Commands

The implementation supports key MySQL operations:

### Connection Commands
- `AUTH` - Client authentication
- `USE database` - Change database
- `PING` - Test connectivity
- `QUIT` - Close connection

### Query Commands
All standard SQL commands are supported with intelligent routing:
- `SELECT` statements → Route to read replicas when possible
- `INSERT`, `UPDATE`, `DELETE` statements → Route to master
- `CREATE`, `ALTER`, `DROP` statements → Route to master
- `BEGIN`, `COMMIT`, `ROLLBACK` → Route to master for consistency

### Administrative Commands
- `SHOW DATABASES` - List databases
- `SHOW TABLES` - List tables in database
- `SHOW PROCESSLIST` - Show running processes
- `SHOW SLAVE STATUS` - Check replication status
- `SHOW MASTER STATUS` - Check master status

This example provides a complete foundation for deploying MySQL cluster rate limiting in production environments with comprehensive monitoring, intelligent routing, and advanced rate limiting capabilities.