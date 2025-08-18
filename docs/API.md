# API Reference

This document describes the API interfaces and endpoints provided by the eBPF Database Rate Limiter.

## REST API Endpoints

### Health Check

#### GET /health

Returns the health status of the rate limiter service.

**Response:**
```json
{
  "status": "ok",
  "timestamp": "2023-12-01T10:00:00Z",
  "version": "1.2.0",
  "uptime": "2h15m30s"
}
```

**Status Codes:**
- `200 OK` - Service is healthy
- `503 Service Unavailable` - Service is unhealthy

### Metrics

#### GET /metrics

Returns Prometheus-formatted metrics for monitoring.

**Response:** Prometheus text format

**Example:**
```
# HELP database_limiter_active_connections Number of active database connections
# TYPE database_limiter_active_connections gauge
database_limiter_active_connections{database_type="mysql",host="localhost"} 150
database_limiter_active_connections{database_type="redis",host="localhost"} 300

# HELP database_limiter_total_connections Total number of database connection attempts
# TYPE database_limiter_total_connections counter
database_limiter_total_connections{database_type="mysql",host="localhost",status="accepted"} 5000
database_limiter_total_connections{database_type="mysql",host="localhost",status="rejected"} 25
```

### Configuration

#### GET /config

Returns the current configuration (sensitive values redacted).

**Response:**
```json
{
  "server": {
    "listen_address": "0.0.0.0:8080",
    "metrics_path": "/metrics"
  },
  "resource_monitor": {
    "update_interval": "5s",
    "thresholds": {
      "cpu_threshold": 80.0,
      "memory_threshold": 85.0,
      "base_connections": 100,
      "max_connections": 2000
    }
  },
  "databases": {
    "mysql": {
      "enabled": true,
      "ports": [3306],
      "max_connections": 1000
    }
  }
}
```

#### PUT /config/reload

Reloads configuration from file.

**Response:**
```json
{
  "status": "reloaded",
  "timestamp": "2023-12-01T10:00:00Z",
  "message": "Configuration reloaded successfully"
}
```

**Status Codes:**
- `200 OK` - Configuration reloaded successfully
- `400 Bad Request` - Configuration validation failed
- `500 Internal Server Error` - Reload failed

### Statistics

#### GET /stats

Returns current runtime statistics.

**Response:**
```json
{
  "connections": {
    "active": 450,
    "total": 15000,
    "queued": 25,
    "rejected": 100,
    "timed_out": 15
  },
  "resources": {
    "cpu_usage": 65.5,
    "memory_usage": 70.2,
    "current_max_connections": 1500
  },
  "protocols": {
    "mysql": {
      "active": 200,
      "total": 8000,
      "rejected": 50
    },
    "redis": {
      "active": 250,
      "total": 7000,
      "rejected": 50
    }
  },
  "uptime": "5h30m45s",
  "version": "1.2.0"
}
```

#### GET /stats/{protocol}

Returns statistics for a specific database protocol.

**Parameters:**
- `protocol` - Database protocol name (mysql, redis, mongodb, cassandra)

**Response:**
```json
{
  "protocol": "mysql",
  "connections": {
    "active": 200,
    "total": 8000,
    "queued": 10,
    "rejected": 50,
    "avg_duration": "45.2s"
  },
  "ports": [3306, 3307],
  "config": {
    "enabled": true,
    "max_connections": 1000
  }
}
```

### Control Operations

#### POST /control/start

Starts the rate limiting engine (if not already running).

**Response:**
```json
{
  "status": "started",
  "timestamp": "2023-12-01T10:00:00Z"
}
```

#### POST /control/stop

Gracefully stops the rate limiting engine.

**Response:**
```json
{
  "status": "stopped",
  "timestamp": "2023-12-01T10:00:00Z"
}
```

#### POST /control/drain

Begins draining existing connections (stops accepting new ones).

**Response:**
```json
{
  "status": "draining",
  "timestamp": "2023-12-01T10:00:00Z",
  "active_connections": 150
}
```

## Go API Interfaces

### Core Interfaces

#### DatabaseProtocol

```go
type DatabaseProtocol interface {
    // Identify checks if the packet belongs to this protocol
    Identify(packet []byte) bool
    
    // IsConnectionRequest checks if the packet is a connection request
    IsConnectionRequest(packet []byte) bool
    
    // IsConnectionClose checks if the packet is a connection close request
    IsConnectionClose(packet []byte) bool
    
    // BuildErrorResponse builds a protocol-specific error response
    BuildErrorResponse(errorCode ErrorCode) []byte
    
    // Name returns the protocol name
    Name() string
}
```

#### ConnectionManager

```go
type ConnectionManager interface {
    // CanAcceptConnection checks if a new connection can be accepted
    CanAcceptConnection(clientAddr net.Addr) (bool, error)
    
    // RegisterConnection registers a new connection
    RegisterConnection(conn Connection) error
    
    // UnregisterConnection removes a connection
    UnregisterConnection(connID string) error
    
    // GetActiveConnections returns current active connection count
    GetActiveConnections() int
    
    // GetQueueLength returns current queue length
    GetQueueLength() int
}
```

#### ResourceMonitor

```go
type ResourceMonitor interface {
    // GetCPUUsage returns current CPU usage percentage
    GetCPUUsage() (float64, error)
    
    // GetMemoryUsage returns current memory usage percentage
    GetMemoryUsage() (float64, error)
    
    // CalculateMaxConnections calculates max connections based on resources
    CalculateMaxConnections() (int, error)
    
    // Start begins resource monitoring
    Start(ctx context.Context) error
    
    // Stop stops resource monitoring
    Stop() error
}
```

### Configuration Types

#### Config

```go
type Config struct {
    Server           ServerConfig           `yaml:"server"`
    ResourceMonitor  ResourceMonitorConfig  `yaml:"resource_monitor"`
    Queue           QueueConfig            `yaml:"queue"`
    Databases       map[string]DatabaseConfig `yaml:"databases"`
    Logging         LoggingConfig          `yaml:"logging"`
    Metrics         MetricsConfig          `yaml:"metrics"`
}
```

#### DatabaseConfig

```go
type DatabaseConfig struct {
    Enabled        bool     `yaml:"enabled"`
    Ports          []uint16 `yaml:"ports"`
    MaxConnections int      `yaml:"max_connections"`
    ProtocolConfig map[string]interface{} `yaml:"protocol_config"`
}
```

## Error Codes

### HTTP API Errors

| Code | Description |
|------|-------------|
| 400  | Bad Request - Invalid input or configuration |
| 404  | Not Found - Endpoint or resource not found |
| 409  | Conflict - Operation conflicts with current state |
| 500  | Internal Server Error - Unexpected server error |
| 503  | Service Unavailable - Service is unhealthy |

### Protocol Error Codes

```go
type ErrorCode int

const (
    ErrorCodeNone ErrorCode = iota
    ErrorCodeMaxConnectionsReached
    ErrorCodeQueueFull
    ErrorCodeQueueTimeout
    ErrorCodeResourceExhausted
    ErrorCodeSystemError
    ErrorCodeProtocolError
    ErrorCodeConfigError
)
```

## Metrics Reference

### Connection Metrics

| Metric | Type | Description | Labels |
|--------|------|-------------|---------|
| `database_limiter_active_connections` | Gauge | Number of active connections | `database_type`, `host` |
| `database_limiter_queued_connections` | Gauge | Number of queued connections | `database_type`, `host` |
| `database_limiter_total_connections` | Counter | Total connection attempts | `database_type`, `host`, `status` |
| `database_limiter_rejected_connections` | Counter | Rejected connections | `database_type`, `host`, `reason` |
| `database_limiter_connection_duration_seconds` | Histogram | Connection duration | `database_type`, `host` |
| `database_limiter_queue_wait_time_seconds` | Histogram | Queue wait time | `database_type`, `host` |

### Resource Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `database_limiter_cpu_usage_percent` | Gauge | CPU usage percentage |
| `database_limiter_memory_usage_percent` | Gauge | Memory usage percentage |
| `database_limiter_max_connections` | Gauge | Current maximum connections allowed |

### Error Metrics

| Metric | Type | Description | Labels |
|--------|------|-------------|---------|
| `database_limiter_errors_total` | Counter | Total errors | `error_type`, `component` |
| `database_limiter_ebpf_errors_total` | Counter | eBPF-specific errors | `program`, `error_type` |

## Usage Examples

### Checking Service Health

```bash
curl http://localhost:8080/health
```

### Getting Current Statistics

```bash
curl http://localhost:8080/stats | jq '.'
```

### Monitoring with Prometheus

```yaml
# prometheus.yml
scrape_configs:
  - job_name: 'ebpf-ratelimit'
    static_configs:
      - targets: ['localhost:8080']
    metrics_path: '/metrics'
    scrape_interval: 30s
```

### Graceful Shutdown

```bash
# Begin draining connections
curl -X POST http://localhost:8080/control/drain

# Wait for connections to finish, then stop
curl -X POST http://localhost:8080/control/stop
```