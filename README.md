# eBPF Database Rate Limiter Framework

A high-performance, eBPF-based database connection rate limiting framework designed to protect database servers from connection overload by intelligently managing connection requests based on system resource usage.

## Architecture Overview

This framework implements a modular, extensible architecture with clean separation of concerns:

### Core Components

- **Abstract Interfaces** (`pkg/interfaces/`): Defines contracts for all major components
- **Core Engine** (`pkg/core/`): Main rate limiter logic and component orchestration  
- **eBPF Manager** (`pkg/ebpf/`): Manages eBPF programs and maps
- **Configuration** (`pkg/config/`): Configuration management with YAML support
- **Metrics** (`pkg/metrics/`): Prometheus-based metrics collection
- **Queue Management** (`pkg/queue/`): Connection request queuing with priority support
- **Error Handling** (`pkg/errors/`): Centralized error management

### Key Features

✅ **Modular Design**: Clean interfaces allow easy implementation of specific database protocols  
✅ **Resource-Aware**: Dynamic connection limits based on CPU and memory usage  
✅ **Queue Management**: Intelligent queuing with timeout and priority support  
✅ **Metrics Collection**: Comprehensive Prometheus metrics  
✅ **Configuration Management**: Flexible YAML-based configuration with environment variable overrides  
✅ **Graceful Shutdown**: Proper cleanup of all resources  

## Implementation Status

### ✅ Completed Framework Components

1. **Core Interfaces** - All abstract interfaces defined:
   - `DatabaseProtocol`: For database-specific protocol handling
   - `ConnectionManager`: For connection lifecycle management  
   - `QueueManager`: For request queuing and prioritization
   - `ResourceMonitor`: For system resource monitoring
   - `MetricsCollector`: For metrics collection and export

2. **Core Implementation**:
   - `DatabaseRateLimiter`: Main orchestration component
   - `EBPFManager`: eBPF program management
   - `BasicConnectionManager`: Connection tracking implementation
   - `BasicQueueManager` & `PriorityQueueManager`: Queue implementations

3. **Supporting Infrastructure**:
   - Configuration loading with validation
   - Prometheus metrics collector
   - Factory pattern for component creation
   - Error handling framework
   - Server application with graceful shutdown

### 🔄 Ready for Database-Specific Implementations

The framework is now ready for implementing specific database protocol handlers:

- **MySQL Protocol Handler** (implement `DatabaseProtocol` interface)
- **Redis Protocol Handler** (implement `DatabaseProtocol` interface)  
- **MongoDB Protocol Handler** (implement `DatabaseProtocol` interface)
- **Resource Monitor Implementation** (implement `ResourceMonitor` interface)

## Directory Structure

```
pkg/
├── interfaces/          # Abstract interfaces and contracts
│   ├── database.go      # DatabaseProtocol interface
│   ├── connection.go    # Connection and ConnectionManager interfaces
│   ├── queue.go         # QueueManager interface
│   ├── monitor.go       # ResourceMonitor interface
│   └── metrics.go       # MetricsCollector interface
├── core/                # Core implementation
│   ├── limiter.go       # Main DatabaseRateLimiter
│   ├── connection.go    # BasicConnectionManager
│   ├── factory.go       # Component factory
│   └── types.go         # Core types and validation
├── ebpf/                # eBPF program management
│   └── manager.go       # EBPFManager implementation
├── config/              # Configuration management
│   ├── config.go        # Configuration structures
│   └── loader.go        # Configuration loading utilities
├── metrics/             # Metrics collection
│   └── collector.go     # Prometheus metrics collector
├── queue/               # Queue management
│   └── manager.go       # Queue implementations
├── errors/              # Error handling
│   └── errors.go        # Error types and utilities
├── protocols/           # Database protocol implementations (ready for specific implementations)
├── monitor/             # Resource monitoring implementations (ready for specific implementations)
└── utils/               # Utility functions (empty, ready for common utilities)

cmd/
└── server/              # Server application
    └── main.go          # Main application entry point
```

## Quick Start

### Prerequisites

- Linux kernel 4.18+ (5.4+ recommended)
- Go 1.21+
- eBPF build tools (clang, llvm, libbpf-dev)
- Linux headers

### Installation

```bash
# Clone the repository
git clone https://github.com/ebpf-ratelimit/db-limiter.git
cd db-limiter

# Install dependencies
make check-deps
make deps

# Build the project
make build

# Run tests
make test
```

### Configuration

The framework supports flexible configuration via YAML files with environment variable overrides:

```yaml
server:
  listen_address: "0.0.0.0:8080"
  metrics_path: "/metrics"

resource_monitor:
  type: "cgroup_v2"
  cgroup_path: "/sys/fs/cgroup"
  update_interval: "5s"
  thresholds:
    cpu_threshold: 80.0
    memory_threshold: 85.0
    base_connections: 100
    max_connections: 2000

queue:
  max_size: 500
  default_timeout: "30s"
  cleanup_interval: "10s"

databases:
  mysql:
    enabled: true
    ports: [3306]
    max_connections: 1000
  redis:
    enabled: true
    ports: [6379]
    max_connections: 5000
  mongodb:
    enabled: true
    ports: [27017]
    max_connections: 800
```

### Usage

```go
// Create configuration
cfg := config.DefaultConfig()

// Create factory and rate limiter  
factory := core.NewFactory(cfg)
rateLimiter, err := factory.CreateDatabaseRateLimiter()

// Set resource monitor implementation (when available)
// rateLimiter.SetResourceMonitor(monitor.NewCgroupV2Monitor())

// Register protocol handlers (when available)
// rateLimiter.RegisterProtocolHandler(mysql.NewMySQLProtocol())

// Start the rate limiter
err = rateLimiter.Start()
defer rateLimiter.Stop()
```

## Development

### Building

```bash
# Build all components
make build

# Build database-specific limiters
make build-mongodb
make build-redis
make build-mysql
make build-cassandra

# Run tests
make test
make test-integration

# Quality checks
make lint
make security
```

### Docker

```bash
# Build Docker image
make docker-build

# Run with Docker
make docker-run
```

## Deployment

### Kubernetes

See [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) for complete deployment guides including:

- Kubernetes DaemonSet deployment
- Docker Compose examples
- Cloud provider configurations
- Production considerations
- Monitoring setup

### System Installation

```bash
# Install to system
sudo make install

# Configure and start
sudo systemctl enable db-limiter
sudo systemctl start db-limiter
```

## Monitoring

The framework provides comprehensive Prometheus metrics:

- Connection counts and rates
- Resource usage (CPU, memory)
- Queue statistics
- Error rates and types
- Performance metrics

Access metrics at `http://localhost:8080/metrics`

## Contributing

We welcome contributions! Please see [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines on:

- Setting up the development environment
- Code style and standards
- Testing requirements
- Pull request process

## Security

For security vulnerabilities, please see our [Security Policy](SECURITY.md).

## License

This project is licensed under the Apache License 2.0 - see the [LICENSE](LICENSE) file for details.
