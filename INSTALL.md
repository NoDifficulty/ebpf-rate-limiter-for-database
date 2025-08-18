# Installation Guide - eBPF Database Rate Limiter

This guide provides comprehensive instructions for installing and deploying the eBPF Database Rate Limiter on Linux systems.

## Table of Contents

- [Prerequisites](#prerequisites)
- [System Requirements](#system-requirements)
- [Installation Methods](#installation-methods)
  - [Quick Installation](#quick-installation)
  - [Manual Installation](#manual-installation)
  - [Docker Installation](#docker-installation)
  - [Kubernetes Installation](#kubernetes-installation)
- [Configuration](#configuration)
- [Service Management](#service-management)
- [Verification](#verification)
- [Troubleshooting](#troubleshooting)
- [Security Considerations](#security-considerations)
- [Upgrading](#upgrading)
- [Uninstallation](#uninstallation)

## Prerequisites

### Required Packages

```bash
# Ubuntu/Debian
sudo apt-get update
sudo apt-get install -y \
    build-essential \
    clang \
    llvm \
    linux-headers-$(uname -r) \
    libbpf-dev \
    pkg-config \
    git \
    make

# CentOS/RHEL/Rocky Linux
sudo yum groupinstall -y "Development Tools"
sudo yum install -y \
    clang \
    llvm \
    kernel-devel \
    kernel-headers \
    libbpf-devel \
    pkgconfig \
    git \
    make

# Fedora
sudo dnf groupinstall -y "Development Tools"
sudo dnf install -y \
    clang \
    llvm \
    kernel-devel \
    kernel-headers \
    libbpf-devel \
    pkgconfig \
    git \
    make

# Alpine Linux
sudo apk add --no-cache \
    build-base \
    clang \
    llvm \
    linux-headers \
    libbpf-dev \
    pkgconf \
    git \
    make
```

### Go Installation

```bash
# Download and install Go 1.21+
wget https://go.dev/dl/go1.21.5.linux-amd64.tar.gz
sudo rm -rf /usr/local/go
sudo tar -C /usr/local -xzf go1.21.5.linux-amd64.tar.gz

# Add to PATH
echo 'export PATH=$PATH:/usr/local/go/bin' >> ~/.bashrc
source ~/.bashrc

# Verify installation
go version
```

## System Requirements

### Minimum Requirements

- **OS**: Linux kernel 4.18+ (5.4+ recommended)
- **Architecture**: x86_64 or ARM64
- **Memory**: 512MB RAM
- **Disk**: 100MB free space
- **Network**: Access to target databases

### Recommended Requirements

- **OS**: Linux kernel 5.8+ with eBPF CO-RE support
- **Architecture**: x86_64
- **Memory**: 2GB RAM
- **Disk**: 1GB free space
- **CPU**: 2+ cores

### Kernel Feature Requirements

```bash
# Check kernel version
uname -r

# Check eBPF support
grep CONFIG_BPF /boot/config-$(uname -r)
grep CONFIG_BPF_SYSCALL /boot/config-$(uname -r)
grep CONFIG_BPF_JIT /boot/config-$(uname -r)

# Check BTF support (recommended)
grep CONFIG_DEBUG_INFO_BTF /boot/config-$(uname -r)

# Check if eBPF filesystem is mounted
mount | grep bpf
```

## Installation Methods

### Quick Installation

#### From Release Package

```bash
# Download latest release
LATEST_VERSION=$(curl -s https://api.github.com/repos/ebpf-ratelimit/db-limiter/releases/latest | grep tag_name | cut -d '"' -f 4)
wget https://github.com/ebpf-ratelimit/db-limiter/releases/download/${LATEST_VERSION}/ebpf-ratelimit-${LATEST_VERSION}-linux-amd64.tar.gz

# Extract and install
tar -xzf ebpf-ratelimit-${LATEST_VERSION}-linux-amd64.tar.gz
cd ebpf-ratelimit-${LATEST_VERSION}
sudo make install
```

#### Using Installation Script

```bash
# Download and run installation script
curl -fsSL https://raw.githubusercontent.com/ebpf-ratelimit/db-limiter/main/scripts/install.sh | sudo bash
```

### Manual Installation

#### Build from Source

```bash
# Clone repository
git clone https://github.com/ebpf-ratelimit/db-limiter.git
cd db-limiter

# Check dependencies
make check-deps

# Build all components
make build

# Run tests (optional)
make test

# Install to system
sudo make install
```

#### Step-by-Step Manual Setup

```bash
# 1. Create system user
sudo useradd -r -s /bin/false -d /var/lib/db-limiter db-limiter

# 2. Create directories
sudo mkdir -p /etc/db-limiter /var/log/db-limiter /usr/share/ebpf-ratelimit

# 3. Copy binaries
sudo cp build/bin/db-limiter /usr/local/bin/
sudo cp build/bin/db-limiter-cli /usr/local/bin/
sudo chmod +x /usr/local/bin/db-limiter /usr/local/bin/db-limiter-cli

# 4. Copy configuration
sudo cp build/config/db-limiter.yaml /etc/db-limiter/

# 5. Copy eBPF programs
sudo cp -r build/ebpf/* /usr/share/ebpf-ratelimit/ 2>/dev/null || true

# 6. Set permissions
sudo chown -R db-limiter:db-limiter /var/log/db-limiter /var/lib/db-limiter
sudo chmod 750 /etc/db-limiter
sudo chmod 640 /etc/db-limiter/db-limiter.yaml

# 7. Install systemd service
sudo cp build/systemd/db-limiter.service /etc/systemd/system/
sudo systemctl daemon-reload
```

### Docker Installation

#### Using Docker Compose

Create `docker-compose.yml`:

```yaml
version: '3.8'

services:
  db-limiter:
    image: ghcr.io/ebpf-ratelimit:latest
    container_name: db-limiter
    restart: unless-stopped
    privileged: true
    pid: host
    network_mode: host
    volumes:
      - /sys/fs/bpf:/sys/fs/bpf
      - /usr/src:/usr/src:ro
      - /lib/modules:/lib/modules:ro
      - ./config:/etc/db-limiter:ro
      - ./logs:/var/log/db-limiter
    environment:
      - LOG_LEVEL=info
    healthcheck:
      test: ["CMD", "/usr/local/bin/db-limiter-cli", "health"]
      interval: 30s
      timeout: 10s
      retries: 3
```

```bash
# Start the service
docker-compose up -d

# View logs
docker-compose logs -f db-limiter
```

#### Using Docker Run

```bash
# Create configuration directory
mkdir -p /opt/db-limiter/config /opt/db-limiter/logs

# Run container
docker run -d \
  --name db-limiter \
  --restart unless-stopped \
  --privileged \
  --pid=host \
  --network=host \
  -v /sys/fs/bpf:/sys/fs/bpf \
  -v /usr/src:/usr/src:ro \
  -v /lib/modules:/lib/modules:ro \
  -v /opt/db-limiter/config:/etc/db-limiter:ro \
  -v /opt/db-limiter/logs:/var/log/db-limiter \
  ghcr.io/ebpf-ratelimit:latest
```

### Kubernetes Installation

#### Using Helm Chart

```bash
# Add Helm repository
helm repo add ebpf-ratelimit https://ebpf-ratelimit.github.io/helm-charts
helm repo update

# Install with custom values
helm install db-limiter ebpf-ratelimit/db-limiter \
  --namespace db-limiter \
  --create-namespace \
  --set config.databases.mongodb.enabled=true \
  --set config.databases.redis.enabled=true
```

#### Using Kubernetes Manifests

```yaml
# db-limiter-daemonset.yaml
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: db-limiter
  namespace: db-limiter
spec:
  selector:
    matchLabels:
      app: db-limiter
  template:
    metadata:
      labels:
        app: db-limiter
    spec:
      hostPID: true
      hostNetwork: true
      serviceAccountName: db-limiter
      securityContext:
        privileged: true
      containers:
      - name: db-limiter
        image: ghcr.io/ebpf-ratelimit:latest
        securityContext:
          privileged: true
        volumeMounts:
        - name: bpf-maps
          mountPath: /sys/fs/bpf
        - name: kernel-src
          mountPath: /usr/src
          readOnly: true
        - name: kernel-modules
          mountPath: /lib/modules
          readOnly: true
        - name: config
          mountPath: /etc/db-limiter
          readOnly: true
      volumes:
      - name: bpf-maps
        hostPath:
          path: /sys/fs/bpf
      - name: kernel-src
        hostPath:
          path: /usr/src
      - name: kernel-modules
        hostPath:
          path: /lib/modules
      - name: config
        configMap:
          name: db-limiter-config
```

## Configuration

### Basic Configuration

Edit `/etc/db-limiter/db-limiter.yaml`:

```yaml
# Server configuration
server:
  listen_address: "0.0.0.0:8080"
  metrics_path: "/metrics"
  health_path: "/health"

# Enable databases to monitor
databases:
  mongodb:
    enabled: true
    ports: [27017, 27018, 27019]
    max_connections: 10000
  redis:
    enabled: true
    ports: [6379, 6380, 6381]
    max_connections: 5000

# Rate limiting configuration
rate_limiting:
  global_rate_limit: 10000
  per_client_limit: 100
  burst_limit: 1000
  window_size: "1m"

# eBPF configuration
ebpf:
  program_path: "/usr/share/ebpf-ratelimit/ebpf"
  maps_pin_path: "/sys/fs/bpf/db-limiter"
  log_level: 2

# Logging configuration
logging:
  level: "info"
  format: "json"
  output: "/var/log/db-limiter/db-limiter.log"
```

### Advanced Configuration

```yaml
# Advanced rate limiting
rate_limiting:
  policies:
    - name: "heavy_users"
      client_patterns: ["10.0.1.*", "192.168.1.100"]
      rate_limit: 50
      burst_limit: 100
    - name: "admin_clients"
      client_patterns: ["10.0.0.*"]
      rate_limit: 1000
      burst_limit: 2000
  
  # Command-specific limits for Redis
  redis_limits:
    read_commands: 10000
    write_commands: 5000
    admin_commands: 100
    
  # Collection-specific limits for MongoDB
  mongodb_limits:
    default_collection: 1000
    heavy_collections: ["logs", "events"]
    heavy_collection_limit: 100

# Security settings
security:
  tls:
    enabled: false
    cert_file: "/etc/db-limiter/tls/server.crt"
    key_file: "/etc/db-limiter/tls/server.key"
  
  authentication:
    enabled: false
    api_keys: []

# Monitoring and alerting
monitoring:
  prometheus:
    enabled: true
    listen_address: "0.0.0.0:9090"
  
  alerts:
    webhook_url: "https://your-webhook-url.com/alerts"
    thresholds:
      high_connection_rate: 8000
      high_error_rate: 0.1
```

## Service Management

### Systemd Service

```bash
# Enable and start service
sudo systemctl enable db-limiter
sudo systemctl start db-limiter

# Check status
sudo systemctl status db-limiter

# View logs
sudo journalctl -u db-limiter -f

# Restart service
sudo systemctl restart db-limiter

# Stop service
sudo systemctl stop db-limiter
```

### Service Configuration

Edit `/etc/systemd/system/db-limiter.service` if needed:

```ini
[Unit]
Description=eBPF Database Rate Limiter
Documentation=https://github.com/ebpf-ratelimit/db-limiter
After=network.target
Wants=network.target

[Service]
Type=simple
User=db-limiter
Group=db-limiter
ExecStart=/usr/local/bin/db-limiter --config /etc/db-limiter/db-limiter.yaml
ExecReload=/bin/kill -HUP $MAINPID
Restart=always
RestartSec=5
LimitNOFILE=65536

# Security settings
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/sys/fs/bpf /var/log/db-limiter
NoNewPrivileges=true
AmbientCapabilities=CAP_SYS_ADMIN CAP_SYS_RESOURCE CAP_NET_ADMIN

[Install]
WantedBy=multi-user.target
```

## Verification

### Health Checks

```bash
# Check service health
curl http://localhost:8080/health

# Check metrics
curl http://localhost:8080/metrics

# CLI health check
db-limiter-cli health

# CLI status
db-limiter-cli status

# Show active connections
db-limiter-cli connections list

# Show rate limiting stats
db-limiter-cli stats rate-limiting
```

### eBPF Program Verification

```bash
# List loaded eBPF programs
sudo bpftool prog list | grep db-limiter

# Show eBPF maps
sudo bpftool map list | grep db-limiter

# Inspect specific map
sudo bpftool map dump name db_limiter_connections

# Show program info
sudo bpftool prog show id <program_id>
```

### Log Analysis

```bash
# Follow application logs
sudo tail -f /var/log/db-limiter/db-limiter.log

# Search for errors
sudo grep -i error /var/log/db-limiter/db-limiter.log

# Check rate limiting events
sudo grep "rate limit" /var/log/db-limiter/db-limiter.log

# Monitor systemd journal
sudo journalctl -u db-limiter --since "1 hour ago"
```

## Troubleshooting

### Common Issues

#### eBPF Programs Not Loading

```bash
# Check kernel support
uname -r
grep CONFIG_BPF /boot/config-$(uname -r)

# Check eBPF filesystem
mount | grep bpf
sudo mount -t bpf bpf /sys/fs/bpf

# Check permissions
ls -la /sys/fs/bpf/
sudo chmod 755 /sys/fs/bpf
```

#### Permission Denied Errors

```bash
# Check user permissions
sudo usermod -a -G bpf db-limiter

# Set capabilities
sudo setcap cap_sys_admin,cap_sys_resource,cap_net_admin+ep /usr/local/bin/db-limiter

# Check SELinux (if enabled)
sudo setsebool -P use_bpf_syscall 1
```

#### High Memory Usage

```bash
# Check eBPF map sizes
sudo bpftool map list | grep db-limiter
sudo bpftool map show name db_limiter_connections

# Monitor memory usage
cat /proc/$(pgrep db-limiter)/status | grep Vm
```

#### Connection Issues

```bash
# Check network connectivity
netstat -tulpn | grep db-limiter
ss -tulpn | grep db-limiter

# Check firewall
sudo iptables -L | grep 8080
sudo ufw status

# Test connectivity
telnet localhost 8080
curl -v http://localhost:8080/health
```

### Debug Mode

```bash
# Run in debug mode
sudo /usr/local/bin/db-limiter \
  --config /etc/db-limiter/db-limiter.yaml \
  --log-level debug \
  --console

# Enable eBPF tracing
echo 1 | sudo tee /sys/kernel/debug/tracing/events/bpf/enable
```

### Collecting Support Information

```bash
# System information
uname -a
cat /etc/os-release
free -h
df -h

# Service status
sudo systemctl status db-limiter
sudo journalctl -u db-limiter --no-pager

# eBPF information
sudo bpftool prog list
sudo bpftool map list
sudo dmesg | grep -i bpf

# Network information
netstat -i
ip route show
```

## Security Considerations

### Minimal Privileges

```bash
# Create dedicated user
sudo useradd -r -s /bin/false db-limiter

# Set file permissions
sudo chown root:db-limiter /usr/local/bin/db-limiter
sudo chmod 750 /usr/local/bin/db-limiter

# Configuration security
sudo chmod 640 /etc/db-limiter/db-limiter.yaml
sudo chown root:db-limiter /etc/db-limiter/db-limiter.yaml
```

### Firewall Configuration

```bash
# UFW (Ubuntu)
sudo ufw allow 8080/tcp comment "DB Limiter API"
sudo ufw allow 9090/tcp comment "DB Limiter Metrics"

# iptables
sudo iptables -A INPUT -p tcp --dport 8080 -j ACCEPT
sudo iptables -A INPUT -p tcp --dport 9090 -j ACCEPT
```

### TLS Configuration

```bash
# Generate self-signed certificate
sudo openssl req -x509 -nodes -days 365 -newkey rsa:2048 \
  -keyout /etc/db-limiter/tls/server.key \
  -out /etc/db-limiter/tls/server.crt

# Set permissions
sudo chmod 600 /etc/db-limiter/tls/server.key
sudo chmod 644 /etc/db-limiter/tls/server.crt
```

## Upgrading

### In-Place Upgrade

```bash
# Stop service
sudo systemctl stop db-limiter

# Backup configuration
sudo cp -r /etc/db-limiter /etc/db-limiter.backup

# Download new version
wget https://github.com/ebpf-ratelimit/db-limiter/releases/download/v1.3.0/ebpf-ratelimit-v1.3.0-linux-amd64.tar.gz

# Extract and install
tar -xzf ebpf-ratelimit-v1.3.0-linux-amd64.tar.gz
cd ebpf-ratelimit-v1.3.0
sudo make install

# Start service
sudo systemctl start db-limiter

# Verify
sudo systemctl status db-limiter
```

### Rolling Upgrade (Kubernetes)

```bash
# Update image version
kubectl set image daemonset/db-limiter db-limiter=ghcr.io/ebpf-ratelimit:v1.3.0

# Monitor rollout
kubectl rollout status daemonset/db-limiter

# Verify
kubectl get pods -l app=db-limiter
```

## Uninstallation

### Complete Removal

```bash
# Stop and disable service
sudo systemctl stop db-limiter
sudo systemctl disable db-limiter

# Remove binaries
sudo rm -f /usr/local/bin/db-limiter /usr/local/bin/db-limiter-cli

# Remove configuration
sudo rm -rf /etc/db-limiter

# Remove data directories
sudo rm -rf /var/log/db-limiter /var/lib/db-limiter /usr/share/ebpf-ratelimit

# Remove systemd service
sudo rm -f /etc/systemd/system/db-limiter.service
sudo systemctl daemon-reload

# Remove user
sudo userdel db-limiter

# Clean eBPF maps (optional)
sudo rm -rf /sys/fs/bpf/db-limiter
```

### Docker Cleanup

```bash
# Stop and remove container
docker stop db-limiter
docker rm db-limiter

# Remove image
docker rmi ghcr.io/ebpf-ratelimit:latest

# Clean volumes
docker volume prune
```

## Support

For additional support:

- **Documentation**: [https://docs.ebpf-ratelimit.io](https://docs.ebpf-ratelimit.io)
- **GitHub Issues**: [https://github.com/ebpf-ratelimit/db-limiter/issues](https://github.com/ebpf-ratelimit/db-limiter/issues)
- **Community Forum**: [https://community.ebpf-ratelimit.io](https://community.ebpf-ratelimit.io)
- **Email**: support@ebpf-ratelimit.io