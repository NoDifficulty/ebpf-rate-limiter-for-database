# Deployment Guide

This document provides comprehensive deployment strategies for the eBPF Database Rate Limiter in various environments.

## Table of Contents

- [Prerequisites](#prerequisites)
- [Deployment Architectures](#deployment-architectures)
- [Container Deployments](#container-deployments)
- [Kubernetes Deployments](#kubernetes-deployments)
- [Cloud Provider Specific](#cloud-provider-specific)
- [Production Considerations](#production-considerations)
- [Monitoring and Alerting](#monitoring-and-alerting)
- [Troubleshooting](#troubleshooting)

## Prerequisites

### System Requirements

- **Linux kernel 4.18+** (5.4+ recommended for CO-RE support)
- **Architecture**: x86_64 or ARM64
- **Memory**: Minimum 512MB, recommended 2GB+
- **CPU**: 1+ cores (2+ recommended for production)
- **Privileges**: CAP_SYS_ADMIN, CAP_NET_ADMIN, CAP_BPF capabilities

### Network Requirements

- **Ingress**: Access to database ports being protected
- **Egress**: Access to monitoring endpoints (if used)
- **Management**: SSH/kubectl access for administration

### eBPF Support

```bash
# Verify eBPF support
uname -r
grep CONFIG_BPF /boot/config-$(uname -r)
mount | grep bpf
```

## Deployment Architectures

### 1. Sidecar Pattern (Recommended)

Deploy rate limiter as a sidecar container alongside database containers.

**Advantages:**
- Isolated failure domains
- Easy to scale with applications
- Simple network configuration

**Architecture:**
```
┌─────────────────────────────────────┐
│ Pod/Host                            │
├─────────────────┬───────────────────┤
│ Rate Limiter    │ Database          │
│ (eBPF)          │ (MySQL/Redis/etc) │
├─────────────────┴───────────────────┤
│ Shared Network Namespace            │
└─────────────────────────────────────┘
```

### 2. Gateway Pattern

Deploy as a centralized gateway for multiple databases.

**Advantages:**
- Centralized policy enforcement
- Simplified management
- Cross-database correlation

**Architecture:**
```
Internet → Load Balancer → Rate Limiter → Database Cluster
```

### 3. Per-Node Pattern

Deploy one instance per cluster node using DaemonSet.

**Advantages:**
- Node-level resource awareness
- Local eBPF program management
- Reduced network latency

## Container Deployments

### Docker Compose

```yaml
version: '3.8'

services:
  # Database service
  mysql:
    image: mysql:8.0
    environment:
      MYSQL_ROOT_PASSWORD: rootpass
      MYSQL_DATABASE: app
    ports:
      - "3306:3306"
    networks:
      - db-network

  # Rate limiter sidecar
  db-limiter:
    image: ghcr.io/ebpf-ratelimit/db-limiter:latest
    privileged: true
    pid: "host"
    network_mode: "host"
    volumes:
      - /sys/fs/bpf:/sys/fs/bpf
      - /usr/src:/usr/src:ro
      - /lib/modules:/lib/modules:ro
      - ./config/limiter.yaml:/etc/db-limiter/config.yaml:ro
    depends_on:
      - mysql
    environment:
      - LOG_LEVEL=info
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8080/health"]
      interval: 30s
      timeout: 10s
      retries: 3

  # Monitoring
  prometheus:
    image: prom/prometheus:latest
    ports:
      - "9090:9090"
    volumes:
      - ./prometheus.yml:/etc/prometheus/prometheus.yml:ro
    networks:
      - monitoring

  grafana:
    image: grafana/grafana:latest
    ports:
      - "3000:3000"
    environment:
      - GF_SECURITY_ADMIN_PASSWORD=admin
    networks:
      - monitoring

networks:
  db-network:
    driver: bridge
  monitoring:
    driver: bridge
```

### Docker Run Example

```bash
# Run MySQL
docker run -d \
  --name mysql \
  -e MYSQL_ROOT_PASSWORD=rootpass \
  -p 3306:3306 \
  mysql:8.0

# Run rate limiter
docker run -d \
  --name db-limiter \
  --privileged \
  --pid=host \
  --network=host \
  -v /sys/fs/bpf:/sys/fs/bpf \
  -v /usr/src:/usr/src:ro \
  -v /lib/modules:/lib/modules:ro \
  -v $(pwd)/config:/etc/db-limiter:ro \
  ghcr.io/ebpf-ratelimit/db-limiter:latest
```

## Kubernetes Deployments

### DaemonSet Deployment

```yaml
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: ebpf-ratelimit
  namespace: db-protection
  labels:
    app: ebpf-ratelimit
spec:
  selector:
    matchLabels:
      app: ebpf-ratelimit
  template:
    metadata:
      labels:
        app: ebpf-ratelimit
    spec:
      hostNetwork: true
      hostPID: true
      serviceAccountName: ebpf-ratelimit
      securityContext:
        privileged: true
      tolerations:
      - key: node-role.kubernetes.io/control-plane
        operator: Exists
        effect: NoSchedule
      containers:
      - name: ebpf-ratelimit
        image: ghcr.io/ebpf-ratelimit/db-limiter:v1.2.0
        securityContext:
          privileged: true
          capabilities:
            add:
            - SYS_ADMIN
            - NET_ADMIN
            - BPF
        ports:
        - containerPort: 8080
          name: http-api
        - containerPort: 9090
          name: metrics
        env:
        - name: NODE_NAME
          valueFrom:
            fieldRef:
              fieldPath: spec.nodeName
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
        resources:
          requests:
            memory: 128Mi
            cpu: 100m
          limits:
            memory: 512Mi
            cpu: 500m
        livenessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 10
        readinessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 5
          periodSeconds: 5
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
          name: ebpf-ratelimit-config
```

### RBAC Configuration

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: ebpf-ratelimit
  namespace: db-protection

---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: ebpf-ratelimit
rules:
- apiGroups: [""]
  resources: ["nodes"]
  verbs: ["get", "list"]
- apiGroups: [""]
  resources: ["pods"]
  verbs: ["get", "list"]

---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: ebpf-ratelimit
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: ebpf-ratelimit
subjects:
- kind: ServiceAccount
  name: ebpf-ratelimit
  namespace: db-protection
```

### ConfigMap

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: ebpf-ratelimit-config
  namespace: db-protection
data:
  config.yaml: |
    server:
      listen_address: "0.0.0.0:8080"
      metrics_path: "/metrics"
      
    resource_monitor:
      type: "cgroup_v2"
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
        
    logging:
      level: "info"
      format: "json"
      output: "stdout"
      
    metrics:
      enabled: true
      interval: "15s"
```

### Service and ServiceMonitor

```yaml
apiVersion: v1
kind: Service
metadata:
  name: ebpf-ratelimit
  namespace: db-protection
  labels:
    app: ebpf-ratelimit
spec:
  ports:
  - name: http-api
    port: 8080
    targetPort: 8080
  - name: metrics
    port: 9090
    targetPort: 9090
  selector:
    app: ebpf-ratelimit

---
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: ebpf-ratelimit
  namespace: db-protection
spec:
  selector:
    matchLabels:
      app: ebpf-ratelimit
  endpoints:
  - port: metrics
    interval: 30s
    path: /metrics
```

## Cloud Provider Specific

### AWS EKS

```yaml
# Enable eBPF support
apiVersion: v1
kind: ConfigMap
metadata:
  name: amazon-vpc-cni
  namespace: kube-system
data:
  enable-network-policy: "true"
  
---
# Security Group for database ports
apiVersion: ec2.aws.crossplane.io/v1alpha1
kind: SecurityGroup
metadata:
  name: db-limiter-sg
spec:
  forProvider:
    description: "Security group for eBPF rate limiter"
    ingress:
    - fromPort: 3306
      toPort: 3306
      protocol: tcp
      cidrBlocks: ["10.0.0.0/8"]
    - fromPort: 6379
      toPort: 6379
      protocol: tcp
      cidrBlocks: ["10.0.0.0/8"]
    tags:
      Name: "db-limiter-sg"
```

### Google GKE

```yaml
# Node pool with required features
apiVersion: container.cnrm.cloud.google.com/v1beta1
kind: ContainerNodePool
metadata:
  name: ebpf-enabled-pool
spec:
  location: us-central1
  cluster: my-cluster
  nodeConfig:
    machineType: n2-standard-4
    bootDiskType: pd-ssd
    bootDiskSizeGb: 100
    # Enable required features
    linuxNodeConfig:
      sysctls:
        net.core.bpf_jit_enable: "1"
```

### Azure AKS

```bash
# Create cluster with eBPF support
az aks create \
  --resource-group myResourceGroup \
  --name myAKSCluster \
  --node-count 3 \
  --enable-addons monitoring \
  --network-plugin azure \
  --network-policy calico \
  --kubernetes-version 1.25.0
```

## Production Considerations

### Resource Planning

```yaml
# Resource limits based on environment size
resources:
  small:  # < 1000 connections
    requests:
      memory: 128Mi
      cpu: 100m
    limits:
      memory: 256Mi
      cpu: 200m
      
  medium: # 1000-10000 connections
    requests:
      memory: 256Mi
      cpu: 200m
    limits:
      memory: 512Mi
      cpu: 500m
      
  large:  # > 10000 connections
    requests:
      memory: 512Mi
      cpu: 500m
    limits:
      memory: 1Gi
      cpu: 1
```

### High Availability

```yaml
# Pod disruption budget
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: ebpf-ratelimit-pdb
spec:
  minAvailable: 2
  selector:
    matchLabels:
      app: ebpf-ratelimit

---
# Anti-affinity rules
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      affinity:
        podAntiAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
          - weight: 100
            podAffinityTerm:
              labelSelector:
                matchExpressions:
                - key: app
                  operator: In
                  values:
                  - ebpf-ratelimit
              topologyKey: kubernetes.io/hostname
```

### Security Hardening

```yaml
# Network policy
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: ebpf-ratelimit-netpol
spec:
  podSelector:
    matchLabels:
      app: ebpf-ratelimit
  policyTypes:
  - Ingress
  - Egress
  ingress:
  - from:
    - namespaceSelector:
        matchLabels:
          name: monitoring
    ports:
    - protocol: TCP
      port: 8080
  egress:
  - to: []
    ports:
    - protocol: TCP
      port: 53
    - protocol: UDP
      port: 53
```

### Backup and Recovery

```bash
# Backup eBPF maps
sudo bpftool map dump name db_limiter_connections > backup.json

# Backup configuration
kubectl get configmap ebpf-ratelimit-config -o yaml > config-backup.yaml
```

## Monitoring and Alerting

### Prometheus Rules

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: ebpf-ratelimit-rules
spec:
  groups:
  - name: ebpf-ratelimit
    rules:
    - alert: HighConnectionRejectionRate
      expr: rate(database_limiter_rejected_connections_total[5m]) > 10
      for: 2m
      labels:
        severity: warning
      annotations:
        summary: "High connection rejection rate"
        description: "Rate limiter is rejecting {{ $value }} connections/sec"
        
    - alert: HighResourceUsage
      expr: database_limiter_cpu_usage_percent > 90
      for: 5m
      labels:
        severity: critical
      annotations:
        summary: "High CPU usage"
        description: "CPU usage is {{ $value }}%"
```

### Grafana Dashboard

```json
{
  "dashboard": {
    "title": "eBPF Database Rate Limiter",
    "panels": [
      {
        "title": "Active Connections",
        "targets": [
          {
            "expr": "database_limiter_active_connections",
            "legendFormat": "{{ database_type }}"
          }
        ]
      },
      {
        "title": "Connection Rate",
        "targets": [
          {
            "expr": "rate(database_limiter_total_connections[5m])",
            "legendFormat": "{{ status }}"
          }
        ]
      }
    ]
  }
}
```

## Troubleshooting

### Common Issues

#### eBPF Programs Not Loading

```bash
# Check kernel support
uname -r
grep CONFIG_BPF /boot/config-$(uname -r)

# Check filesystem
mount | grep bpf
sudo mount -t bpf bpf /sys/fs/bpf

# Check permissions
sudo setcap cap_sys_admin,cap_net_admin,cap_bpf+ep /usr/local/bin/db-limiter
```

#### High Memory Usage

```bash
# Check eBPF map sizes
sudo bpftool map list | grep db_limiter
sudo bpftool map show name db_limiter_connections

# Monitor memory
kubectl top pod ebpf-ratelimit-xyz
```

#### Performance Issues

```bash
# Enable debug logging
kubectl set env daemonset/ebpf-ratelimit LOG_LEVEL=debug

# Check CPU usage
kubectl top node
top -p $(pgrep db-limiter)
```

### Log Analysis

```bash
# View logs
kubectl logs -f daemonset/ebpf-ratelimit

# Search for errors
kubectl logs daemonset/ebpf-ratelimit | grep -i error

# Export logs for analysis
kubectl logs --since=1h daemonset/ebpf-ratelimit > logs.txt
```

### Health Checks

```bash
# API health check
curl -f http://localhost:8080/health

# Detailed status
curl http://localhost:8080/stats | jq '.'

# eBPF program status
sudo bpftool prog list | grep db_limiter
```