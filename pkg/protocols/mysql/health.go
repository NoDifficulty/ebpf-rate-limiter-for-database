package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"sync"
	"time"

	_ "github.com/go-sql-driver/mysql" // MySQL driver
)

// HealthChecker monitors the health of MySQL cluster nodes
type HealthChecker struct {
	// Core components
	clusterManager *ClusterManager
	config         *ClusterConfig
	
	// Health check connections
	connections map[string]*sql.DB
	connMu      sync.RWMutex
	
	// Health check state
	checkInterval time.Duration
	checkTimeout  time.Duration
	
	// Context for shutdown
	ctx    context.Context
	cancel context.CancelFunc
	
	// Synchronization
	started bool
	mu      sync.Mutex
	
	// Health check queries
	queries *HealthQueries
}

// HealthQueries contains various health check queries
type HealthQueries struct {
	Ping                string
	BasicSelect         string
	ReplicationStatus   string
	SlaveStatus         string
	ProcessList         string
	Variables           string
	ServerInfo          string
	DatabaseSize        string
	ConnectionCount     string
	ReplicationLag      string
}

// HealthCheckResult represents the result of a health check
type HealthCheckResult struct {
	NodeID         string            `json:"node_id"`
	IsHealthy      bool              `json:"is_healthy"`
	Latency        time.Duration     `json:"latency"`
	Error          error             `json:"error,omitempty"`
	ServerInfo     *ServerInfo       `json:"server_info,omitempty"`
	ReplicationInfo *ReplicationInfo `json:"replication_info,omitempty"`
	Metrics        *HealthMetrics    `json:"metrics,omitempty"`
	Timestamp      time.Time         `json:"timestamp"`
}

// ServerInfo contains MySQL server information
type ServerInfo struct {
	Version           string            `json:"version"`
	VersionComment    string            `json:"version_comment"`
	ServerID          string            `json:"server_id"`
	Port              int               `json:"port"`
	Socket            string            `json:"socket"`
	Uptime            int64             `json:"uptime"`
	MaxConnections    int               `json:"max_connections"`
	ThreadsConnected  int               `json:"threads_connected"`
	ThreadsRunning    int               `json:"threads_running"`
	QueriesPerSecond  float64           `json:"queries_per_second"`
	SlowQueries       int64             `json:"slow_queries"`
	Variables         map[string]string `json:"variables,omitempty"`
}

// ReplicationInfo contains MySQL replication information
type ReplicationInfo struct {
	IsMaster           bool          `json:"is_master"`
	IsSlave            bool          `json:"is_slave"`
	MasterHost         string        `json:"master_host,omitempty"`
	MasterPort         int           `json:"master_port,omitempty"`
	SlaveIORunning     bool          `json:"slave_io_running"`
	SlaveSQLRunning    bool          `json:"slave_sql_running"`
	SecondsBehindMaster *int         `json:"seconds_behind_master,omitempty"`
	ReplicationLag     time.Duration `json:"replication_lag"`
	MasterLogFile      string        `json:"master_log_file,omitempty"`
	ReadMasterLogPos   int64         `json:"read_master_log_pos,omitempty"`
	RelayLogFile       string        `json:"relay_log_file,omitempty"`
	RelayLogPos        int64         `json:"relay_log_pos,omitempty"`
	LastError          string        `json:"last_error,omitempty"`
}

// HealthMetrics contains health-related metrics
type HealthMetrics struct {
	ConnectionsUsed     int     `json:"connections_used"`
	ConnectionsMax      int     `json:"connections_max"`
	ConnectionsPercent  float64 `json:"connections_percent"`
	QueriesPerSecond    float64 `json:"queries_per_second"`
	SlowQueries         int64   `json:"slow_queries"`
	AbortedConnections  int64   `json:"aborted_connections"`
	AbortedClients      int64   `json:"aborted_clients"`
	TableLocksWaited    int64   `json:"table_locks_waited"`
	ThreadsCached       int     `json:"threads_cached"`
	ThreadsCreated      int64   `json:"threads_created"`
	OpenTables          int     `json:"open_tables"`
	OpenFiles           int     `json:"open_files"`
	SelectScan          int64   `json:"select_scan"`
	SelectFullJoin      int64   `json:"select_full_join"`
	SortMergePasses     int64   `json:"sort_merge_passes"`
	CreatedTmpTables    int64   `json:"created_tmp_tables"`
	CreatedTmpDiskTables int64  `json:"created_tmp_disk_tables"`
}

// NewHealthChecker creates a new health checker
func NewHealthChecker(clusterManager *ClusterManager, config *ClusterConfig) *HealthChecker {
	ctx, cancel := context.WithCancel(context.Background())

	return &HealthChecker{
		clusterManager: clusterManager,
		config:         config,
		connections:    make(map[string]*sql.DB),
		checkInterval:  config.HealthCheckInterval,
		checkTimeout:   config.HealthCheckTimeout,
		ctx:            ctx,
		cancel:         cancel,
		queries:        defaultHealthQueries(),
	}
}

// defaultHealthQueries returns default health check queries
func defaultHealthQueries() *HealthQueries {
	return &HealthQueries{
		Ping:              "SELECT 1",
		BasicSelect:       "SELECT NOW()",
		ReplicationStatus: "SHOW MASTER STATUS",
		SlaveStatus:       "SHOW SLAVE STATUS",
		ProcessList:       "SHOW PROCESSLIST",
		Variables:         "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('version', 'version_comment', 'server_id', 'port', 'socket', 'max_connections')",
		ServerInfo:        "SHOW GLOBAL STATUS WHERE Variable_name IN ('Uptime', 'Threads_connected', 'Threads_running', 'Questions', 'Slow_queries', 'Aborted_connects', 'Aborted_clients')",
		DatabaseSize:      "SELECT SUM(data_length + index_length) AS size FROM information_schema.tables",
		ConnectionCount:   "SELECT COUNT(*) FROM information_schema.processlist",
		ReplicationLag:    "SELECT UNIX_TIMESTAMP() - UNIX_TIMESTAMP(ts) AS lag FROM heartbeat.heartbeat WHERE server_id = @@server_id ORDER BY ts DESC LIMIT 1",
	}
}

// Start starts the health checker
func (hc *HealthChecker) Start(ctx context.Context) error {
	hc.mu.Lock()
	defer hc.mu.Unlock()

	if hc.started {
		return fmt.Errorf("health checker already started")
	}

	// Initialize connections to all nodes
	if err := hc.initializeConnections(); err != nil {
		return fmt.Errorf("failed to initialize connections: %w", err)
	}

	// Start health check loop
	go hc.healthCheckLoop()

	hc.started = true
	return nil
}

// Stop stops the health checker
func (hc *HealthChecker) Stop() error {
	hc.mu.Lock()
	defer hc.mu.Unlock()

	if !hc.started {
		return nil
	}

	hc.cancel()

	// Close all connections
	hc.connMu.Lock()
	for nodeID, conn := range hc.connections {
		if err := conn.Close(); err != nil {
			fmt.Printf("Error closing connection to node %s: %v\n", nodeID, err)
		}
	}
	hc.connections = make(map[string]*sql.DB)
	hc.connMu.Unlock()

	hc.started = false
	return nil
}

// initializeConnections initializes health check connections to all nodes
func (hc *HealthChecker) initializeConnections() error {
	hc.connMu.Lock()
	defer hc.connMu.Unlock()

	for _, nodeConfig := range hc.config.Nodes {
		if !nodeConfig.Enabled {
			continue
		}

		nodeID := fmt.Sprintf("%s:%d", nodeConfig.Host, nodeConfig.Port)
		
		// Build connection string
		dsn := hc.buildDSN(&nodeConfig)
		
		// Create connection
		db, err := sql.Open("mysql", dsn)
		if err != nil {
			fmt.Printf("Failed to create connection to node %s: %v\n", nodeID, err)
			continue
		}

		// Configure connection pool
		db.SetMaxOpenConns(5)
		db.SetMaxIdleConns(2)
		db.SetConnMaxLifetime(5 * time.Minute)

		hc.connections[nodeID] = db
	}

	return nil
}

// buildDSN builds a MySQL Data Source Name
func (hc *HealthChecker) buildDSN(config *NodeConfig) string {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/",
		config.Username, config.Password, config.Host, config.Port)

	if config.Database != "" {
		dsn += config.Database
	}

	dsn += "?timeout=10s&readTimeout=30s&writeTimeout=30s&parseTime=true"

	if config.SSLConfig != nil && config.SSLConfig.Enabled {
		if config.SSLConfig.InsecureSkipVerify {
			dsn += "&tls=skip-verify"
		} else {
			dsn += "&tls=true"
		}
	}

	return dsn
}

// healthCheckLoop runs the health check loop
func (hc *HealthChecker) healthCheckLoop() {
	ticker := time.NewTicker(hc.checkInterval)
	defer ticker.Stop()

	// Perform initial health check
	hc.performHealthChecks()

	for {
		select {
		case <-hc.ctx.Done():
			return
		case <-ticker.C:
			hc.performHealthChecks()
		}
	}
}

// performHealthChecks performs health checks on all nodes
func (hc *HealthChecker) performHealthChecks() {
	hc.connMu.RLock()
	connections := make(map[string]*sql.DB)
	for nodeID, conn := range hc.connections {
		connections[nodeID] = conn
	}
	hc.connMu.RUnlock()

	// Perform health checks concurrently
	var wg sync.WaitGroup
	for nodeID, conn := range connections {
		wg.Add(1)
		go func(nodeID string, conn *sql.DB) {
			defer wg.Done()
			hc.checkNodeHealth(nodeID, conn)
		}(nodeID, conn)
	}

	wg.Wait()
}

// checkNodeHealth performs a health check on a single node
func (hc *HealthChecker) checkNodeHealth(nodeID string, conn *sql.DB) {
	startTime := time.Now()
	
	result := &HealthCheckResult{
		NodeID:    nodeID,
		Timestamp: startTime,
	}

	// Create context with timeout
	ctx, cancel := context.WithTimeout(hc.ctx, hc.checkTimeout)
	defer cancel()

	// Perform basic connectivity check
	if err := hc.pingCheck(ctx, conn); err != nil {
		result.IsHealthy = false
		result.Error = err
		result.Latency = time.Since(startTime)
		hc.reportHealthResult(result)
		return
	}

	// Get server information
	serverInfo, err := hc.getServerInfo(ctx, conn)
	if err != nil {
		result.IsHealthy = false
		result.Error = fmt.Errorf("failed to get server info: %w", err)
		result.Latency = time.Since(startTime)
		hc.reportHealthResult(result)
		return
	}
	result.ServerInfo = serverInfo

	// Get replication information
	replicationInfo, err := hc.getReplicationInfo(ctx, conn)
	if err != nil {
		// Replication info is optional, don't fail health check
		fmt.Printf("Warning: failed to get replication info for node %s: %v\n", nodeID, err)
	} else {
		result.ReplicationInfo = replicationInfo
	}

	// Get health metrics
	metrics, err := hc.getHealthMetrics(ctx, conn)
	if err != nil {
		// Metrics are optional, don't fail health check
		fmt.Printf("Warning: failed to get health metrics for node %s: %v\n", nodeID, err)
	} else {
		result.Metrics = metrics
	}

	// Check if node is healthy based on various criteria
	result.IsHealthy = hc.evaluateNodeHealth(result)
	result.Latency = time.Since(startTime)

	hc.reportHealthResult(result)
}

// pingCheck performs a basic ping check
func (hc *HealthChecker) pingCheck(ctx context.Context, conn *sql.DB) error {
	var result int
	err := conn.QueryRowContext(ctx, hc.queries.Ping).Scan(&result)
	if err != nil {
		return fmt.Errorf("ping failed: %w", err)
	}
	
	if result != 1 {
		return fmt.Errorf("unexpected ping result: %d", result)
	}
	
	return nil
}

// getServerInfo retrieves server information
func (hc *HealthChecker) getServerInfo(ctx context.Context, conn *sql.DB) (*ServerInfo, error) {
	info := &ServerInfo{
		Variables: make(map[string]string),
	}

	// Get variables
	rows, err := conn.QueryContext(ctx, hc.queries.Variables)
	if err != nil {
		return nil, fmt.Errorf("failed to query variables: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			continue
		}
		info.Variables[name] = value
	}

	// Parse specific variables
	if version, exists := info.Variables["version"]; exists {
		info.Version = version
	}
	if comment, exists := info.Variables["version_comment"]; exists {
		info.VersionComment = comment
	}
	if serverID, exists := info.Variables["server_id"]; exists {
		info.ServerID = serverID
	}

	// Get status information
	statusRows, err := conn.QueryContext(ctx, hc.queries.ServerInfo)
	if err != nil {
		return nil, fmt.Errorf("failed to query server status: %w", err)
	}
	defer statusRows.Close()

	statusVars := make(map[string]string)
	for statusRows.Next() {
		var name, value string
		if err := statusRows.Scan(&name, &value); err != nil {
			continue
		}
		statusVars[name] = value
	}

	// Parse status variables
	if uptime, exists := statusVars["Uptime"]; exists {
		fmt.Sscanf(uptime, "%d", &info.Uptime)
	}
	if threadsConnected, exists := statusVars["Threads_connected"]; exists {
		fmt.Sscanf(threadsConnected, "%d", &info.ThreadsConnected)
	}
	if threadsRunning, exists := statusVars["Threads_running"]; exists {
		fmt.Sscanf(threadsRunning, "%d", &info.ThreadsRunning)
	}
	if slowQueries, exists := statusVars["Slow_queries"]; exists {
		fmt.Sscanf(slowQueries, "%d", &info.SlowQueries)
	}

	return info, nil
}

// getReplicationInfo retrieves replication information
func (hc *HealthChecker) getReplicationInfo(ctx context.Context, conn *sql.DB) (*ReplicationInfo, error) {
	info := &ReplicationInfo{}

	// Check if this is a master
	masterRows, err := conn.QueryContext(ctx, hc.queries.ReplicationStatus)
	if err == nil {
		defer masterRows.Close()
		if masterRows.Next() {
			info.IsMaster = true
			var file string
			var position int64
			var binlogDoDB, binlogIgnoreDB sql.NullString
			
			err = masterRows.Scan(&file, &position, &binlogDoDB, &binlogIgnoreDB)
			if err == nil {
				info.MasterLogFile = file
				info.ReadMasterLogPos = position
			}
		}
	}

	// Check if this is a slave
	slaveRows, err := conn.QueryContext(ctx, hc.queries.SlaveStatus)
	if err == nil {
		defer slaveRows.Close()
		if slaveRows.Next() {
			info.IsSlave = true
			
			// SHOW SLAVE STATUS returns many columns, we'll scan the most important ones
			var slaveIOState, masterHost, masterUser, masterPort sql.NullString
			var connectRetry sql.NullInt64
			var masterLogFile, readMasterLogPos, relayLogFile, relayLogPos sql.NullString
			var relayMasterLogFile, slaveIORunning, slaveSQLRunning sql.NullString
			var replicateDoDB, replicateIgnoreDB, replicateDoTable, replicateIgnoreTable sql.NullString
			var replicateWildDoTable, replicateWildIgnoreTable, lastErrno sql.NullString
			var lastError, skipCounter, execMasterLogPos, relayLogSpace sql.NullString
			var untilCondition, untilLogFile, untilLogPos, masterSSLAllowed sql.NullString
			var masterSSLCAFile, masterSSLCAPath, masterSSLCert, masterSSLCipher sql.NullString
			var masterSSLKey, secondsBehindMaster sql.NullString
			
			err = slaveRows.Scan(
				&slaveIOState, &masterHost, &masterUser, &masterPort, &connectRetry,
				&masterLogFile, &readMasterLogPos, &relayLogFile, &relayLogPos,
				&relayMasterLogFile, &slaveIORunning, &slaveSQLRunning,
				&replicateDoDB, &replicateIgnoreDB, &replicateDoTable, &replicateIgnoreTable,
				&replicateWildDoTable, &replicateWildIgnoreTable, &lastErrno, &lastError,
				&skipCounter, &execMasterLogPos, &relayLogSpace, &untilCondition,
				&untilLogFile, &untilLogPos, &masterSSLAllowed, &masterSSLCAFile,
				&masterSSLCAPath, &masterSSLCert, &masterSSLCipher, &masterSSLKey,
				&secondsBehindMaster,
			)
			
			if err == nil {
				if masterHost.Valid {
					info.MasterHost = masterHost.String
				}
				if masterPort.Valid {
					fmt.Sscanf(masterPort.String, "%d", &info.MasterPort)
				}
				if slaveIORunning.Valid {
					info.SlaveIORunning = slaveIORunning.String == "Yes"
				}
				if slaveSQLRunning.Valid {
					info.SlaveSQLRunning = slaveSQLRunning.String == "Yes"
				}
				if secondsBehindMaster.Valid && secondsBehindMaster.String != "" {
					var seconds int
					if fmt.Sscanf(secondsBehindMaster.String, "%d", &seconds) == 1 {
						info.SecondsBehindMaster = &seconds
						info.ReplicationLag = time.Duration(seconds) * time.Second
					}
				}
				if lastError.Valid {
					info.LastError = lastError.String
				}
				if masterLogFile.Valid {
					info.MasterLogFile = masterLogFile.String
				}
				if readMasterLogPos.Valid {
					fmt.Sscanf(readMasterLogPos.String, "%d", &info.ReadMasterLogPos)
				}
				if relayLogFile.Valid {
					info.RelayLogFile = relayLogFile.String
				}
				if relayLogPos.Valid {
					fmt.Sscanf(relayLogPos.String, "%d", &info.RelayLogPos)
				}
			}
		}
	}

	return info, nil
}

// getHealthMetrics retrieves health metrics
func (hc *HealthChecker) getHealthMetrics(ctx context.Context, conn *sql.DB) (*HealthMetrics, error) {
	metrics := &HealthMetrics{}

	// Get connection count
	var connectionCount int
	err := conn.QueryRowContext(ctx, hc.queries.ConnectionCount).Scan(&connectionCount)
	if err == nil {
		metrics.ConnectionsUsed = connectionCount
	}

	// Get various status variables
	statusQuery := `
		SHOW GLOBAL STATUS WHERE Variable_name IN (
			'Max_used_connections', 'Aborted_connects', 'Aborted_clients',
			'Table_locks_waited', 'Threads_cached', 'Threads_created',
			'Open_tables', 'Open_files', 'Select_scan', 'Select_full_join',
			'Sort_merge_passes', 'Created_tmp_tables', 'Created_tmp_disk_tables',
			'Questions'
		)
	`
	
	rows, err := conn.QueryContext(ctx, statusQuery)
	if err != nil {
		return metrics, fmt.Errorf("failed to query status variables: %w", err)
	}
	defer rows.Close()

	statusVars := make(map[string]string)
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			continue
		}
		statusVars[name] = value
	}

	// Parse status variables
	if abortedConnects, exists := statusVars["Aborted_connects"]; exists {
		fmt.Sscanf(abortedConnects, "%d", &metrics.AbortedConnections)
	}
	if abortedClients, exists := statusVars["Aborted_clients"]; exists {
		fmt.Sscanf(abortedClients, "%d", &metrics.AbortedClients)
	}
	if tableLocksWaited, exists := statusVars["Table_locks_waited"]; exists {
		fmt.Sscanf(tableLocksWaited, "%d", &metrics.TableLocksWaited)
	}
	if threadsCached, exists := statusVars["Threads_cached"]; exists {
		fmt.Sscanf(threadsCached, "%d", &metrics.ThreadsCached)
	}
	if threadsCreated, exists := statusVars["Threads_created"]; exists {
		fmt.Sscanf(threadsCreated, "%d", &metrics.ThreadsCreated)
	}
	if openTables, exists := statusVars["Open_tables"]; exists {
		fmt.Sscanf(openTables, "%d", &metrics.OpenTables)
	}
	if openFiles, exists := statusVars["Open_files"]; exists {
		fmt.Sscanf(openFiles, "%d", &metrics.OpenFiles)
	}
	if selectScan, exists := statusVars["Select_scan"]; exists {
		fmt.Sscanf(selectScan, "%d", &metrics.SelectScan)
	}
	if selectFullJoin, exists := statusVars["Select_full_join"]; exists {
		fmt.Sscanf(selectFullJoin, "%d", &metrics.SelectFullJoin)
	}
	if sortMergePasses, exists := statusVars["Sort_merge_passes"]; exists {
		fmt.Sscanf(sortMergePasses, "%d", &metrics.SortMergePasses)
	}
	if createdTmpTables, exists := statusVars["Created_tmp_tables"]; exists {
		fmt.Sscanf(createdTmpTables, "%d", &metrics.CreatedTmpTables)
	}
	if createdTmpDiskTables, exists := statusVars["Created_tmp_disk_tables"]; exists {
		fmt.Sscanf(createdTmpDiskTables, "%d", &metrics.CreatedTmpDiskTables)
	}

	return metrics, nil
}

// evaluateNodeHealth evaluates if a node is healthy based on various criteria
func (hc *HealthChecker) evaluateNodeHealth(result *HealthCheckResult) bool {
	// Basic connectivity check
	if result.Error != nil {
		return false
	}

	// Check replication health for slaves
	if result.ReplicationInfo != nil && result.ReplicationInfo.IsSlave {
		if !result.ReplicationInfo.SlaveIORunning || !result.ReplicationInfo.SlaveSQLRunning {
			return false
		}
		
		// Check replication lag
		if result.ReplicationInfo.ReplicationLag > hc.config.ReplicationLagThreshold {
			return false
		}
		
		// Check for replication errors
		if result.ReplicationInfo.LastError != "" {
			return false
		}
	}

	// Check connection usage
	if result.Metrics != nil && result.Metrics.ConnectionsMax > 0 {
		connectionPercent := float64(result.Metrics.ConnectionsUsed) / float64(result.Metrics.ConnectionsMax)
		if connectionPercent > 0.95 { // 95% connection usage threshold
			return false
		}
	}

	// Check latency
	if result.Latency > hc.checkTimeout {
		return false
	}

	return true
}

// reportHealthResult reports health check result to cluster manager
func (hc *HealthChecker) reportHealthResult(result *HealthCheckResult) {
	var status NodeStatus
	if result.IsHealthy {
		status = NodeStatusOnline
	} else {
		status = NodeStatusOffline
	}

	// Update cluster manager
	hc.clusterManager.UpdateNodeHealth(result.NodeID, status, result.Latency, result.Error)

	// Update node information with detailed health data
	if node, exists := hc.clusterManager.GetNodeByID(result.NodeID); exists {
		hc.updateNodeWithHealthResult(node, result)
	}
}

// updateNodeWithHealthResult updates node information with health check results
func (hc *HealthChecker) updateNodeWithHealthResult(node *NodeInfo, result *HealthCheckResult) {
	// Update server information
	if result.ServerInfo != nil {
		node.Version = result.ServerInfo.Version
		for k, v := range result.ServerInfo.Variables {
			if node.Variables == nil {
				node.Variables = make(map[string]string)
			}
			node.Variables[k] = v
		}
	}

	// Update replication lag
	if result.ReplicationInfo != nil {
		node.ReplicationLag = result.ReplicationInfo.ReplicationLag
	}
}

// GetNodeHealthStatus returns the current health status of all nodes
func (hc *HealthChecker) GetNodeHealthStatus() map[string]*HealthCheckResult {
	// This would typically be cached from the last health check
	// For now, return an empty map as this is a simplified implementation
	return make(map[string]*HealthCheckResult)
}

// IsNodeHealthy checks if a specific node is healthy
func (hc *HealthChecker) IsNodeHealthy(nodeID string) bool {
	if node, exists := hc.clusterManager.GetNodeByID(nodeID); exists {
		return node.IsHealthy
	}
	return false
}

// ForceHealthCheck forces an immediate health check on all nodes
func (hc *HealthChecker) ForceHealthCheck() {
	go hc.performHealthChecks()
}

// UpdateHealthCheckInterval updates the health check interval
func (hc *HealthChecker) UpdateHealthCheckInterval(interval time.Duration) {
	hc.checkInterval = interval
}

// UpdateHealthCheckTimeout updates the health check timeout
func (hc *HealthChecker) UpdateHealthCheckTimeout(timeout time.Duration) {
	hc.checkTimeout = timeout
}

// GetHealthCheckStats returns health check statistics
func (hc *HealthChecker) GetHealthCheckStats() map[string]interface{} {
	return map[string]interface{}{
		"check_interval": hc.checkInterval,
		"check_timeout":  hc.checkTimeout,
		"nodes_count":    len(hc.connections),
		"started":        hc.started,
	}
}