package mysql

import (
	"time"
)

// MySQLCommandType represents MySQL command types
type MySQLCommandType byte

// MySQL command constants
const (
	ComSleep MySQLCommandType = iota
	ComQuit
	ComInitDB
	ComQuery
	ComFieldList
	ComCreateDB
	ComDropDB
	ComRefresh
	ComShutdown
	ComStatistics
	ComProcessInfo
	ComConnect
	ComProcessKill
	ComDebug
	ComPing
	ComTime
	ComDelayedInsert
	ComChangeUser
	ComBinlogDump
	ComTableDump
	ComConnectOut
	ComRegisterSlave
	ComStmtPrepare
	ComStmtExecute
	ComStmtSendLongData
	ComStmtClose
	ComStmtReset
	ComSetOption
	ComStmtFetch
	ComDaemon
	ComBinlogDumpGtid
	ComResetConnection
)

// QueryType represents the type of SQL query
type QueryType int

const (
	QueryTypeUnknown QueryType = iota
	QueryTypeSelect
	QueryTypeInsert
	QueryTypeUpdate
	QueryTypeDelete
	QueryTypeCreate
	QueryTypeDrop
	QueryTypeAlter
	QueryTypeTruncate
	QueryTypeShow
	QueryTypeDescribe
	QueryTypeExplain
	QueryTypeUse
	QueryTypeSet
	QueryTypeBegin
	QueryTypeCommit
	QueryTypeRollback
	QueryTypeCall
	QueryTypeLoad
	QueryTypeReplace
	QueryTypeKill
	QueryTypePrepare
	QueryTypeExecute
)

// NodeRole represents the role of a MySQL node
type NodeRole string

const (
	NodeRoleMaster    NodeRole = "master"
	NodeRoleSlave     NodeRole = "slave"
	NodeRoleReadOnly  NodeRole = "read_only"
	NodeRoleProxy     NodeRole = "proxy"
	NodeRoleRouter    NodeRole = "router"
)

// NodeStatus represents the status of a MySQL node
type NodeStatus string

const (
	NodeStatusOnline     NodeStatus = "online"
	NodeStatusOffline    NodeStatus = "offline"
	NodeStatusSuspect    NodeStatus = "suspect"
	NodeStatusMaintenance NodeStatus = "maintenance"
	NodeStatusRecovering NodeStatus = "recovering"
)

// MySQLCommand represents a parsed MySQL command
type MySQLCommand struct {
	Type          MySQLCommandType `json:"type"`
	QueryType     QueryType        `json:"query_type"`
	Query         string           `json:"query,omitempty"`
	Database      string           `json:"database,omitempty"`
	Table         string           `json:"table,omitempty"`
	StatementID   uint32           `json:"statement_id,omitempty"`
	ConnectionID  uint32           `json:"connection_id,omitempty"`
	Timestamp     time.Time        `json:"timestamp"`
	EstimatedCost int              `json:"estimated_cost"`
}

// MySQLError represents a MySQL error response
type MySQLError struct {
	ErrorCode uint16 `json:"error_code"`
	SQLState  string `json:"sql_state"`
	Message   string `json:"message"`
}

// QueryInfo contains detailed information about a query
type QueryInfo struct {
	Type          QueryType `json:"type"`
	Query         string    `json:"query"`
	Database      string    `json:"database"`
	Table         string    `json:"table"`
	Tables        []string  `json:"tables"`
	EstimatedCost int       `json:"estimated_cost"`
	Timestamp     time.Time `json:"timestamp"`
}

// NodeConfig represents configuration for a MySQL node
type NodeConfig struct {
	Host           string            `json:"host"`
	Port           int               `json:"port"`
	Username       string            `json:"username,omitempty"`
	Password       string            `json:"password,omitempty"`
	Database       string            `json:"database,omitempty"`
	Role           NodeRole          `json:"role"`
	MaxConnections int               `json:"max_connections"`
	Priority       int               `json:"priority"`
	Weight         float64           `json:"weight"`
	Enabled        bool              `json:"enabled"`
	ReadOnly       bool              `json:"read_only"`
	Tags           map[string]string `json:"tags,omitempty"`
	SSLConfig      *SSLConfig        `json:"ssl_config,omitempty"`
}

// SSLConfig represents SSL configuration for MySQL connections
type SSLConfig struct {
	Enabled            bool   `json:"enabled"`
	CertFile           string `json:"cert_file,omitempty"`
	KeyFile            string `json:"key_file,omitempty"`
	CAFile             string `json:"ca_file,omitempty"`
	InsecureSkipVerify bool   `json:"insecure_skip_verify"`
}

// ClusterConfig represents MySQL cluster configuration
type ClusterConfig struct {
	Nodes                   []NodeConfig  `json:"nodes"`
	MaxTotalConnections     int           `json:"max_total_connections"`
	MaxConnPerNode          int           `json:"max_conn_per_node"`
	EnableClusterMode       bool          `json:"enable_cluster_mode"`
	HealthCheckInterval     time.Duration `json:"health_check_interval"`
	HealthCheckTimeout      time.Duration `json:"health_check_timeout"`
	MaxFailures             int           `json:"max_failures"`
	ConnectionPooling       bool          `json:"connection_pooling"`
	PoolSize                int           `json:"pool_size"`
	IdleTimeout             time.Duration `json:"idle_timeout"`
	ConnectTimeout          time.Duration `json:"connect_timeout"`
	ReadTimeout             time.Duration `json:"read_timeout"`
	WriteTimeout            time.Duration `json:"write_timeout"`
	RateLimitingEnabled     bool          `json:"rate_limiting_enabled"`
	DefaultRateLimit        int           `json:"default_rate_limit"`
	BurstLimit              int           `json:"burst_limit"`
	ReadWriteSplit          bool          `json:"read_write_split"`
	PreferLocalRead         bool          `json:"prefer_local_read"`
	AutoFailover            bool          `json:"auto_failover"`
	FailoverTimeout         time.Duration `json:"failover_timeout"`
	ReplicationLagThreshold time.Duration `json:"replication_lag_threshold"`
}

// LoadBalancingMode represents different load balancing strategies
type LoadBalancingMode string

const (
	LoadBalancingModeRoundRobin     LoadBalancingMode = "round_robin"
	LoadBalancingModeLeastConn      LoadBalancingMode = "least_conn"
	LoadBalancingModeWeighted       LoadBalancingMode = "weighted"
	LoadBalancingModeIPHash         LoadBalancingMode = "ip_hash"
	LoadBalancingModeAdaptive       LoadBalancingMode = "adaptive"
	LoadBalancingModeLatency        LoadBalancingMode = "latency"
)

// RoutingStrategy represents different routing strategies
type RoutingStrategy string

const (
	RoutingStrategyRoundRobin        RoutingStrategy = "round_robin"
	RoutingStrategyLeastConnections  RoutingStrategy = "least_connections"
	RoutingStrategyWeightedRoundRobin RoutingStrategy = "weighted_round_robin"
	RoutingStrategyReadWriteSplit    RoutingStrategy = "read_write_split"
	RoutingStrategyQueryType         RoutingStrategy = "query_type"
	RoutingStrategyDatabase          RoutingStrategy = "database"
	RoutingStrategyTable             RoutingStrategy = "table"
	RoutingStrategyClientAffinity    RoutingStrategy = "client_affinity"
	RoutingStrategyLatencyBased      RoutingStrategy = "latency_based"
)

// ReadPreference represents read preference settings
type ReadPreference string

const (
	ReadPreferenceMaster          ReadPreference = "master"
	ReadPreferenceSlave           ReadPreference = "slave"
	ReadPreferenceMasterPreferred ReadPreference = "master_preferred"
	ReadPreferenceSlavePreferred  ReadPreference = "slave_preferred"
	ReadPreferenceNearest         ReadPreference = "nearest"
)

// RoutingPolicy represents routing policy configuration
type RoutingPolicy struct {
	Strategy            RoutingStrategy   `json:"strategy"`
	LoadBalancing       LoadBalancingMode `json:"load_balancing"`
	ReadPreference      ReadPreference    `json:"read_preference"`
	EnableAffinity      bool              `json:"enable_affinity"`
	AffinityTimeout     time.Duration     `json:"affinity_timeout"`
	FailoverEnabled     bool              `json:"failover_enabled"`
	FailoverTimeout     time.Duration     `json:"failover_timeout"`
	MaxRetries          int               `json:"max_retries"`
	RetryDelay          time.Duration     `json:"retry_delay"`
	HealthCheckEnabled  bool              `json:"health_check_enabled"`
	CircuitBreaker      bool              `json:"circuit_breaker"`
	CircuitBreakerConfig *CircuitBreakerConfig `json:"circuit_breaker_config,omitempty"`
}

// CircuitBreakerConfig represents circuit breaker configuration
type CircuitBreakerConfig struct {
	FailureThreshold   int           `json:"failure_threshold"`
	RecoveryTimeout    time.Duration `json:"recovery_timeout"`
	HalfOpenRequests   int           `json:"half_open_requests"`
	SuccessThreshold   int           `json:"success_threshold"`
}

// DefaultRoutingPolicy returns the default routing policy
func DefaultRoutingPolicy() *RoutingPolicy {
	return &RoutingPolicy{
		Strategy:           RoutingStrategyReadWriteSplit,
		LoadBalancing:      LoadBalancingModeAdaptive,
		ReadPreference:     ReadPreferenceMasterPreferred,
		EnableAffinity:     true,
		AffinityTimeout:    30 * time.Minute,
		FailoverEnabled:    true,
		FailoverTimeout:    5 * time.Second,
		MaxRetries:         3,
		RetryDelay:         100 * time.Millisecond,
		HealthCheckEnabled: true,
		CircuitBreaker:     true,
		CircuitBreakerConfig: &CircuitBreakerConfig{
			FailureThreshold: 5,
			RecoveryTimeout:  30 * time.Second,
			HalfOpenRequests: 3,
			SuccessThreshold: 2,
		},
	}
}

// NodeInfo represents runtime information about a MySQL node
type NodeInfo struct {
	ID                string            `json:"id"`
	Config            *NodeConfig       `json:"config"`
	Status            NodeStatus        `json:"status"`
	LastSeen          time.Time         `json:"last_seen"`
	ActiveConnections int               `json:"active_connections"`
	TotalConnections  int64             `json:"total_connections"`
	FailureCount      int               `json:"failure_count"`
	LastFailure       time.Time         `json:"last_failure"`
	Latency           time.Duration     `json:"latency"`
	ReplicationLag    time.Duration     `json:"replication_lag,omitempty"`
	Version           string            `json:"version,omitempty"`
	Variables         map[string]string `json:"variables,omitempty"`
	IsHealthy         bool              `json:"is_healthy"`
}

// ClusterStats represents cluster-wide statistics
type ClusterStats struct {
	TotalNodes        int                    `json:"total_nodes"`
	HealthyNodes      int                    `json:"healthy_nodes"`
	MasterNodes       int                    `json:"master_nodes"`
	SlaveNodes        int                    `json:"slave_nodes"`
	TotalConnections  int                    `json:"total_connections"`
	TotalQueries      int64                  `json:"total_queries"`
	QueriesPerSecond  float64                `json:"queries_per_second"`
	AverageLatency    time.Duration          `json:"average_latency"`
	NodeStats         map[string]*NodeStats  `json:"node_stats"`
	LastUpdated       time.Time              `json:"last_updated"`
}

// NodeStats represents statistics for a single node
type NodeStats struct {
	NodeID            string        `json:"node_id"`
	Role              NodeRole      `json:"role"`
	Status            NodeStatus    `json:"status"`
	ActiveConnections int           `json:"active_connections"`
	MaxConnections    int           `json:"max_connections"`
	TotalQueries      int64         `json:"total_queries"`
	QueriesPerSecond  float64       `json:"queries_per_second"`
	Latency           time.Duration `json:"latency"`
	ReplicationLag    time.Duration `json:"replication_lag,omitempty"`
	ErrorCount        int64         `json:"error_count"`
	LastError         time.Time     `json:"last_error,omitempty"`
	IsHealthy         bool          `json:"is_healthy"`
	Load              float64       `json:"load"`
	CPUUsage          float64       `json:"cpu_usage,omitempty"`
	MemoryUsage       float64       `json:"memory_usage,omitempty"`
}

// ConnectionAffinity represents client connection affinity
type ConnectionAffinity struct {
	ClientIP      string    `json:"client_ip"`
	PreferredNode string    `json:"preferred_node"`
	CreatedAt     time.Time `json:"created_at"`
	LastUsed      time.Time `json:"last_used"`
	UseCount      int64     `json:"use_count"`
	Sticky        bool      `json:"sticky"`
}

// RoutingDecision represents a routing decision result
type RoutingDecision struct {
	TargetNode   string        `json:"target_node"`
	Strategy     string        `json:"strategy"`
	Reason       string        `json:"reason"`
	Confidence   float64       `json:"confidence"`
	Latency      time.Duration `json:"latency"`
	Retries      int           `json:"retries"`
	Failover     bool          `json:"failover"`
	QueryInfo    *QueryInfo    `json:"query_info,omitempty"`
}

// RateLimitConfig represents rate limiting configuration for MySQL
type RateLimitConfig struct {
	// Global limits
	GlobalConnectionLimit    int           `json:"global_connection_limit"`
	GlobalQueryLimit         int           `json:"global_query_limit"`
	
	// Per-client limits
	PerClientConnectionLimit int           `json:"per_client_connection_limit"`
	PerClientQueryLimit      int           `json:"per_client_query_limit"`
	
	// Per-node limits
	PerNodeConnectionLimit   int           `json:"per_node_connection_limit"`
	PerNodeQueryLimit        int           `json:"per_node_query_limit"`
	
	// Query-specific limits
	SelectQueryLimit         int           `json:"select_query_limit"`
	InsertQueryLimit         int           `json:"insert_query_limit"`
	UpdateQueryLimit         int           `json:"update_query_limit"`
	DeleteQueryLimit         int           `json:"delete_query_limit"`
	DDLQueryLimit            int           `json:"ddl_query_limit"`
	AdminQueryLimit          int           `json:"admin_query_limit"`
	
	// Time windows
	ConnectionWindow         time.Duration `json:"connection_window"`
	QueryWindow              time.Duration `json:"query_window"`
	
	// Burst allowances
	ConnectionBurst          int           `json:"connection_burst"`
	QueryBurst               int           `json:"query_burst"`
	
	// Policy enforcement
	StrictEnforcement        bool          `json:"strict_enforcement"`
	GracePeriod             time.Duration `json:"grace_period"`
	
	// Advanced features
	AdaptiveRateLimiting     bool          `json:"adaptive_rate_limiting"`
	QualityOfService         bool          `json:"quality_of_service"`
	PriorityBased            bool          `json:"priority_based"`
	
	// Database and table-based limits
	DatabaseLimits           map[string]int `json:"database_limits"`
	TableLimits              map[string]int `json:"table_limits"`
	QueryPatternLimits       map[string]int `json:"query_pattern_limits"`
	
	// Cost-based limiting
	CostBasedLimiting        bool          `json:"cost_based_limiting"`
	MaxQueryCost             int           `json:"max_query_cost"`
	CostWindow               time.Duration `json:"cost_window"`
}

// DefaultRateLimitConfig returns default rate limiting configuration
func DefaultRateLimitConfig() *RateLimitConfig {
	return &RateLimitConfig{
		GlobalConnectionLimit:    10000,
		GlobalQueryLimit:         1000000,
		PerClientConnectionLimit: 100,
		PerClientQueryLimit:      10000,
		PerNodeConnectionLimit:   5000,
		PerNodeQueryLimit:        500000,
		SelectQueryLimit:         50000,
		InsertQueryLimit:         20000,
		UpdateQueryLimit:         15000,
		DeleteQueryLimit:         10000,
		DDLQueryLimit:            1000,
		AdminQueryLimit:          500,
		ConnectionWindow:         time.Minute,
		QueryWindow:              time.Second,
		ConnectionBurst:          50,
		QueryBurst:               1000,
		StrictEnforcement:        false,
		GracePeriod:             30 * time.Second,
		AdaptiveRateLimiting:    true,
		QualityOfService:        true,
		PriorityBased:           true,
		DatabaseLimits:          make(map[string]int),
		TableLimits:             make(map[string]int),
		QueryPatternLimits:      make(map[string]int),
		CostBasedLimiting:       true,
		MaxQueryCost:            1000,
		CostWindow:              time.Minute,
	}
}

// String methods for enums

func (ct MySQLCommandType) String() string {
	switch ct {
	case ComQuit:
		return "COM_QUIT"
	case ComInitDB:
		return "COM_INIT_DB"
	case ComQuery:
		return "COM_QUERY"
	case ComFieldList:
		return "COM_FIELD_LIST"
	case ComCreateDB:
		return "COM_CREATE_DB"
	case ComDropDB:
		return "COM_DROP_DB"
	case ComRefresh:
		return "COM_REFRESH"
	case ComShutdown:
		return "COM_SHUTDOWN"
	case ComStatistics:
		return "COM_STATISTICS"
	case ComProcessInfo:
		return "COM_PROCESS_INFO"
	case ComConnect:
		return "COM_CONNECT"
	case ComProcessKill:
		return "COM_PROCESS_KILL"
	case ComDebug:
		return "COM_DEBUG"
	case ComPing:
		return "COM_PING"
	case ComTime:
		return "COM_TIME"
	case ComDelayedInsert:
		return "COM_DELAYED_INSERT"
	case ComChangeUser:
		return "COM_CHANGE_USER"
	case ComBinlogDump:
		return "COM_BINLOG_DUMP"
	case ComTableDump:
		return "COM_TABLE_DUMP"
	case ComConnectOut:
		return "COM_CONNECT_OUT"
	case ComRegisterSlave:
		return "COM_REGISTER_SLAVE"
	case ComStmtPrepare:
		return "COM_STMT_PREPARE"
	case ComStmtExecute:
		return "COM_STMT_EXECUTE"
	case ComStmtSendLongData:
		return "COM_STMT_SEND_LONG_DATA"
	case ComStmtClose:
		return "COM_STMT_CLOSE"
	case ComStmtReset:
		return "COM_STMT_RESET"
	case ComSetOption:
		return "COM_SET_OPTION"
	case ComStmtFetch:
		return "COM_STMT_FETCH"
	default:
		return "UNKNOWN"
	}
}

func (qt QueryType) String() string {
	switch qt {
	case QueryTypeSelect:
		return "SELECT"
	case QueryTypeInsert:
		return "INSERT"
	case QueryTypeUpdate:
		return "UPDATE"
	case QueryTypeDelete:
		return "DELETE"
	case QueryTypeCreate:
		return "CREATE"
	case QueryTypeDrop:
		return "DROP"
	case QueryTypeAlter:
		return "ALTER"
	case QueryTypeTruncate:
		return "TRUNCATE"
	case QueryTypeShow:
		return "SHOW"
	case QueryTypeDescribe:
		return "DESCRIBE"
	case QueryTypeExplain:
		return "EXPLAIN"
	case QueryTypeUse:
		return "USE"
	case QueryTypeSet:
		return "SET"
	case QueryTypeBegin:
		return "BEGIN"
	case QueryTypeCommit:
		return "COMMIT"
	case QueryTypeRollback:
		return "ROLLBACK"
	case QueryTypeCall:
		return "CALL"
	case QueryTypeLoad:
		return "LOAD"
	case QueryTypeReplace:
		return "REPLACE"
	case QueryTypeKill:
		return "KILL"
	case QueryTypePrepare:
		return "PREPARE"
	case QueryTypeExecute:
		return "EXECUTE"
	default:
		return "UNKNOWN"
	}
}

// IsReadQuery returns true if the query type is read-only
func (qt QueryType) IsReadQuery() bool {
	switch qt {
	case QueryTypeSelect, QueryTypeShow, QueryTypeDescribe, QueryTypeExplain:
		return true
	default:
		return false
	}
}

// IsWriteQuery returns true if the query type modifies data
func (qt QueryType) IsWriteQuery() bool {
	switch qt {
	case QueryTypeInsert, QueryTypeUpdate, QueryTypeDelete, QueryTypeReplace:
		return true
	default:
		return false
	}
}

// IsDDLQuery returns true if the query type is DDL
func (qt QueryType) IsDDLQuery() bool {
	switch qt {
	case QueryTypeCreate, QueryTypeDrop, QueryTypeAlter, QueryTypeTruncate:
		return true
	default:
		return false
	}
}

// IsTransactionQuery returns true if the query type is transaction-related
func (qt QueryType) IsTransactionQuery() bool {
	switch qt {
	case QueryTypeBegin, QueryTypeCommit, QueryTypeRollback:
		return true
	default:
		return false
	}
}