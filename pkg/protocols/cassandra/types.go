package cassandra

import (
	"fmt"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// CassandraOpcode represents Cassandra protocol opcodes
type CassandraOpcode uint8

const (
	OpcodeError        CassandraOpcode = 0x00
	OpcodeStartup      CassandraOpcode = 0x01
	OpcodeReady        CassandraOpcode = 0x02
	OpcodeAuthenticate CassandraOpcode = 0x03
	OpcodeOptions      CassandraOpcode = 0x05
	OpcodeSupported    CassandraOpcode = 0x06
	OpcodeQuery        CassandraOpcode = 0x07
	OpcodeResult       CassandraOpcode = 0x08
	OpcodePrepare      CassandraOpcode = 0x09
	OpcodeExecute      CassandraOpcode = 0x0A
	OpcodeRegister     CassandraOpcode = 0x0B
	OpcodeEvent        CassandraOpcode = 0x0C
	OpcodeBatch        CassandraOpcode = 0x0D
	OpcodeAuthChallenge CassandraOpcode = 0x0E
	OpcodeAuthResponse CassandraOpcode = 0x0F
	OpcodeAuthSuccess  CassandraOpcode = 0x10
)

// QueryType represents different types of CQL queries
type QueryType int

const (
	QueryTypeUnknown                QueryType = iota
	QueryTypeSelect
	QueryTypeInsert
	QueryTypeUpdate
	QueryTypeDelete
	QueryTypeCreateKeyspace
	QueryTypeCreateTable
	QueryTypeCreateIndex
	QueryTypeCreateMaterializedView
	QueryTypeCreateType
	QueryTypeCreateFunction
	QueryTypeCreateAggregate
	QueryTypeDropKeyspace
	QueryTypeDropTable
	QueryTypeDropIndex
	QueryTypeDropMaterializedView
	QueryTypeDropType
	QueryTypeDropFunction
	QueryTypeDropAggregate
	QueryTypeAlterKeyspace
	QueryTypeAlterTable
	QueryTypeAlterType
	QueryTypeTruncate
	QueryTypeUse
	QueryTypeDescribe
	QueryTypeExplain
	QueryTypeBatch
	QueryTypeList
	QueryTypeGrant
	QueryTypeRevoke
	QueryTypeCreateRole
	QueryTypeDropRole
	QueryTypeAlterRole
)

// String returns the string representation of QueryType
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
	case QueryTypeCreateKeyspace:
		return "CREATE_KEYSPACE"
	case QueryTypeCreateTable:
		return "CREATE_TABLE"
	case QueryTypeCreateIndex:
		return "CREATE_INDEX"
	case QueryTypeCreateMaterializedView:
		return "CREATE_MATERIALIZED_VIEW"
	case QueryTypeCreateType:
		return "CREATE_TYPE"
	case QueryTypeCreateFunction:
		return "CREATE_FUNCTION"
	case QueryTypeCreateAggregate:
		return "CREATE_AGGREGATE"
	case QueryTypeDropKeyspace:
		return "DROP_KEYSPACE"
	case QueryTypeDropTable:
		return "DROP_TABLE"
	case QueryTypeDropIndex:
		return "DROP_INDEX"
	case QueryTypeDropMaterializedView:
		return "DROP_MATERIALIZED_VIEW"
	case QueryTypeDropType:
		return "DROP_TYPE"
	case QueryTypeDropFunction:
		return "DROP_FUNCTION"
	case QueryTypeDropAggregate:
		return "DROP_AGGREGATE"
	case QueryTypeAlterKeyspace:
		return "ALTER_KEYSPACE"
	case QueryTypeAlterTable:
		return "ALTER_TABLE"
	case QueryTypeAlterType:
		return "ALTER_TYPE"
	case QueryTypeTruncate:
		return "TRUNCATE"
	case QueryTypeUse:
		return "USE"
	case QueryTypeDescribe:
		return "DESCRIBE"
	case QueryTypeExplain:
		return "EXPLAIN"
	case QueryTypeBatch:
		return "BATCH"
	case QueryTypeList:
		return "LIST"
	case QueryTypeGrant:
		return "GRANT"
	case QueryTypeRevoke:
		return "REVOKE"
	case QueryTypeCreateRole:
		return "CREATE_ROLE"
	case QueryTypeDropRole:
		return "DROP_ROLE"
	case QueryTypeAlterRole:
		return "ALTER_ROLE"
	default:
		return "UNKNOWN"
	}
}

// IsReadQuery checks if the query type is a read operation
func (qt QueryType) IsReadQuery() bool {
	return qt == QueryTypeSelect || qt == QueryTypeDescribe || qt == QueryTypeExplain || qt == QueryTypeList
}

// IsWriteQuery checks if the query type is a write operation
func (qt QueryType) IsWriteQuery() bool {
	return qt == QueryTypeInsert || qt == QueryTypeUpdate || qt == QueryTypeDelete
}

// IsDDLQuery checks if the query type is a DDL operation
func (qt QueryType) IsDDLQuery() bool {
	switch qt {
	case QueryTypeCreateKeyspace, QueryTypeCreateTable, QueryTypeCreateIndex, QueryTypeCreateMaterializedView,
		 QueryTypeCreateType, QueryTypeCreateFunction, QueryTypeCreateAggregate,
		 QueryTypeDropKeyspace, QueryTypeDropTable, QueryTypeDropIndex, QueryTypeDropMaterializedView,
		 QueryTypeDropType, QueryTypeDropFunction, QueryTypeDropAggregate,
		 QueryTypeAlterKeyspace, QueryTypeAlterTable, QueryTypeAlterType, QueryTypeTruncate:
		return true
	default:
		return false
	}
}

// ConsistencyLevel represents Cassandra consistency levels
type ConsistencyLevel uint16

const (
	ConsistencyAny         ConsistencyLevel = 0x0000
	ConsistencyOne         ConsistencyLevel = 0x0001
	ConsistencyTwo         ConsistencyLevel = 0x0002
	ConsistencyThree       ConsistencyLevel = 0x0003
	ConsistencyQuorum      ConsistencyLevel = 0x0004
	ConsistencyAll         ConsistencyLevel = 0x0005
	ConsistencyLocalQuorum ConsistencyLevel = 0x0006
	ConsistencyEachQuorum  ConsistencyLevel = 0x0007
	ConsistencySerial      ConsistencyLevel = 0x0008
	ConsistencyLocalSerial ConsistencyLevel = 0x0009
	ConsistencyLocalOne    ConsistencyLevel = 0x000A
)

// String returns the string representation of ConsistencyLevel
func (cl ConsistencyLevel) String() string {
	switch cl {
	case ConsistencyAny:
		return "ANY"
	case ConsistencyOne:
		return "ONE"
	case ConsistencyTwo:
		return "TWO"
	case ConsistencyThree:
		return "THREE"
	case ConsistencyQuorum:
		return "QUORUM"
	case ConsistencyAll:
		return "ALL"
	case ConsistencyLocalQuorum:
		return "LOCAL_QUORUM"
	case ConsistencyEachQuorum:
		return "EACH_QUORUM"
	case ConsistencySerial:
		return "SERIAL"
	case ConsistencyLocalSerial:
		return "LOCAL_SERIAL"
	case ConsistencyLocalOne:
		return "LOCAL_ONE"
	default:
		return "UNKNOWN"
	}
}

// CassandraError represents Cassandra error codes
type CassandraError struct {
	ErrorCode int32
	Message   string
}

// Cassandra error codes
const (
	ErrorCodeServer         int32 = 0x0000
	ErrorCodeProtocol       int32 = 0x000A
	ErrorCodeAuthentication int32 = 0x0100
	ErrorCodeUnavailable    int32 = 0x1000
	ErrorCodeOverloaded     int32 = 0x1001
	ErrorCodeBootstrapping  int32 = 0x1002
	ErrorCodeTruncateError  int32 = 0x1003
	ErrorCodeWriteTimeout   int32 = 0x1100
	ErrorCodeReadTimeout    int32 = 0x1200
	ErrorCodeReadFailure    int32 = 0x1300
	ErrorCodeFunctionFailure int32 = 0x1400
	ErrorCodeWriteFailure   int32 = 0x1500
	ErrorCodeSyntax         int32 = 0x2000
	ErrorCodeUnauthorized   int32 = 0x2100
	ErrorCodeInvalid        int32 = 0x2200
	ErrorCodeConfig         int32 = 0x2300
	ErrorCodeAlreadyExists  int32 = 0x2400
	ErrorCodeUnprepared     int32 = 0x2500
)

// CassandraFrame represents a Cassandra protocol frame
type CassandraFrame struct {
	Version                byte
	Flags                  byte
	StreamID               uint16
	Opcode                 CassandraOpcode
	Length                 uint32
	Body                   []byte
	Timestamp              time.Time
	Query                  *CQLQuery
	ConsistencyLevel       ConsistencyLevel
	PreparedStatementID    [16]byte
	StartupOptions         map[string]string
}

// Implement interfaces.Command interface
func (cf *CassandraFrame) GetID() string {
	return generateFrameID(cf.StreamID, cf.Opcode)
}

func (cf *CassandraFrame) GetType() interfaces.CommandType {
	switch cf.Opcode {
	case OpcodeQuery, OpcodePrepare, OpcodeExecute, OpcodeBatch:
		return interfaces.CommandTypeQuery
	case OpcodeStartup:
		return interfaces.CommandTypeConnect
	case OpcodeOptions:
		return interfaces.CommandTypeInfo
	default:
		return interfaces.CommandTypeOther
	}
}

func (cf *CassandraFrame) GetQuery() string {
	if cf.Query != nil {
		return cf.Query.Statement
	}
	return ""
}

func (cf *CassandraFrame) GetDatabase() string {
	if cf.Query != nil {
		return cf.Query.Keyspace
	}
	return ""
}

func (cf *CassandraFrame) GetTable() string {
	if cf.Query != nil {
		return cf.Query.Table
	}
	return ""
}

func (cf *CassandraFrame) GetQueryType() interfaces.QueryType {
	if cf.Query != nil {
		return mapCassandraQueryType(cf.Query.Type)
	}
	return interfaces.QueryTypeUnknown
}

func (cf *CassandraFrame) GetTimestamp() time.Time {
	return cf.Timestamp
}

func (cf *CassandraFrame) GetSize() int {
	return int(cf.Length) + 9 // Header size + body size
}

// CQLQuery represents a parsed CQL query
type CQLQuery struct {
	Statement string
	Type      QueryType
	Keyspace  string
	Table     string
	Parameters []interface{}
}

// QueryInfo represents information extracted from a query
type QueryInfo struct {
	Type              QueryType
	Statement         string
	Keyspace          string
	Table             string
	EstimatedCost     int
	ConsistencyLevel  ConsistencyLevel
	Opcode            CassandraOpcode
	StreamID          uint16
	Timestamp         time.Time
}

// NodeRole represents the role of a Cassandra node
type NodeRole string

const (
	NodeRoleCoordinator NodeRole = "coordinator"
	NodeRoleSeed        NodeRole = "seed"
	NodeRoleNormal      NodeRole = "normal"
)

// String returns the string representation of NodeRole
func (nr NodeRole) String() string {
	return string(nr)
}

// TokenRange represents a token range in the Cassandra ring
type TokenRange struct {
	Start int64
	End   int64
}

// ClusterConfig represents Cassandra cluster configuration
type ClusterConfig struct {
	Nodes                    []NodeConfig      `json:"nodes"`
	MaxTotalConnections      int               `json:"max_total_connections"`
	MaxConnPerNode           int               `json:"max_conn_per_node"`
	EnableClusterMode        bool              `json:"enable_cluster_mode"`
	HealthCheckInterval      time.Duration     `json:"health_check_interval"`
	HealthCheckTimeout       time.Duration     `json:"health_check_timeout"`
	MaxFailures              int               `json:"max_failures"`
	ConnectionPooling        bool              `json:"connection_pooling"`
	PoolSize                 int               `json:"pool_size"`
	IdleTimeout              time.Duration     `json:"idle_timeout"`
	ConnectTimeout           time.Duration     `json:"connect_timeout"`
	ReadTimeout              time.Duration     `json:"read_timeout"`
	WriteTimeout             time.Duration     `json:"write_timeout"`
	RateLimitingEnabled      bool              `json:"rate_limiting_enabled"`
	DefaultRateLimit         int               `json:"default_rate_limit"`
	BurstLimit               int               `json:"burst_limit"`
	TokenAware               bool              `json:"token_aware"`
	PreferLocalReplicas      bool              `json:"prefer_local_replicas"`
	AutoFailover             bool              `json:"auto_failover"`
	FailoverTimeout          time.Duration     `json:"failover_timeout"`
	ConsistencyLevel         ConsistencyLevel  `json:"consistency_level"`
	ReplicationFactor        int               `json:"replication_factor"`
	Datacenter               string            `json:"datacenter"`
	LocalDatacenterOnly      bool              `json:"local_datacenter_only"`
	TokenRanges              []TokenRange      `json:"token_ranges"`
}

// NodeConfig represents configuration for a Cassandra node
type NodeConfig struct {
	Host               string            `json:"host"`
	Port               int               `json:"port"`
	Username           string            `json:"username"`
	Password           string            `json:"password"`
	Keyspace           string            `json:"keyspace"`
	Role               NodeRole          `json:"role"`
	MaxConnections     int               `json:"max_connections"`
	Priority           int               `json:"priority"`
	Weight             float64           `json:"weight"`
	Enabled            bool              `json:"enabled"`
	Tags               map[string]string `json:"tags"`
	Datacenter         string            `json:"datacenter"`
	Rack               string            `json:"rack"`
	Token              int64             `json:"token"`
	TokenRanges        []TokenRange      `json:"token_ranges"`
	IsCoordinator      bool              `json:"is_coordinator"`
	IsSeed             bool              `json:"is_seed"`
	HealthCheckEnabled bool              `json:"health_check_enabled"`
}

// GetNodeID returns a unique identifier for the node
func (nc *NodeConfig) GetNodeID() string {
	return formatNodeID(nc.Host, nc.Port)
}

// RoutingStrategy represents Cassandra routing strategies
type RoutingStrategy int

const (
	RoutingStrategyRoundRobin RoutingStrategy = iota
	RoutingStrategyTokenAware
	RoutingStrategyDatacenterAware
	RoutingStrategyRackAware
	RoutingStrategyLeastConnections
	RoutingStrategyWeightedRoundRobin
	RoutingStrategyConsistencyLevel
	RoutingStrategyQueryType
	RoutingStrategyKeyspace
	RoutingStrategyLatencyBased
)

// String returns the string representation of RoutingStrategy
func (rs RoutingStrategy) String() string {
	switch rs {
	case RoutingStrategyRoundRobin:
		return "round_robin"
	case RoutingStrategyTokenAware:
		return "token_aware"
	case RoutingStrategyDatacenterAware:
		return "datacenter_aware"
	case RoutingStrategyRackAware:
		return "rack_aware"
	case RoutingStrategyLeastConnections:
		return "least_connections"
	case RoutingStrategyWeightedRoundRobin:
		return "weighted_round_robin"
	case RoutingStrategyConsistencyLevel:
		return "consistency_level"
	case RoutingStrategyQueryType:
		return "query_type"
	case RoutingStrategyKeyspace:
		return "keyspace"
	case RoutingStrategyLatencyBased:
		return "latency_based"
	default:
		return "unknown"
	}
}

// LoadBalancingMode represents load balancing modes
type LoadBalancingMode int

const (
	LoadBalancingModeRoundRobin LoadBalancingMode = iota
	LoadBalancingModeLeastConnections
	LoadBalancingModeWeighted
	LoadBalancingModeAdaptive
	LoadBalancingModeTokenAware
)

// String returns the string representation of LoadBalancingMode
func (lbm LoadBalancingMode) String() string {
	switch lbm {
	case LoadBalancingModeRoundRobin:
		return "round_robin"
	case LoadBalancingModeLeastConnections:
		return "least_connections"
	case LoadBalancingModeWeighted:
		return "weighted"
	case LoadBalancingModeAdaptive:
		return "adaptive"
	case LoadBalancingModeTokenAware:
		return "token_aware"
	default:
		return "unknown"
	}
}

// RoutingPolicy represents Cassandra routing policy
type RoutingPolicy struct {
	Strategy                RoutingStrategy     `json:"strategy"`
	LoadBalancing           LoadBalancingMode   `json:"load_balancing"`
	TokenAware              bool                `json:"token_aware"`
	DatacenterAware         bool                `json:"datacenter_aware"`
	RackAware               bool                `json:"rack_aware"`
	LocalDatacenter         string              `json:"local_datacenter"`
	MaxRetries              int                 `json:"max_retries"`
	RetryDelay              time.Duration       `json:"retry_delay"`
	HealthCheckEnabled      bool                `json:"health_check_enabled"`
	CircuitBreaker          bool                `json:"circuit_breaker"`
	CircuitBreakerConfig    *CircuitBreakerConfig `json:"circuit_breaker_config"`
	FailoverEnabled         bool                `json:"failover_enabled"`
	FailoverTimeout         time.Duration       `json:"failover_timeout"`
	PreferLocalReplicas     bool                `json:"prefer_local_replicas"`
	ReplicaSelectionStrategy string             `json:"replica_selection_strategy"`
}

// CircuitBreakerConfig represents circuit breaker configuration
type CircuitBreakerConfig struct {
	FailureThreshold int           `json:"failure_threshold"`
	RecoveryTimeout  time.Duration `json:"recovery_timeout"`
	HalfOpenRequests int           `json:"half_open_requests"`
	SuccessThreshold int           `json:"success_threshold"`
}

// RateLimitConfig represents Cassandra rate limiting configuration
type RateLimitConfig struct {
	GlobalConnectionLimit    int                       `json:"global_connection_limit"`
	GlobalQueryLimit         int                       `json:"global_query_limit"`
	PerClientConnectionLimit int                       `json:"per_client_connection_limit"`
	PerClientQueryLimit      int                       `json:"per_client_query_limit"`
	PerNodeConnectionLimit   int                       `json:"per_node_connection_limit"`
	PerNodeQueryLimit        int                       `json:"per_node_query_limit"`
	SelectQueryLimit         int                       `json:"select_query_limit"`
	InsertQueryLimit         int                       `json:"insert_query_limit"`
	UpdateQueryLimit         int                       `json:"update_query_limit"`
	DeleteQueryLimit         int                       `json:"delete_query_limit"`
	DDLQueryLimit            int                       `json:"ddl_query_limit"`
	BatchQueryLimit          int                       `json:"batch_query_limit"`
	ConnectionWindow         time.Duration             `json:"connection_window"`
	QueryWindow              time.Duration             `json:"query_window"`
	ConnectionBurst          int                       `json:"connection_burst"`
	QueryBurst               int                       `json:"query_burst"`
	StrictEnforcement        bool                      `json:"strict_enforcement"`
	GracePeriod              time.Duration             `json:"grace_period"`
	AdaptiveRateLimiting     bool                      `json:"adaptive_rate_limiting"`
	QualityOfService         bool                      `json:"quality_of_service"`
	PriorityBased            bool                      `json:"priority_based"`
	KeyspaceLimits           map[string]int            `json:"keyspace_limits"`
	TableLimits              map[string]int            `json:"table_limits"`
	QueryPatternLimits       map[string]int            `json:"query_pattern_limits"`
	ConsistencyLevelLimits   map[ConsistencyLevel]int  `json:"consistency_level_limits"`
	CostBasedLimiting        bool                      `json:"cost_based_limiting"`
	MaxQueryCost             int                       `json:"max_query_cost"`
	CostWindow               time.Duration             `json:"cost_window"`
	TokenBasedLimiting       bool                      `json:"token_based_limiting"`
	DatacenterLimits         map[string]int            `json:"datacenter_limits"`
}

// MetricsConfig represents metrics configuration
type MetricsConfig struct {
	Enabled            bool          `json:"enabled"`
	CollectionInterval time.Duration `json:"collection_interval"`
	RetentionPeriod    time.Duration `json:"retention_period"`
	ExportPrometheus   bool          `json:"export_prometheus"`
	ExportJSON         bool          `json:"export_json"`
}

// CassandraConfig represents complete Cassandra configuration
type CassandraConfig struct {
	Protocol    *Config           `json:"protocol"`
	Cluster     *ClusterConfig    `json:"cluster"`
	Routing     *RoutingPolicy    `json:"routing"`
	RateLimit   *RateLimitConfig  `json:"rate_limit"`
	Metrics     *MetricsConfig    `json:"metrics"`
}

// Helper functions

func generateFrameID(streamID uint16, opcode CassandraOpcode) string {
	return formatFrameID(streamID, opcode)
}

func formatFrameID(streamID uint16, opcode CassandraOpcode) string {
	return fmt.Sprintf("stream_%d_op_%d", streamID, opcode)
}

func formatNodeID(host string, port int) string {
	return fmt.Sprintf("%s:%d", host, port)
}

// mapCassandraQueryType maps Cassandra QueryType to interfaces.QueryType
func mapCassandraQueryType(qt QueryType) interfaces.QueryType {
	switch qt {
	case QueryTypeSelect:
		return interfaces.QueryTypeSelect
	case QueryTypeInsert:
		return interfaces.QueryTypeInsert
	case QueryTypeUpdate:
		return interfaces.QueryTypeUpdate
	case QueryTypeDelete:
		return interfaces.QueryTypeDelete
	case QueryTypeCreateKeyspace, QueryTypeCreateTable, QueryTypeCreateIndex, QueryTypeCreateMaterializedView,
		 QueryTypeCreateType, QueryTypeCreateFunction, QueryTypeCreateAggregate:
		return interfaces.QueryTypeCreate
	case QueryTypeDropKeyspace, QueryTypeDropTable, QueryTypeDropIndex, QueryTypeDropMaterializedView,
		 QueryTypeDropType, QueryTypeDropFunction, QueryTypeDropAggregate:
		return interfaces.QueryTypeDrop
	case QueryTypeAlterKeyspace, QueryTypeAlterTable, QueryTypeAlterType:
		return interfaces.QueryTypeAlter
	case QueryTypeTruncate:
		return interfaces.QueryTypeTruncate
	case QueryTypeDescribe, QueryTypeExplain, QueryTypeList:
		return interfaces.QueryTypeShow
	case QueryTypeUse:
		return interfaces.QueryTypeUse
	case QueryTypeBatch:
		return interfaces.QueryTypeBatch
	case QueryTypeGrant, QueryTypeRevoke:
		return interfaces.QueryTypeAdmin
	case QueryTypeCreateRole, QueryTypeDropRole, QueryTypeAlterRole:
		return interfaces.QueryTypeAdmin
	default:
		return interfaces.QueryTypeUnknown
	}
}

// Default configuration functions

// DefaultClusterConfig returns default cluster configuration
func DefaultClusterConfig() *ClusterConfig {
	return &ClusterConfig{
		Nodes:                   []NodeConfig{},
		MaxTotalConnections:     10000,
		MaxConnPerNode:          1000,
		EnableClusterMode:       true,
		HealthCheckInterval:     30 * time.Second,
		HealthCheckTimeout:      5 * time.Second,
		MaxFailures:             3,
		ConnectionPooling:       true,
		PoolSize:                100,
		IdleTimeout:             5 * time.Minute,
		ConnectTimeout:          10 * time.Second,
		ReadTimeout:             30 * time.Second,
		WriteTimeout:            30 * time.Second,
		RateLimitingEnabled:     true,
		DefaultRateLimit:        1000,
		BurstLimit:              2000,
		TokenAware:              true,
		PreferLocalReplicas:     true,
		AutoFailover:            true,
		FailoverTimeout:         30 * time.Second,
		ConsistencyLevel:        ConsistencyOne,
		ReplicationFactor:       3,
		Datacenter:              "datacenter1",
		LocalDatacenterOnly:     false,
		TokenRanges:             []TokenRange{},
	}
}

// DefaultRoutingPolicy returns default routing policy
func DefaultRoutingPolicy() *RoutingPolicy {
	return &RoutingPolicy{
		Strategy:                 RoutingStrategyTokenAware,
		LoadBalancing:            LoadBalancingModeAdaptive,
		TokenAware:               true,
		DatacenterAware:          true,
		RackAware:                false,
		LocalDatacenter:          "datacenter1",
		MaxRetries:               3,
		RetryDelay:               100 * time.Millisecond,
		HealthCheckEnabled:       true,
		CircuitBreaker:           true,
		CircuitBreakerConfig: &CircuitBreakerConfig{
			FailureThreshold: 5,
			RecoveryTimeout:  30 * time.Second,
			HalfOpenRequests: 3,
			SuccessThreshold: 2,
		},
		FailoverEnabled:         true,
		FailoverTimeout:         5 * time.Second,
		PreferLocalReplicas:     true,
		ReplicaSelectionStrategy: "token_aware",
	}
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
		BatchQueryLimit:          5000,
		ConnectionWindow:         time.Minute,
		QueryWindow:              time.Second,
		ConnectionBurst:          50,
		QueryBurst:               1000,
		StrictEnforcement:        false,
		GracePeriod:              30 * time.Second,
		AdaptiveRateLimiting:     true,
		QualityOfService:         true,
		PriorityBased:            true,
		KeyspaceLimits:           make(map[string]int),
		TableLimits:              make(map[string]int),
		QueryPatternLimits:       make(map[string]int),
		ConsistencyLevelLimits:   make(map[ConsistencyLevel]int),
		CostBasedLimiting:        true,
		MaxQueryCost:             1000,
		CostWindow:               time.Minute,
		TokenBasedLimiting:       true,
		DatacenterLimits:         make(map[string]int),
	}
}

// DefaultCassandraConfig returns default Cassandra configuration
func DefaultCassandraConfig() *CassandraConfig {
	return &CassandraConfig{
		Protocol:  DefaultConfig(),
		Cluster:   DefaultClusterConfig(),
		Routing:   DefaultRoutingPolicy(),
		RateLimit: DefaultRateLimitConfig(),
		Metrics: &MetricsConfig{
			Enabled:            true,
			CollectionInterval: 30 * time.Second,
			RetentionPeriod:    24 * time.Hour,
			ExportPrometheus:   true,
			ExportJSON:         false,
		},
	}
}