package redis

import (
	"time"
)

// RedisCommand represents a parsed Redis command
type RedisCommand struct {
	Args      [][]byte  `json:"args"`
	Timestamp time.Time `json:"timestamp"`
}

// CommandType represents Redis command categories
type CommandType int

const (
	CommandTypeRead CommandType = iota
	CommandTypeWrite
	CommandTypeAdmin
	CommandTypeCluster
	CommandTypeConnection
	CommandTypePubSub
	CommandTypeStream
	CommandTypeScript
	CommandTypeTransaction
)

// ConnectionState represents the state of a Redis connection
type ConnectionState struct {
	IsAuthenticated  bool              `json:"is_authenticated"`
	Username         string            `json:"username"`
	Database         int               `json:"database"`
	IsClusterClient  bool              `json:"is_cluster_client"`
	IsReadOnly       bool              `json:"is_readonly"`
	ClientName       string            `json:"client_name"`
	ClientInfo       map[string]string `json:"client_info"`
	ProtocolVersion  int               `json:"protocol_version"` // 2 for RESP2, 3 for RESP3
}

// NodeInfo represents information about a Redis cluster node
type NodeInfo struct {
	ID            string            `json:"id"`
	Host          string            `json:"host"`
	Port          int               `json:"port"`
	Flags         []string          `json:"flags"`
	Master        string            `json:"master"`
	PingSent      int64             `json:"ping_sent"`
	PongReceived  int64             `json:"pong_received"`
	Epoch         int64             `json:"epoch"`
	LinkState     string            `json:"link_state"`
	Slots         []SlotRange       `json:"slots"`
	Tags          map[string]string `json:"tags"`
	IsHealthy     bool              `json:"is_healthy"`
	LastSeen      time.Time         `json:"last_seen"`
}

// SlotRange represents a range of Redis cluster slots
type SlotRange struct {
	Start int `json:"start"`
	End   int `json:"end"`
}

// ClusterTopology represents the Redis cluster topology
type ClusterTopology struct {
	Nodes        map[string]*NodeInfo `json:"nodes"`
	SlotMap      map[int]string       `json:"slot_map"`      // slot -> node ID
	MasterNodes  []string             `json:"master_nodes"`
	ReplicaNodes []string             `json:"replica_nodes"`
	Epoch        int64                `json:"epoch"`
	State        string               `json:"state"`         // ok, fail
	Size         int                  `json:"size"`          // number of master nodes
	LastUpdated  time.Time            `json:"last_updated"`
}

// RedisError represents a Redis error response
type RedisError struct {
	Type    string `json:"type"`
	Message string `json:"message"`
	Code    string `json:"code,omitempty"`
}

// Common Redis error types
const (
	ErrorTypeGeneric      = "ERR"
	ErrorTypeWrongType    = "WRONGTYPE"
	ErrorTypeSyntax       = "SYNTAX"
	ErrorTypeNoAuth       = "NOAUTH"
	ErrorTypeClusterDown  = "CLUSTERDOWN"
	ErrorTypeMoved        = "MOVED"
	ErrorTypeAsk          = "ASK"
	ErrorTypeTryAgain     = "TRYAGAIN"
	ErrorTypeCrossSslot   = "CROSSSLOT"
	ErrorTypeReadOnly     = "READONLY"
	ErrorTypeNoScript     = "NOSCRIPT"
)

// ClusterRedirection represents a Redis cluster redirection
type ClusterRedirection struct {
	Type string `json:"type"` // MOVED, ASK
	Slot int    `json:"slot"`
	Host string `json:"host"`
	Port int    `json:"port"`
}

// RedisMessage represents a parsed Redis message
type RedisMessage struct {
	Type    RespType    `json:"type"`
	Data    interface{} `json:"data"`
	Raw     []byte      `json:"raw"`
	Command *RedisCommand `json:"command,omitempty"`
}

// RespType represents RESP data types
type RespType int

const (
	RespTypeSimpleString RespType = iota
	RespTypeError
	RespTypeInteger
	RespTypeBulkString
	RespTypeArray
	RespTypeNull
	RespTypeBoolean     // RESP3
	RespTypeDouble      // RESP3
	RespTypeBigNumber   // RESP3
	RespTypeBulkError   // RESP3
	RespTypeVerbatimString // RESP3
	RespTypeMap         // RESP3
	RespTypeSet         // RESP3
	RespTypePush        // RESP3
)

// CommandInfo represents information about a Redis command
type CommandInfo struct {
	Name          string      `json:"name"`
	Type          CommandType `json:"type"`
	KeyPositions  []int       `json:"key_positions"`
	IsReadOnly    bool        `json:"is_readonly"`
	IsWrite       bool        `json:"is_write"`
	IsAdmin       bool        `json:"is_admin"`
	IsCluster     bool        `json:"is_cluster"`
	RequiresAuth  bool        `json:"requires_auth"`
	BlockingTime  time.Duration `json:"blocking_time,omitempty"`
}

// GetCommandInfo returns information about Redis commands
func GetCommandInfo(cmdName string) *CommandInfo {
	commandInfoMap := map[string]*CommandInfo{
		// String commands
		"GET": {
			Name: "GET", Type: CommandTypeRead, KeyPositions: []int{1},
			IsReadOnly: true,
		},
		"SET": {
			Name: "SET", Type: CommandTypeWrite, KeyPositions: []int{1},
			IsWrite: true,
		},
		"DEL": {
			Name: "DEL", Type: CommandTypeWrite, KeyPositions: []int{1},
			IsWrite: true,
		},
		"MGET": {
			Name: "MGET", Type: CommandTypeRead, KeyPositions: []int{1, -1},
			IsReadOnly: true,
		},
		"MSET": {
			Name: "MSET", Type: CommandTypeWrite, KeyPositions: []int{1, 3, 5, 7, 9}, // every odd position
			IsWrite: true,
		},
		
		// Hash commands
		"HGET": {
			Name: "HGET", Type: CommandTypeRead, KeyPositions: []int{1},
			IsReadOnly: true,
		},
		"HSET": {
			Name: "HSET", Type: CommandTypeWrite, KeyPositions: []int{1},
			IsWrite: true,
		},
		"HDEL": {
			Name: "HDEL", Type: CommandTypeWrite, KeyPositions: []int{1},
			IsWrite: true,
		},
		
		// List commands
		"LPUSH": {
			Name: "LPUSH", Type: CommandTypeWrite, KeyPositions: []int{1},
			IsWrite: true,
		},
		"RPUSH": {
			Name: "RPUSH", Type: CommandTypeWrite, KeyPositions: []int{1},
			IsWrite: true,
		},
		"LPOP": {
			Name: "LPOP", Type: CommandTypeWrite, KeyPositions: []int{1},
			IsWrite: true,
		},
		"RPOP": {
			Name: "RPOP", Type: CommandTypeWrite, KeyPositions: []int{1},
			IsWrite: true,
		},
		"LLEN": {
			Name: "LLEN", Type: CommandTypeRead, KeyPositions: []int{1},
			IsReadOnly: true,
		},
		
		// Set commands
		"SADD": {
			Name: "SADD", Type: CommandTypeWrite, KeyPositions: []int{1},
			IsWrite: true,
		},
		"SREM": {
			Name: "SREM", Type: CommandTypeWrite, KeyPositions: []int{1},
			IsWrite: true,
		},
		"SISMEMBER": {
			Name: "SISMEMBER", Type: CommandTypeRead, KeyPositions: []int{1},
			IsReadOnly: true,
		},
		"SCARD": {
			Name: "SCARD", Type: CommandTypeRead, KeyPositions: []int{1},
			IsReadOnly: true,
		},
		
		// Sorted Set commands
		"ZADD": {
			Name: "ZADD", Type: CommandTypeWrite, KeyPositions: []int{1},
			IsWrite: true,
		},
		"ZREM": {
			Name: "ZREM", Type: CommandTypeWrite, KeyPositions: []int{1},
			IsWrite: true,
		},
		"ZSCORE": {
			Name: "ZSCORE", Type: CommandTypeRead, KeyPositions: []int{1},
			IsReadOnly: true,
		},
		"ZCARD": {
			Name: "ZCARD", Type: CommandTypeRead, KeyPositions: []int{1},
			IsReadOnly: true,
		},
		
		// Connection commands
		"AUTH": {
			Name: "AUTH", Type: CommandTypeConnection, KeyPositions: []int{},
			RequiresAuth: false,
		},
		"PING": {
			Name: "PING", Type: CommandTypeConnection, KeyPositions: []int{},
		},
		"QUIT": {
			Name: "QUIT", Type: CommandTypeConnection, KeyPositions: []int{},
		},
		"SELECT": {
			Name: "SELECT", Type: CommandTypeConnection, KeyPositions: []int{},
		},
		"HELLO": {
			Name: "HELLO", Type: CommandTypeConnection, KeyPositions: []int{},
		},
		
		// Cluster commands
		"CLUSTER": {
			Name: "CLUSTER", Type: CommandTypeCluster, KeyPositions: []int{},
			IsCluster: true, IsAdmin: true,
		},
		"ASKING": {
			Name: "ASKING", Type: CommandTypeCluster, KeyPositions: []int{},
			IsCluster: true,
		},
		"READONLY": {
			Name: "READONLY", Type: CommandTypeCluster, KeyPositions: []int{},
			IsCluster: true,
		},
		"READWRITE": {
			Name: "READWRITE", Type: CommandTypeCluster, KeyPositions: []int{},
			IsCluster: true,
		},
		
		// Admin commands
		"INFO": {
			Name: "INFO", Type: CommandTypeAdmin, KeyPositions: []int{},
			IsAdmin: true, RequiresAuth: true,
		},
		"CONFIG": {
			Name: "CONFIG", Type: CommandTypeAdmin, KeyPositions: []int{},
			IsAdmin: true, RequiresAuth: true,
		},
		"CLIENT": {
			Name: "CLIENT", Type: CommandTypeAdmin, KeyPositions: []int{},
			IsAdmin: true,
		},
		"MONITOR": {
			Name: "MONITOR", Type: CommandTypeAdmin, KeyPositions: []int{},
			IsAdmin: true, RequiresAuth: true,
		},
		"DEBUG": {
			Name: "DEBUG", Type: CommandTypeAdmin, KeyPositions: []int{},
			IsAdmin: true, RequiresAuth: true,
		},
		"SHUTDOWN": {
			Name: "SHUTDOWN", Type: CommandTypeAdmin, KeyPositions: []int{},
			IsAdmin: true, RequiresAuth: true,
		},
		"FLUSHDB": {
			Name: "FLUSHDB", Type: CommandTypeAdmin, KeyPositions: []int{},
			IsAdmin: true, IsWrite: true, RequiresAuth: true,
		},
		"FLUSHALL": {
			Name: "FLUSHALL", Type: CommandTypeAdmin, KeyPositions: []int{},
			IsAdmin: true, IsWrite: true, RequiresAuth: true,
		},
		
		// Pub/Sub commands
		"PUBLISH": {
			Name: "PUBLISH", Type: CommandTypePubSub, KeyPositions: []int{1},
		},
		"SUBSCRIBE": {
			Name: "SUBSCRIBE", Type: CommandTypePubSub, KeyPositions: []int{1},
		},
		"UNSUBSCRIBE": {
			Name: "UNSUBSCRIBE", Type: CommandTypePubSub, KeyPositions: []int{1},
		},
		"PSUBSCRIBE": {
			Name: "PSUBSCRIBE", Type: CommandTypePubSub, KeyPositions: []int{1},
		},
		"PUNSUBSCRIBE": {
			Name: "PUNSUBSCRIBE", Type: CommandTypePubSub, KeyPositions: []int{1},
		},
		
		// Transaction commands
		"MULTI": {
			Name: "MULTI", Type: CommandTypeTransaction, KeyPositions: []int{},
		},
		"EXEC": {
			Name: "EXEC", Type: CommandTypeTransaction, KeyPositions: []int{},
		},
		"DISCARD": {
			Name: "DISCARD", Type: CommandTypeTransaction, KeyPositions: []int{},
		},
		"WATCH": {
			Name: "WATCH", Type: CommandTypeTransaction, KeyPositions: []int{1},
		},
		"UNWATCH": {
			Name: "UNWATCH", Type: CommandTypeTransaction, KeyPositions: []int{},
		},
		
		// Script commands
		"EVAL": {
			Name: "EVAL", Type: CommandTypeScript, KeyPositions: []int{3}, // keys start at position 3
		},
		"EVALSHA": {
			Name: "EVALSHA", Type: CommandTypeScript, KeyPositions: []int{3},
		},
		"SCRIPT": {
			Name: "SCRIPT", Type: CommandTypeScript, KeyPositions: []int{},
			IsAdmin: true,
		},
	}
	
	return commandInfoMap[cmdName]
}

// CalculateSlot calculates the Redis cluster slot for a key
func CalculateSlot(key string) int {
	// Handle hash tags
	if start := strings.Index(key, "{"); start != -1 {
		if end := strings.Index(key[start+1:], "}"); end != -1 {
			key = key[start+1 : start+1+end]
		}
	}
	
	// CRC16 XMODEM variant used by Redis
	return int(crc16([]byte(key)) % 16384)
}

// crc16 calculates CRC16 checksum using XMODEM variant
func crc16(data []byte) uint16 {
	var crc uint16 = 0x0000
	
	for _, b := range data {
		crc ^= uint16(b) << 8
		for i := 0; i < 8; i++ {
			if crc&0x8000 != 0 {
				crc = (crc << 1) ^ 0x1021
			} else {
				crc = crc << 1
			}
		}
	}
	
	return crc
}

// IsValidSlot checks if a slot number is valid
func IsValidSlot(slot int) bool {
	return slot >= 0 && slot < 16384
}

// GetSlotRange returns the full slot range for Redis cluster
func GetSlotRange() (int, int) {
	return 0, 16383
}

// NodeRole represents the role of a Redis node
type NodeRole string

const (
	NodeRoleMaster  NodeRole = "master"
	NodeRoleReplica NodeRole = "replica"
	NodeRoleUnknown NodeRole = "unknown"
)

// NodeState represents the state of a Redis node
type NodeState string

const (
	NodeStateConnected    NodeState = "connected"
	NodeStateDisconnected NodeState = "disconnected"
	NodeStateFailed       NodeState = "failed"
	NodeStateHandshake    NodeState = "handshake"
)

// ParseNodeFlags parses Redis cluster node flags
func ParseNodeFlags(flags []string) (NodeRole, NodeState, bool) {
	var role NodeRole = NodeRoleUnknown
	var state NodeState = NodeStateDisconnected
	var isMyself bool

	for _, flag := range flags {
		switch flag {
		case "master":
			role = NodeRoleMaster
		case "slave", "replica":
			role = NodeRoleReplica
		case "myself":
			isMyself = true
		case "connected":
			state = NodeStateConnected
		case "disconnected":
			state = NodeStateDisconnected
		case "fail":
			state = NodeStateFailed
		case "handshake":
			state = NodeStateHandshake
		}
	}

	return role, state, isMyself
}