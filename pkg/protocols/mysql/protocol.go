package mysql

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// MySQLProtocol implements the MySQL protocol handler
type MySQLProtocol struct {
	config *Config
}

// Config represents MySQL protocol configuration
type Config struct {
	DefaultPort       int           `json:"default_port"`
	MaxPacketSize     int           `json:"max_packet_size"`
	PingInterval      time.Duration `json:"ping_interval"`
	ClusterMode       bool          `json:"cluster_mode"`
	ClusterEnabled    bool          `json:"cluster_enabled"`
	MaxQueryLength    int           `json:"max_query_length"`
	SupportedVersions []string      `json:"supported_versions"`
	EnableSSL         bool          `json:"enable_ssl"`
	ConnectTimeout    time.Duration `json:"connect_timeout"`
	ReadTimeout       time.Duration `json:"read_timeout"`
	WriteTimeout      time.Duration `json:"write_timeout"`
}

// DefaultConfig returns the default MySQL configuration
func DefaultConfig() *Config {
	return &Config{
		DefaultPort:       3306,
		MaxPacketSize:     16777216, // 16MB
		PingInterval:      30 * time.Second,
		ClusterMode:       true,
		ClusterEnabled:    true,
		MaxQueryLength:    1048576, // 1MB
		SupportedVersions: []string{"5.7", "8.0", "8.1"},
		EnableSSL:         false,
		ConnectTimeout:    10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
	}
}

// NewMySQLProtocol creates a new MySQL protocol handler
func NewMySQLProtocol(config *Config) *MySQLProtocol {
	if config == nil {
		config = DefaultConfig()
	}

	return &MySQLProtocol{
		config: config,
	}
}

// GetName returns the protocol name
func (mp *MySQLProtocol) GetName() string {
	return "mysql"
}

// GetDefaultPort returns the default port for MySQL
func (mp *MySQLProtocol) GetDefaultPort() int {
	return mp.config.DefaultPort
}

// Identify checks if the packet is a MySQL packet
func (mp *MySQLProtocol) Identify(packet []byte) bool {
	if len(packet) < 4 {
		return false
	}

	// Check MySQL packet header structure
	// MySQL packets start with a 3-byte length + 1-byte sequence number
	length := int(packet[0]) | int(packet[1])<<8 | int(packet[2])<<16
	
	// Basic validation
	if length <= 0 || length > mp.config.MaxPacketSize {
		return false
	}

	// If packet is long enough, check for common MySQL patterns
	if len(packet) >= 8 {
		// Check for handshake initialization packet (server greeting)
		if len(packet) > 4 && packet[4] == 0x0a {
			return mp.isHandshakePacket(packet[4:])
		}

		// Check for client authentication packet
		if mp.isAuthPacket(packet[4:]) {
			return true
		}

		// Check for command packets
		if mp.isCommandPacket(packet[4:]) {
			return true
		}
	}

	return false
}

// IsConnectionRequest checks if the packet is a connection request
func (mp *MySQLProtocol) IsConnectionRequest(packet []byte) bool {
	if len(packet) < 8 {
		return false
	}

	payload := packet[4:]
	
	// Check for client authentication packet
	return mp.isAuthPacket(payload)
}

// ParseCommand parses a MySQL command packet
func (mp *MySQLProtocol) ParseCommand(packet []byte) (interfaces.Command, error) {
	if len(packet) < 5 {
		return nil, fmt.Errorf("packet too short for MySQL command")
	}

	// Skip MySQL header (4 bytes)
	payload := packet[4:]
	
	return mp.parseCommand(payload)
}

// BuildErrorResponse builds an error response for MySQL
func (mp *MySQLProtocol) BuildErrorResponse(errorCode interfaces.ErrorCode) []byte {
	var mysqlError MySQLError
	
	switch errorCode {
	case interfaces.ErrorCodeMaxConnectionsReached:
		mysqlError = MySQLError{
			ErrorCode: 1040,
			SQLState:  "08004",
			Message:   "Too many connections",
		}
	case interfaces.ErrorCodeRateLimitExceeded:
		mysqlError = MySQLError{
			ErrorCode: 1226,
			SQLState:  "42000",
			Message:   "User has exceeded the 'max_queries_per_hour' resource",
		}
	case interfaces.ErrorCodeInvalidQuery:
		mysqlError = MySQLError{
			ErrorCode: 1064,
			SQLState:  "42000",
			Message:   "You have an error in your SQL syntax",
		}
	case interfaces.ErrorCodeSystemError:
		mysqlError = MySQLError{
			ErrorCode: 1105,
			SQLState:  "HY000",
			Message:   "Unknown error",
		}
	default:
		mysqlError = MySQLError{
			ErrorCode: 1105,
			SQLState:  "HY000",
			Message:   "Unknown error",
		}
	}

	return mp.buildErrorPacket(mysqlError)
}

// isHandshakePacket checks if the payload is a MySQL handshake packet
func (mp *MySQLProtocol) isHandshakePacket(payload []byte) bool {
	if len(payload) < 10 {
		return false
	}

	// Check protocol version (should be 10 for MySQL 5.x and 8.x)
	protocolVersion := payload[0]
	if protocolVersion != 0x0a {
		return false
	}

	// Look for server version string
	versionEnd := bytes.IndexByte(payload[1:], 0x00)
	if versionEnd == -1 || versionEnd < 5 {
		return false
	}

	versionStr := string(payload[1 : versionEnd+1])
	
	// Check if version string looks like MySQL
	return strings.Contains(strings.ToLower(versionStr), "mysql") ||
		   strings.Contains(versionStr, "5.") ||
		   strings.Contains(versionStr, "8.")
}

// isAuthPacket checks if the payload is a MySQL authentication packet
func (mp *MySQLProtocol) isAuthPacket(payload []byte) bool {
	if len(payload) < 32 {
		return false
	}

	// Check client capabilities (first 4 bytes)
	capabilities := binary.LittleEndian.Uint32(payload[0:4])
	
	// Check for common MySQL client capability flags
	expectedFlags := uint32(0x200000) // CLIENT_PROTOCOL_41
	if capabilities&expectedFlags == 0 {
		return false
	}

	// Check max packet size (should be reasonable)
	maxPacketSize := binary.LittleEndian.Uint32(payload[4:8])
	if maxPacketSize == 0 || maxPacketSize > uint32(mp.config.MaxPacketSize) {
		return false
	}

	return true
}

// isCommandPacket checks if the payload is a MySQL command packet
func (mp *MySQLProtocol) isCommandPacket(payload []byte) bool {
	if len(payload) < 1 {
		return false
	}

	commandType := payload[0]
	
	// Check if it's a valid MySQL command type
	switch MySQLCommandType(commandType) {
	case ComQuit, ComInitDB, ComQuery, ComFieldList, ComCreateDB, ComDropDB,
		 ComRefresh, ComShutdown, ComStatistics, ComProcessInfo, ComConnect,
		 ComProcessKill, ComDebug, ComPing, ComTime, ComDelayedInsert,
		 ComChangeUser, ComBinlogDump, ComTableDump, ComConnectOut,
		 ComRegisterSlave, ComStmtPrepare, ComStmtExecute, ComStmtSendLongData,
		 ComStmtClose, ComStmtReset, ComSetOption, ComStmtFetch:
		return true
	default:
		return false
	}
}

// parseCommand parses the MySQL command from payload
func (mp *MySQLProtocol) parseCommand(payload []byte) (*MySQLCommand, error) {
	if len(payload) < 1 {
		return nil, fmt.Errorf("empty command payload")
	}

	commandType := MySQLCommandType(payload[0])
	command := &MySQLCommand{
		Type:      commandType,
		Timestamp: time.Now(),
	}

	switch commandType {
	case ComQuery:
		if len(payload) > 1 {
			command.Query = string(payload[1:])
			command.QueryType = mp.parseQueryType(command.Query)
		}
	case ComStmtPrepare:
		if len(payload) > 1 {
			command.Query = string(payload[1:])
			command.QueryType = QueryTypePrepare
		}
	case ComStmtExecute:
		if len(payload) >= 5 {
			command.StatementID = binary.LittleEndian.Uint32(payload[1:5])
			command.QueryType = QueryTypeExecute
		}
	case ComInitDB:
		if len(payload) > 1 {
			command.Database = string(payload[1:])
			command.QueryType = QueryTypeUse
		}
	case ComFieldList:
		if len(payload) > 1 {
			parts := bytes.Split(payload[1:], []byte{0x00})
			if len(parts) > 0 {
				command.Table = string(parts[0])
				command.QueryType = QueryTypeShow
			}
		}
	case ComProcessKill:
		if len(payload) >= 5 {
			command.ConnectionID = binary.LittleEndian.Uint32(payload[1:5])
			command.QueryType = QueryTypeKill
		}
	}

	return command, nil
}

// parseQueryType determines the type of SQL query
func (mp *MySQLProtocol) parseQueryType(query string) QueryType {
	query = strings.TrimSpace(strings.ToUpper(query))
	
	if query == "" {
		return QueryTypeUnknown
	}

	// Parse SQL statement type
	switch {
	case strings.HasPrefix(query, "SELECT"):
		return QueryTypeSelect
	case strings.HasPrefix(query, "INSERT"):
		return QueryTypeInsert
	case strings.HasPrefix(query, "UPDATE"):
		return QueryTypeUpdate
	case strings.HasPrefix(query, "DELETE"):
		return QueryTypeDelete
	case strings.HasPrefix(query, "CREATE"):
		return QueryTypeCreate
	case strings.HasPrefix(query, "DROP"):
		return QueryTypeDrop
	case strings.HasPrefix(query, "ALTER"):
		return QueryTypeAlter
	case strings.HasPrefix(query, "TRUNCATE"):
		return QueryTypeTruncate
	case strings.HasPrefix(query, "SHOW"):
		return QueryTypeShow
	case strings.HasPrefix(query, "DESCRIBE"), strings.HasPrefix(query, "DESC"):
		return QueryTypeDescribe
	case strings.HasPrefix(query, "EXPLAIN"):
		return QueryTypeExplain
	case strings.HasPrefix(query, "USE"):
		return QueryTypeUse
	case strings.HasPrefix(query, "SET"):
		return QueryTypeSet
	case strings.HasPrefix(query, "START TRANSACTION"), strings.HasPrefix(query, "BEGIN"):
		return QueryTypeBegin
	case strings.HasPrefix(query, "COMMIT"):
		return QueryTypeCommit
	case strings.HasPrefix(query, "ROLLBACK"):
		return QueryTypeRollback
	case strings.HasPrefix(query, "CALL"):
		return QueryTypeCall
	case strings.HasPrefix(query, "LOAD"):
		return QueryTypeLoad
	case strings.HasPrefix(query, "REPLACE"):
		return QueryTypeReplace
	case strings.HasPrefix(query, "KILL"):
		return QueryTypeKill
	default:
		return QueryTypeUnknown
	}
}

// buildErrorPacket builds a MySQL error packet
func (mp *MySQLProtocol) buildErrorPacket(err MySQLError) []byte {
	// Error packet format:
	// 1 byte: 0xFF (error marker)
	// 2 bytes: error code (little endian)
	// 1 byte: '#' (SQL state marker)
	// 5 bytes: SQL state
	// n bytes: error message

	message := err.Message
	if len(message) > 512 {
		message = message[:512] // Limit message length
	}

	payloadLen := 1 + 2 + 1 + 5 + len(message)
	packet := make([]byte, 4+payloadLen)

	// MySQL packet header
	packet[0] = byte(payloadLen)
	packet[1] = byte(payloadLen >> 8)
	packet[2] = byte(payloadLen >> 16)
	packet[3] = 0x01 // sequence number

	// Error packet payload
	offset := 4
	packet[offset] = 0xFF // error marker
	offset++

	// Error code (little endian)
	binary.LittleEndian.PutUint16(packet[offset:offset+2], err.ErrorCode)
	offset += 2

	// SQL state marker
	packet[offset] = '#'
	offset++

	// SQL state
	copy(packet[offset:offset+5], err.SQLState)
	offset += 5

	// Error message
	copy(packet[offset:], message)

	return packet
}

// GetSupportedVersions returns supported MySQL versions
func (mp *MySQLProtocol) GetSupportedVersions() []string {
	return mp.config.SupportedVersions
}

// ValidatePacket validates a MySQL packet structure
func (mp *MySQLProtocol) ValidatePacket(packet []byte) error {
	if len(packet) < 4 {
		return fmt.Errorf("packet too short: %d bytes", len(packet))
	}

	// Extract packet length
	length := int(packet[0]) | int(packet[1])<<8 | int(packet[2])<<16
	
	if length <= 0 {
		return fmt.Errorf("invalid packet length: %d", length)
	}

	if length > mp.config.MaxPacketSize {
		return fmt.Errorf("packet too large: %d bytes (max: %d)", length, mp.config.MaxPacketSize)
	}

	// Check if we have the complete packet
	expectedSize := length + 4 // length + header
	if len(packet) < expectedSize {
		return fmt.Errorf("incomplete packet: got %d bytes, expected %d", len(packet), expectedSize)
	}

	return nil
}

// ExtractQueryInfo extracts query information from a MySQL command
func (mp *MySQLProtocol) ExtractQueryInfo(command *MySQLCommand) *QueryInfo {
	info := &QueryInfo{
		Type:      command.QueryType,
		Query:     command.Query,
		Database:  command.Database,
		Table:     command.Table,
		Timestamp: command.Timestamp,
	}

	// Extract additional information based on query type
	if command.Query != "" {
		info.Tables = mp.extractTablesFromQuery(command.Query)
		info.EstimatedCost = mp.estimateQueryCost(command.Query, command.QueryType)
	}

	return info
}

// extractTablesFromQuery extracts table names from SQL query
func (mp *MySQLProtocol) extractTablesFromQuery(query string) []string {
	// Simplified table extraction - in production, use a proper SQL parser
	query = strings.ToUpper(strings.TrimSpace(query))
	var tables []string

	// Basic extraction for common patterns
	if strings.Contains(query, " FROM ") {
		parts := strings.Split(query, " FROM ")
		if len(parts) > 1 {
			fromPart := strings.Split(parts[1], " ")[0]
			fromPart = strings.TrimSuffix(fromPart, ",")
			fromPart = strings.Trim(fromPart, "`")
			if fromPart != "" {
				tables = append(tables, fromPart)
			}
		}
	}

	if strings.Contains(query, " INTO ") {
		parts := strings.Split(query, " INTO ")
		if len(parts) > 1 {
			intoPart := strings.Split(parts[1], " ")[0]
			intoPart = strings.TrimSuffix(intoPart, ",")
			intoPart = strings.Trim(intoPart, "`")
			if intoPart != "" {
				tables = append(tables, intoPart)
			}
		}
	}

	return tables
}

// estimateQueryCost provides a rough estimate of query cost
func (mp *MySQLProtocol) estimateQueryCost(query string, queryType QueryType) int {
	baseCost := map[QueryType]int{
		QueryTypeSelect:    1,
		QueryTypeInsert:    2,
		QueryTypeUpdate:    3,
		QueryTypeDelete:    3,
		QueryTypeCreate:    5,
		QueryTypeDrop:      5,
		QueryTypeAlter:     10,
		QueryTypeTruncate: 5,
		QueryTypeShow:     1,
		QueryTypeDescribe: 1,
		QueryTypeExplain:  1,
		QueryTypeUse:      1,
		QueryTypeSet:      1,
		QueryTypeBegin:    1,
		QueryTypeCommit:   2,
		QueryTypeRollback: 2,
		QueryTypeCall:     5,
		QueryTypeLoad:     10,
		QueryTypeReplace:  3,
		QueryTypeKill:     1,
	}

	cost := baseCost[queryType]
	if cost == 0 {
		cost = 1 // default cost
	}

	// Increase cost based on query complexity
	query = strings.ToUpper(query)
	if strings.Contains(query, " JOIN ") {
		cost *= 2
	}
	if strings.Contains(query, " GROUP BY ") {
		cost *= 2
	}
	if strings.Contains(query, " ORDER BY ") {
		cost *= 2
	}
	if strings.Contains(query, " HAVING ") {
		cost *= 2
	}

	return cost
}