package cassandra

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// CassandraProtocol implements the Cassandra protocol handler
type CassandraProtocol struct {
	config *Config
}

// Config represents Cassandra protocol configuration
type Config struct {
	DefaultPort       int           `json:"default_port"`
	MaxFrameLength    int           `json:"max_frame_length"`
	PingInterval      time.Duration `json:"ping_interval"`
	ClusterMode       bool          `json:"cluster_mode"`
	ClusterEnabled    bool          `json:"cluster_enabled"`
	MaxQueryLength    int           `json:"max_query_length"`
	SupportedVersions []string      `json:"supported_versions"`
	EnableSSL         bool          `json:"enable_ssl"`
	ConnectTimeout    time.Duration `json:"connect_timeout"`
	ReadTimeout       time.Duration `json:"read_timeout"`
	WriteTimeout      time.Duration `json:"write_timeout"`
	ProtocolVersion   int           `json:"protocol_version"`
	Compression       string        `json:"compression"`
}

// DefaultConfig returns the default Cassandra configuration
func DefaultConfig() *Config {
	return &Config{
		DefaultPort:       9042,
		MaxFrameLength:    268435456, // 256MB
		PingInterval:      30 * time.Second,
		ClusterMode:       true,
		ClusterEnabled:    true,
		MaxQueryLength:    1048576, // 1MB
		SupportedVersions: []string{"3.0", "3.11", "4.0"},
		EnableSSL:         false,
		ConnectTimeout:    10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		ProtocolVersion:   4,
		Compression:       "none",
	}
}

// NewCassandraProtocol creates a new Cassandra protocol handler
func NewCassandraProtocol(config *Config) *CassandraProtocol {
	if config == nil {
		config = DefaultConfig()
	}

	return &CassandraProtocol{
		config: config,
	}
}

// GetName returns the protocol name
func (cp *CassandraProtocol) GetName() string {
	return "cassandra"
}

// GetDefaultPort returns the default port for Cassandra
func (cp *CassandraProtocol) GetDefaultPort() int {
	return cp.config.DefaultPort
}

// Identify checks if the packet is a Cassandra packet
func (cp *CassandraProtocol) Identify(packet []byte) bool {
	if len(packet) < 9 {
		return false
	}

	// Cassandra native protocol header format:
	// 1 byte: version
	// 1 byte: flags
	// 2 bytes: stream ID
	// 1 byte: opcode
	// 4 bytes: body length

	version := packet[0]
	flags := packet[1]
	opcode := packet[4]
	bodyLength := binary.BigEndian.Uint32(packet[5:9])

	// Check version (should be 0x03, 0x04, or 0x05 for supported versions)
	if version < 0x03 || version > 0x05 {
		return false
	}

	// Check flags (reserved bits should be 0)
	if flags&0xF0 != 0 {
		return false
	}

	// Check body length is reasonable
	if bodyLength > uint32(cp.config.MaxFrameLength) {
		return false
	}

	// Check if opcode is valid
	return cp.isValidOpcode(CassandraOpcode(opcode))
}

// IsConnectionRequest checks if the packet is a connection request
func (cp *CassandraProtocol) IsConnectionRequest(packet []byte) bool {
	if len(packet) < 9 {
		return false
	}

	opcode := CassandraOpcode(packet[4])
	
	// STARTUP and OPTIONS opcodes indicate connection-related requests
	return opcode == OpcodeStartup || opcode == OpcodeOptions
}

// ParseCommand parses a Cassandra command packet
func (cp *CassandraProtocol) ParseCommand(packet []byte) (interfaces.Command, error) {
	if len(packet) < 9 {
		return nil, fmt.Errorf("packet too short for Cassandra frame")
	}

	return cp.parseFrame(packet)
}

// BuildErrorResponse builds an error response for Cassandra
func (cp *CassandraProtocol) BuildErrorResponse(errorCode interfaces.ErrorCode) []byte {
	var cassandraError CassandraError
	
	switch errorCode {
	case interfaces.ErrorCodeMaxConnectionsReached:
		cassandraError = CassandraError{
			ErrorCode: ErrorCodeOverloaded,
			Message:   "Server overloaded: too many connections",
		}
	case interfaces.ErrorCodeRateLimitExceeded:
		cassandraError = CassandraError{
			ErrorCode: ErrorCodeOverloaded,
			Message:   "Request rate limit exceeded",
		}
	case interfaces.ErrorCodeInvalidQuery:
		cassandraError = CassandraError{
			ErrorCode: ErrorCodeSyntax,
			Message:   "Invalid CQL syntax",
		}
	case interfaces.ErrorCodeSystemError:
		cassandraError = CassandraError{
			ErrorCode: ErrorCodeServer,
			Message:   "Internal server error",
		}
	default:
		cassandraError = CassandraError{
			ErrorCode: ErrorCodeServer,
			Message:   "Unknown error",
		}
	}

	return cp.buildErrorFrame(cassandraError)
}

// parseFrame parses a Cassandra protocol frame
func (cp *CassandraProtocol) parseFrame(packet []byte) (*CassandraFrame, error) {
	if len(packet) < 9 {
		return nil, fmt.Errorf("frame too short")
	}

	frame := &CassandraFrame{
		Version:   packet[0],
		Flags:     packet[1],
		StreamID:  binary.BigEndian.Uint16(packet[2:4]),
		Opcode:    CassandraOpcode(packet[4]),
		Length:    binary.BigEndian.Uint32(packet[5:9]),
		Timestamp: time.Now(),
	}

	// Validate frame
	if err := cp.validateFrame(frame); err != nil {
		return nil, err
	}

	// Parse body based on opcode
	if len(packet) >= int(9+frame.Length) {
		frame.Body = packet[9 : 9+frame.Length]
		
		// Parse CQL query if this is a query or prepare frame
		if frame.Opcode == OpcodeQuery || frame.Opcode == OpcodePrepare {
			if err := cp.parseCQLQuery(frame); err != nil {
				return nil, err
			}
		} else if frame.Opcode == OpcodeExecute {
			if err := cp.parseExecuteFrame(frame); err != nil {
				return nil, err
			}
		} else if frame.Opcode == OpcodeStartup {
			if err := cp.parseStartupFrame(frame); err != nil {
				return nil, err
			}
		}
	}

	return frame, nil
}

// validateFrame validates a Cassandra frame
func (cp *CassandraProtocol) validateFrame(frame *CassandraFrame) error {
	// Check version
	if frame.Version < 0x03 || frame.Version > 0x05 {
		return fmt.Errorf("unsupported protocol version: %d", frame.Version)
	}

	// Check frame length
	if frame.Length > uint32(cp.config.MaxFrameLength) {
		return fmt.Errorf("frame too large: %d bytes", frame.Length)
	}

	// Check opcode
	if !cp.isValidOpcode(frame.Opcode) {
		return fmt.Errorf("invalid opcode: %d", frame.Opcode)
	}

	return nil
}

// parseCQLQuery parses a CQL query from the frame body
func (cp *CassandraProtocol) parseCQLQuery(frame *CassandraFrame) error {
	if len(frame.Body) < 4 {
		return fmt.Errorf("query frame too short")
	}

	// Read query string
	queryLength := binary.BigEndian.Uint32(frame.Body[0:4])
	if len(frame.Body) < int(4+queryLength) {
		return fmt.Errorf("incomplete query string")
	}

	queryString := string(frame.Body[4 : 4+queryLength])
	frame.Query = &CQLQuery{
		Statement: queryString,
		Type:      cp.classifyQuery(queryString),
	}

	// Parse keyspace and table from query
	cp.parseKeyspaceAndTable(frame.Query)

	// Read consistency level if present
	if len(frame.Body) >= int(4+queryLength+2) {
		frame.ConsistencyLevel = ConsistencyLevel(binary.BigEndian.Uint16(frame.Body[4+queryLength : 4+queryLength+2]))
	}

	return nil
}

// parseExecuteFrame parses an execute frame
func (cp *CassandraProtocol) parseExecuteFrame(frame *CassandraFrame) error {
	if len(frame.Body) < 18 { // 16 bytes for statement ID + 2 bytes for consistency level
		return fmt.Errorf("execute frame too short")
	}

	// Read prepared statement ID
	copy(frame.PreparedStatementID[:], frame.Body[0:16])

	// Read consistency level
	frame.ConsistencyLevel = ConsistencyLevel(binary.BigEndian.Uint16(frame.Body[16:18]))

	return nil
}

// parseStartupFrame parses a startup frame
func (cp *CassandraProtocol) parseStartupFrame(frame *CassandraFrame) error {
	if len(frame.Body) < 2 {
		return fmt.Errorf("startup frame too short")
	}

	// Read options map
	frame.StartupOptions = make(map[string]string)
	
	optionCount := binary.BigEndian.Uint16(frame.Body[0:2])
	offset := 2

	for i := uint16(0); i < optionCount && offset < len(frame.Body); i++ {
		// Read key
		if offset+2 > len(frame.Body) {
			break
		}
		keyLength := binary.BigEndian.Uint16(frame.Body[offset : offset+2])
		offset += 2

		if offset+int(keyLength) > len(frame.Body) {
			break
		}
		key := string(frame.Body[offset : offset+int(keyLength)])
		offset += int(keyLength)

		// Read value
		if offset+2 > len(frame.Body) {
			break
		}
		valueLength := binary.BigEndian.Uint16(frame.Body[offset : offset+2])
		offset += 2

		if offset+int(valueLength) > len(frame.Body) {
			break
		}
		value := string(frame.Body[offset : offset+int(valueLength)])
		offset += int(valueLength)

		frame.StartupOptions[key] = value
	}

	return nil
}

// classifyQuery classifies a CQL query by type
func (cp *CassandraProtocol) classifyQuery(query string) QueryType {
	query = strings.TrimSpace(strings.ToUpper(query))
	
	if query == "" {
		return QueryTypeUnknown
	}

	// Parse CQL statement type
	switch {
	case strings.HasPrefix(query, "SELECT"):
		return QueryTypeSelect
	case strings.HasPrefix(query, "INSERT"):
		return QueryTypeInsert
	case strings.HasPrefix(query, "UPDATE"):
		return QueryTypeUpdate
	case strings.HasPrefix(query, "DELETE"):
		return QueryTypeDelete
	case strings.HasPrefix(query, "CREATE KEYSPACE"):
		return QueryTypeCreateKeyspace
	case strings.HasPrefix(query, "CREATE TABLE"):
		return QueryTypeCreateTable
	case strings.HasPrefix(query, "CREATE INDEX"):
		return QueryTypeCreateIndex
	case strings.HasPrefix(query, "CREATE MATERIALIZED VIEW"):
		return QueryTypeCreateMaterializedView
	case strings.HasPrefix(query, "CREATE TYPE"):
		return QueryTypeCreateType
	case strings.HasPrefix(query, "CREATE FUNCTION"):
		return QueryTypeCreateFunction
	case strings.HasPrefix(query, "CREATE AGGREGATE"):
		return QueryTypeCreateAggregate
	case strings.HasPrefix(query, "DROP KEYSPACE"):
		return QueryTypeDropKeyspace
	case strings.HasPrefix(query, "DROP TABLE"):
		return QueryTypeDropTable
	case strings.HasPrefix(query, "DROP INDEX"):
		return QueryTypeDropIndex
	case strings.HasPrefix(query, "DROP MATERIALIZED VIEW"):
		return QueryTypeDropMaterializedView
	case strings.HasPrefix(query, "DROP TYPE"):
		return QueryTypeDropType
	case strings.HasPrefix(query, "DROP FUNCTION"):
		return QueryTypeDropFunction
	case strings.HasPrefix(query, "DROP AGGREGATE"):
		return QueryTypeDropAggregate
	case strings.HasPrefix(query, "ALTER KEYSPACE"):
		return QueryTypeAlterKeyspace
	case strings.HasPrefix(query, "ALTER TABLE"):
		return QueryTypeAlterTable
	case strings.HasPrefix(query, "ALTER TYPE"):
		return QueryTypeAlterType
	case strings.HasPrefix(query, "TRUNCATE"):
		return QueryTypeTruncate
	case strings.HasPrefix(query, "USE"):
		return QueryTypeUse
	case strings.HasPrefix(query, "DESCRIBE"):
		return QueryTypeDescribe
	case strings.HasPrefix(query, "DESC"):
		return QueryTypeDescribe
	case strings.HasPrefix(query, "EXPLAIN"):
		return QueryTypeExplain
	case strings.HasPrefix(query, "BATCH"):
		return QueryTypeBatch
	case strings.HasPrefix(query, "BEGIN"):
		return QueryTypeBatch
	case strings.HasPrefix(query, "APPLY"):
		return QueryTypeBatch
	case strings.HasPrefix(query, "LIST"):
		return QueryTypeList
	case strings.HasPrefix(query, "GRANT"):
		return QueryTypeGrant
	case strings.HasPrefix(query, "REVOKE"):
		return QueryTypeRevoke
	case strings.HasPrefix(query, "CREATE ROLE"):
		return QueryTypeCreateRole
	case strings.HasPrefix(query, "DROP ROLE"):
		return QueryTypeDropRole
	case strings.HasPrefix(query, "ALTER ROLE"):
		return QueryTypeAlterRole
	default:
		return QueryTypeUnknown
	}
}

// parseKeyspaceAndTable extracts keyspace and table names from CQL query
func (cp *CassandraProtocol) parseKeyspaceAndTable(query *CQLQuery) {
	statement := strings.ToUpper(strings.TrimSpace(query.Statement))
	
	// Regex patterns for different query types
	patterns := map[QueryType]*regexp.Regexp{
		QueryTypeSelect: regexp.MustCompile(`SELECT\s+.*?\s+FROM\s+(?:(\w+)\.)?(\w+)`),
		QueryTypeInsert: regexp.MustCompile(`INSERT\s+INTO\s+(?:(\w+)\.)?(\w+)`),
		QueryTypeUpdate: regexp.MustCompile(`UPDATE\s+(?:(\w+)\.)?(\w+)`),
		QueryTypeDelete: regexp.MustCompile(`DELETE\s+.*?\s+FROM\s+(?:(\w+)\.)?(\w+)`),
		QueryTypeCreateTable: regexp.MustCompile(`CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:(\w+)\.)?(\w+)`),
		QueryTypeDropTable: regexp.MustCompile(`DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:(\w+)\.)?(\w+)`),
		QueryTypeAlterTable: regexp.MustCompile(`ALTER\s+TABLE\s+(?:(\w+)\.)?(\w+)`),
		QueryTypeTruncate: regexp.MustCompile(`TRUNCATE\s+(?:TABLE\s+)?(?:(\w+)\.)?(\w+)`),
	}

	if pattern, exists := patterns[query.Type]; exists {
		matches := pattern.FindStringSubmatch(statement)
		if len(matches) >= 3 {
			if matches[1] != "" {
				query.Keyspace = strings.ToLower(matches[1])
			}
			if matches[2] != "" {
				query.Table = strings.ToLower(matches[2])
			}
		}
	}

	// Handle USE keyspace
	if query.Type == QueryTypeUse {
		usePattern := regexp.MustCompile(`USE\s+(\w+)`)
		matches := usePattern.FindStringSubmatch(statement)
		if len(matches) >= 2 {
			query.Keyspace = strings.ToLower(matches[1])
		}
	}

	// Handle CREATE/DROP/ALTER KEYSPACE
	keyspacePatterns := map[QueryType]*regexp.Regexp{
		QueryTypeCreateKeyspace: regexp.MustCompile(`CREATE\s+KEYSPACE\s+(?:IF\s+NOT\s+EXISTS\s+)?(\w+)`),
		QueryTypeDropKeyspace:   regexp.MustCompile(`DROP\s+KEYSPACE\s+(?:IF\s+EXISTS\s+)?(\w+)`),
		QueryTypeAlterKeyspace:  regexp.MustCompile(`ALTER\s+KEYSPACE\s+(\w+)`),
	}

	if pattern, exists := keyspacePatterns[query.Type]; exists {
		matches := pattern.FindStringSubmatch(statement)
		if len(matches) >= 2 {
			query.Keyspace = strings.ToLower(matches[1])
		}
	}
}

// isValidOpcode checks if the opcode is valid
func (cp *CassandraProtocol) isValidOpcode(opcode CassandraOpcode) bool {
	switch opcode {
	case OpcodeError, OpcodeStartup, OpcodeReady, OpcodeAuthenticate, 
		 OpcodeOptions, OpcodeSupported, OpcodeQuery, OpcodeResult,
		 OpcodePrepare, OpcodeExecute, OpcodeRegister, OpcodeEvent,
		 OpcodeBatch, OpcodeAuthChallenge, OpcodeAuthResponse, OpcodeAuthSuccess:
		return true
	default:
		return false
	}
}

// buildErrorFrame builds a Cassandra error frame
func (cp *CassandraProtocol) buildErrorFrame(err CassandraError) []byte {
	// Error frame format:
	// Header (9 bytes) + Error code (4 bytes) + Message length (2 bytes) + Message

	message := err.Message
	if len(message) > 65535 {
		message = message[:65535] // Limit message length
	}

	bodyLength := 4 + 2 + len(message) // error code + message length + message
	frame := make([]byte, 9+bodyLength)

	// Header
	frame[0] = 0x84 // Version 4 with response direction bit
	frame[1] = 0x00 // No flags
	binary.BigEndian.PutUint16(frame[2:4], 0) // Stream ID 0
	frame[4] = byte(OpcodeError)
	binary.BigEndian.PutUint32(frame[5:9], uint32(bodyLength))

	// Body
	offset := 9
	binary.BigEndian.PutUint32(frame[offset:offset+4], uint32(err.ErrorCode))
	offset += 4
	binary.BigEndian.PutUint16(frame[offset:offset+2], uint16(len(message)))
	offset += 2
	copy(frame[offset:], message)

	return frame
}

// GetSupportedVersions returns supported Cassandra versions
func (cp *CassandraProtocol) GetSupportedVersions() []string {
	return cp.config.SupportedVersions
}

// ValidateFrame validates a Cassandra frame structure
func (cp *CassandraProtocol) ValidateFrame(packet []byte) error {
	if len(packet) < 9 {
		return fmt.Errorf("frame too short: %d bytes", len(packet))
	}

	version := packet[0] & 0x7F // Remove direction bit
	if version < 3 || version > 5 {
		return fmt.Errorf("unsupported protocol version: %d", version)
	}

	bodyLength := binary.BigEndian.Uint32(packet[5:9])
	if bodyLength > uint32(cp.config.MaxFrameLength) {
		return fmt.Errorf("frame too large: %d bytes", bodyLength)
	}

	expectedSize := 9 + int(bodyLength)
	if len(packet) < expectedSize {
		return fmt.Errorf("incomplete frame: got %d bytes, expected %d", len(packet), expectedSize)
	}

	return nil
}

// ExtractQueryInfo extracts query information from a Cassandra frame
func (cp *CassandraProtocol) ExtractQueryInfo(frame *CassandraFrame) *QueryInfo {
	info := &QueryInfo{
		Opcode:    frame.Opcode,
		Timestamp: frame.Timestamp,
	}

	if frame.Query != nil {
		info.Type = frame.Query.Type
		info.Statement = frame.Query.Statement
		info.Keyspace = frame.Query.Keyspace
		info.Table = frame.Query.Table
		info.EstimatedCost = cp.estimateQueryCost(frame.Query)
	}

	info.ConsistencyLevel = frame.ConsistencyLevel
	info.StreamID = frame.StreamID

	return info
}

// estimateQueryCost provides a rough estimate of query cost
func (cp *CassandraProtocol) estimateQueryCost(query *CQLQuery) int {
	baseCost := map[QueryType]int{
		QueryTypeSelect:                 1,
		QueryTypeInsert:                 2,
		QueryTypeUpdate:                 3,
		QueryTypeDelete:                 3,
		QueryTypeCreateKeyspace:         5,
		QueryTypeCreateTable:            5,
		QueryTypeCreateIndex:            10,
		QueryTypeCreateMaterializedView: 15,
		QueryTypeDropKeyspace:           10,
		QueryTypeDropTable:              10,
		QueryTypeDropIndex:              5,
		QueryTypeDropMaterializedView:   10,
		QueryTypeAlterKeyspace:          5,
		QueryTypeAlterTable:             5,
		QueryTypeTruncate:               8,
		QueryTypeBatch:                  5,
		QueryTypeUse:                    1,
		QueryTypeDescribe:               1,
		QueryTypeExplain:                1,
		QueryTypeList:                   2,
		QueryTypeGrant:                  3,
		QueryTypeRevoke:                 3,
	}

	cost := baseCost[query.Type]
	if cost == 0 {
		cost = 1 // default cost
	}

	// Increase cost based on query complexity
	statement := strings.ToUpper(query.Statement)
	
	// Complex SELECT operations
	if query.Type == QueryTypeSelect {
		if strings.Contains(statement, " GROUP BY ") {
			cost *= 3
		}
		if strings.Contains(statement, " ORDER BY ") {
			cost *= 2
		}
		if strings.Contains(statement, " ALLOW FILTERING") {
			cost *= 5 // ALLOW FILTERING is expensive
		}
		if strings.Contains(statement, "COUNT(") {
			cost *= 2
		}
		// Check for secondary index usage
		if strings.Contains(statement, " WHERE ") && !strings.Contains(statement, " PARTITION KEY ") {
			cost *= 2
		}
	}

	// Batch operations
	if query.Type == QueryTypeBatch {
		// Count number of statements in batch
		batchCount := strings.Count(statement, ";")
		if batchCount > 1 {
			cost *= batchCount
		}
	}

	// Materialized views are expensive
	if query.Type == QueryTypeCreateMaterializedView || query.Type == QueryTypeDropMaterializedView {
		cost *= 3
	}

	return cost
}

// GetFrameOpcode returns the opcode from a packet
func (cp *CassandraProtocol) GetFrameOpcode(packet []byte) (CassandraOpcode, error) {
	if len(packet) < 5 {
		return 0, fmt.Errorf("packet too short")
	}
	return CassandraOpcode(packet[4]), nil
}

// IsQueryFrame checks if the frame contains a query
func (cp *CassandraProtocol) IsQueryFrame(packet []byte) bool {
	opcode, err := cp.GetFrameOpcode(packet)
	if err != nil {
		return false
	}
	return opcode == OpcodeQuery || opcode == OpcodePrepare || opcode == OpcodeExecute || opcode == OpcodeBatch
}

// GetProtocolVersion returns the protocol version from a packet
func (cp *CassandraProtocol) GetProtocolVersion(packet []byte) (int, error) {
	if len(packet) < 1 {
		return 0, fmt.Errorf("packet too short")
	}
	return int(packet[0] & 0x7F), nil // Remove direction bit
}

// ExtractStreamID extracts the stream ID from a packet
func (cp *CassandraProtocol) ExtractStreamID(packet []byte) (uint16, error) {
	if len(packet) < 4 {
		return 0, fmt.Errorf("packet too short")
	}
	return binary.BigEndian.Uint16(packet[2:4]), nil
}