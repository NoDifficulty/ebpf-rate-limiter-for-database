package redis

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// RedisProtocol implements the DatabaseProtocol interface for Redis
type RedisProtocol struct {
	config *Config
}

// Config represents Redis protocol configuration
type Config struct {
	DefaultPort       uint16        `json:"default_port"`
	MaxCommandLength  int           `json:"max_command_length"`
	PingInterval      time.Duration `json:"ping_interval"`
	ClusterMode       bool          `json:"cluster_mode"`
	ClusterEnabled    bool          `json:"cluster_enabled"`
	MaxKeyLength      int           `json:"max_key_length"`
	MaxValueLength    int           `json:"max_value_length"`
	SupportedVersions []string      `json:"supported_versions"`
}

// NewRedisProtocol creates a new Redis protocol handler
func NewRedisProtocol(config *Config) *RedisProtocol {
	if config == nil {
		config = DefaultConfig()
	}
	return &RedisProtocol{
		config: config,
	}
}

// DefaultConfig returns the default Redis configuration
func DefaultConfig() *Config {
	return &Config{
		DefaultPort:       6379,
		MaxCommandLength:  512000000, // 512MB
		PingInterval:      30 * time.Second,
		ClusterMode:       true,
		ClusterEnabled:    true,
		MaxKeyLength:      512000000, // 512MB
		MaxValueLength:    512000000, // 512MB
		SupportedVersions: []string{"6.0", "6.2", "7.0", "7.2"},
	}
}

// Name returns the protocol name
func (p *RedisProtocol) Name() string {
	return "redis"
}

// Identify checks if the packet belongs to Redis protocol (RESP)
func (p *RedisProtocol) Identify(packet []byte) bool {
	if len(packet) == 0 {
		return false
	}

	// Check RESP protocol identifiers
	firstByte := packet[0]
	switch firstByte {
	case '+': // Simple String
		return p.isValidSimpleString(packet)
	case '-': // Error
		return p.isValidError(packet)
	case ':': // Integer
		return p.isValidInteger(packet)
	case '$': // Bulk String
		return p.isValidBulkString(packet)
	case '*': // Array
		return p.isValidArray(packet)
	case '_': // Null (RESP3)
		return len(packet) >= 3 && packet[1] == '\r' && packet[2] == '\n'
	case '#': // Boolean (RESP3)
		return p.isValidBoolean(packet)
	case ',': // Double (RESP3)
		return p.isValidDouble(packet)
	case '(': // Big Number (RESP3)
		return p.isValidBigNumber(packet)
	case '!': // Bulk Error (RESP3)
		return p.isValidBulkError(packet)
	case '=': // Verbatim String (RESP3)
		return p.isValidVerbatimString(packet)
	case '%': // Map (RESP3)
		return p.isValidMap(packet)
	case '~': // Set (RESP3)
		return p.isValidSet(packet)
	case '>': // Push (RESP3)
		return p.isValidPush(packet)
	default:
		return false
	}
}

// IsConnectionRequest checks if the packet is a connection request
func (p *RedisProtocol) IsConnectionRequest(packet []byte) bool {
	if !p.Identify(packet) {
		return false
	}

	// Parse the command
	command, err := p.parseCommand(packet)
	if err != nil {
		return false
	}

	if len(command.Args) == 0 {
		return false
	}

	// Check for common connection-establishing commands
	cmdName := strings.ToUpper(string(command.Args[0]))
	connectionCommands := []string{
		"AUTH",     // Authentication
		"HELLO",    // RESP3 handshake
		"CLIENT",   // Client operations
		"PING",     // Keep-alive/connectivity test
		"SELECT",   // Database selection
		"CLUSTER",  // Cluster commands
	}

	for _, connCmd := range connectionCommands {
		if cmdName == connCmd {
			return true
		}
	}

	// Check for AUTH command specifically
	if cmdName == "AUTH" {
		return true
	}

	// Check for HELLO command (RESP3)
	if cmdName == "HELLO" {
		return true
	}

	// Check for CLIENT SETNAME or similar
	if cmdName == "CLIENT" && len(command.Args) > 1 {
		subCmd := strings.ToUpper(string(command.Args[1]))
		return subCmd == "SETNAME" || subCmd == "SETINFO"
	}

	return false
}

// IsConnectionClose checks if the packet is a connection close request
func (p *RedisProtocol) IsConnectionClose(packet []byte) bool {
	if !p.Identify(packet) {
		return false
	}

	command, err := p.parseCommand(packet)
	if err != nil || len(command.Args) == 0 {
		return false
	}

	cmdName := strings.ToUpper(string(command.Args[0]))
	
	// Check for explicit close commands
	closeCommands := []string{
		"QUIT",     // Explicit close
		"SHUTDOWN", // Server shutdown
	}

	for _, closeCmd := range closeCommands {
		if cmdName == closeCmd {
			return true
		}
	}

	// Check for CLIENT KILL
	if cmdName == "CLIENT" && len(command.Args) > 1 {
		subCmd := strings.ToUpper(string(command.Args[1]))
		return subCmd == "KILL"
	}

	return false
}

// BuildErrorResponse builds a Redis-specific error response
func (p *RedisProtocol) BuildErrorResponse(errorCode interfaces.ErrorCode) []byte {
	var message string

	switch errorCode {
	case interfaces.ErrorCodeMaxConnectionsReached:
		message = "ERR max number of clients reached"
	case interfaces.ErrorCodeQueueTimeout:
		message = "ERR connection timeout"
	case interfaces.ErrorCodeResourceExhausted:
		message = "ERR server resources exhausted"
	case interfaces.ErrorCodeQueueFull:
		message = "ERR connection queue is full"
	default:
		message = "ERR connection rejected"
	}

	// Build RESP error response
	return []byte(fmt.Sprintf("-%s\r\n", message))
}

// parseCommand parses a Redis command from RESP data
func (p *RedisProtocol) parseCommand(packet []byte) (*RedisCommand, error) {
	if len(packet) == 0 {
		return nil, fmt.Errorf("empty packet")
	}

	// Handle different RESP types
	switch packet[0] {
	case '*': // Array (most common for commands)
		return p.parseArrayCommand(packet)
	case '+': // Simple string (inline commands)
		return p.parseInlineCommand(packet)
	default:
		return nil, fmt.Errorf("unsupported command format")
	}
}

// parseArrayCommand parses array-based Redis commands
func (p *RedisProtocol) parseArrayCommand(packet []byte) (*RedisCommand, error) {
	if len(packet) < 4 || packet[0] != '*' {
		return nil, fmt.Errorf("invalid array format")
	}

	// Find the end of array length
	crlfPos := bytes.Index(packet[1:], []byte("\r\n"))
	if crlfPos == -1 {
		return nil, fmt.Errorf("malformed array length")
	}

	// Parse array length
	arrayLenStr := string(packet[1 : crlfPos+1])
	arrayLen, err := strconv.Atoi(arrayLenStr)
	if err != nil {
		return nil, fmt.Errorf("invalid array length: %v", err)
	}

	if arrayLen <= 0 {
		return nil, fmt.Errorf("invalid array length: %d", arrayLen)
	}

	command := &RedisCommand{
		Args: make([][]byte, 0, arrayLen),
	}

	offset := crlfPos + 3 // Skip "*<len>\r\n"
	
	for i := 0; i < arrayLen; i++ {
		if offset >= len(packet) {
			return nil, fmt.Errorf("incomplete array data")
		}

		if packet[offset] != '$' {
			return nil, fmt.Errorf("expected bulk string at position %d", i)
		}

		// Find bulk string length
		crlfPos = bytes.Index(packet[offset+1:], []byte("\r\n"))
		if crlfPos == -1 {
			return nil, fmt.Errorf("malformed bulk string length")
		}

		bulkLenStr := string(packet[offset+1 : offset+1+crlfPos])
		bulkLen, err := strconv.Atoi(bulkLenStr)
		if err != nil {
			return nil, fmt.Errorf("invalid bulk string length: %v", err)
		}

		if bulkLen < 0 {
			// Null bulk string
			command.Args = append(command.Args, nil)
			offset += crlfPos + 5 // Skip "$-1\r\n"
			continue
		}

		// Skip to bulk string data
		offset += crlfPos + 3 // Skip "$<len>\r\n"

		if offset+bulkLen+2 > len(packet) {
			return nil, fmt.Errorf("incomplete bulk string data")
		}

		// Extract bulk string data
		data := make([]byte, bulkLen)
		copy(data, packet[offset:offset+bulkLen])
		command.Args = append(command.Args, data)

		offset += bulkLen + 2 // Skip data + "\r\n"
	}

	return command, nil
}

// parseInlineCommand parses inline Redis commands (simple strings)
func (p *RedisProtocol) parseInlineCommand(packet []byte) (*RedisCommand, error) {
	if len(packet) < 3 || packet[0] != '+' {
		return nil, fmt.Errorf("invalid simple string format")
	}

	// Find CRLF
	crlfPos := bytes.Index(packet[1:], []byte("\r\n"))
	if crlfPos == -1 {
		return nil, fmt.Errorf("malformed simple string")
	}

	commandLine := string(packet[1 : crlfPos+1])
	parts := strings.Fields(commandLine)

	command := &RedisCommand{
		Args: make([][]byte, len(parts)),
	}

	for i, part := range parts {
		command.Args[i] = []byte(part)
	}

	return command, nil
}

// RESP validation functions

func (p *RedisProtocol) isValidSimpleString(packet []byte) bool {
	if len(packet) < 3 || packet[0] != '+' {
		return false
	}
	return bytes.Contains(packet[1:], []byte("\r\n"))
}

func (p *RedisProtocol) isValidError(packet []byte) bool {
	if len(packet) < 3 || packet[0] != '-' {
		return false
	}
	return bytes.Contains(packet[1:], []byte("\r\n"))
}

func (p *RedisProtocol) isValidInteger(packet []byte) bool {
	if len(packet) < 3 || packet[0] != ':' {
		return false
	}
	crlfPos := bytes.Index(packet[1:], []byte("\r\n"))
	if crlfPos == -1 {
		return false
	}
	_, err := strconv.ParseInt(string(packet[1:crlfPos+1]), 10, 64)
	return err == nil
}

func (p *RedisProtocol) isValidBulkString(packet []byte) bool {
	if len(packet) < 4 || packet[0] != '$' {
		return false
	}
	
	crlfPos := bytes.Index(packet[1:], []byte("\r\n"))
	if crlfPos == -1 {
		return false
	}
	
	length, err := strconv.Atoi(string(packet[1 : crlfPos+1]))
	if err != nil {
		return false
	}
	
	if length == -1 {
		// Null bulk string
		return len(packet) >= crlfPos+3
	}
	
	expectedLen := crlfPos + 5 + length // "$<len>\r\n<data>\r\n"
	return len(packet) >= expectedLen
}

func (p *RedisProtocol) isValidArray(packet []byte) bool {
	if len(packet) < 4 || packet[0] != '*' {
		return false
	}
	
	crlfPos := bytes.Index(packet[1:], []byte("\r\n"))
	if crlfPos == -1 {
		return false
	}
	
	arrayLen, err := strconv.Atoi(string(packet[1 : crlfPos+1]))
	if err != nil {
		return false
	}
	
	if arrayLen == -1 {
		// Null array
		return len(packet) >= crlfPos+3
	}
	
	// Basic validation - just check if we have reasonable structure
	return arrayLen >= 0 && len(packet) > crlfPos+3
}

// RESP3 validation functions

func (p *RedisProtocol) isValidBoolean(packet []byte) bool {
	if len(packet) < 4 || packet[0] != '#' {
		return false
	}
	if packet[1] != 't' && packet[1] != 'f' {
		return false
	}
	return bytes.HasPrefix(packet[2:], []byte("\r\n"))
}

func (p *RedisProtocol) isValidDouble(packet []byte) bool {
	if len(packet) < 3 || packet[0] != ',' {
		return false
	}
	crlfPos := bytes.Index(packet[1:], []byte("\r\n"))
	if crlfPos == -1 {
		return false
	}
	_, err := strconv.ParseFloat(string(packet[1:crlfPos+1]), 64)
	return err == nil
}

func (p *RedisProtocol) isValidBigNumber(packet []byte) bool {
	if len(packet) < 3 || packet[0] != '(' {
		return false
	}
	crlfPos := bytes.Index(packet[1:], []byte("\r\n"))
	if crlfPos == -1 {
		return false
	}
	// Just check if it's numeric
	numStr := string(packet[1 : crlfPos+1])
	for _, char := range numStr {
		if char < '0' || char > '9' {
			if char != '-' && char != '+' {
				return false
			}
		}
	}
	return true
}

func (p *RedisProtocol) isValidBulkError(packet []byte) bool {
	return p.isValidBulkString(packet) && packet[0] == '!'
}

func (p *RedisProtocol) isValidVerbatimString(packet []byte) bool {
	if len(packet) < 4 || packet[0] != '=' {
		return false
	}
	return p.isValidBulkString(bytes.Replace(packet, []byte("="), []byte("$"), 1))
}

func (p *RedisProtocol) isValidMap(packet []byte) bool {
	if len(packet) < 4 || packet[0] != '%' {
		return false
	}
	return p.isValidArray(bytes.Replace(packet, []byte("%"), []byte("*"), 1))
}

func (p *RedisProtocol) isValidSet(packet []byte) bool {
	if len(packet) < 4 || packet[0] != '~' {
		return false
	}
	return p.isValidArray(bytes.Replace(packet, []byte("~"), []byte("*"), 1))
}

func (p *RedisProtocol) isValidPush(packet []byte) bool {
	if len(packet) < 4 || packet[0] != '>' {
		return false
	}
	return p.isValidArray(bytes.Replace(packet, []byte(">"), []byte("*"), 1))
}

// GetCommandName extracts the command name from a Redis command
func (p *RedisProtocol) GetCommandName(packet []byte) (string, error) {
	command, err := p.parseCommand(packet)
	if err != nil {
		return "", err
	}
	
	if len(command.Args) == 0 {
		return "", fmt.Errorf("empty command")
	}
	
	return strings.ToUpper(string(command.Args[0])), nil
}

// IsClusterCommand checks if the command is cluster-related
func (p *RedisProtocol) IsClusterCommand(packet []byte) bool {
	cmdName, err := p.GetCommandName(packet)
	if err != nil {
		return false
	}

	clusterCommands := []string{
		"CLUSTER",
		"ASKING",
		"READONLY",
		"READWRITE",
	}

	for _, clusterCmd := range clusterCommands {
		if cmdName == clusterCmd {
			return true
		}
	}

	return false
}

// ExtractKey extracts the key from a Redis command for routing
func (p *RedisProtocol) ExtractKey(packet []byte) (string, error) {
	command, err := p.parseCommand(packet)
	if err != nil {
		return "", err
	}

	if len(command.Args) == 0 {
		return "", fmt.Errorf("empty command")
	}

	cmdName := strings.ToUpper(string(command.Args[0]))
	
	// Commands with key as first argument
	singleKeyCommands := map[string]bool{
		"GET": true, "SET": true, "DEL": true, "EXISTS": true,
		"INCR": true, "DECR": true, "STRLEN": true, "APPEND": true,
		"HGET": true, "HSET": true, "HDEL": true, "HLEN": true,
		"LPUSH": true, "RPUSH": true, "LPOP": true, "RPOP": true,
		"SADD": true, "SREM": true, "SISMEMBER": true, "SCARD": true,
		"ZADD": true, "ZREM": true, "ZSCORE": true, "ZCARD": true,
		"TTL": true, "EXPIRE": true, "PERSIST": true,
	}

	if singleKeyCommands[cmdName] && len(command.Args) > 1 {
		return string(command.Args[1]), nil
	}

	// Handle special cases
	switch cmdName {
	case "MGET", "MSET":
		if len(command.Args) > 1 {
			return string(command.Args[1]), nil // Use first key for routing
		}
	case "RENAME":
		if len(command.Args) > 1 {
			return string(command.Args[1]), nil // Source key
		}
	}

	return "", fmt.Errorf("no key found in command %s", cmdName)
}