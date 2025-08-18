package mongodb

import (
	"encoding/binary"
	"fmt"
	"strings"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// MongoDBProtocol implements the DatabaseProtocol interface for MongoDB
type MongoDBProtocol struct {
	config *Config
}

// Config represents MongoDB protocol configuration
type Config struct {
	DefaultPort       uint16        `json:"default_port"`
	MaxBSONSize       int           `json:"max_bson_size"`
	HandshakeTimeout  time.Duration `json:"handshake_timeout"`
	ClusterMode       bool          `json:"cluster_mode"`
	MongosEnabled     bool          `json:"mongos_enabled"`
	MaxConnPerMongos  int           `json:"max_conn_per_mongos"`
	ShardingEnabled   bool          `json:"sharding_enabled"`
}

// NewMongoDBProtocol creates a new MongoDB protocol handler
func NewMongoDBProtocol(config *Config) *MongoDBProtocol {
	if config == nil {
		config = DefaultConfig()
	}
	return &MongoDBProtocol{
		config: config,
	}
}

// DefaultConfig returns the default MongoDB configuration
func DefaultConfig() *Config {
	return &Config{
		DefaultPort:       27017,
		MaxBSONSize:       16777216, // 16MB
		HandshakeTimeout:  10 * time.Second,
		ClusterMode:       true,
		MongosEnabled:     true,
		MaxConnPerMongos:  1000,
		ShardingEnabled:   true,
	}
}

// Name returns the protocol name
func (p *MongoDBProtocol) Name() string {
	return "mongodb"
}

// Identify checks if the packet belongs to MongoDB protocol
func (p *MongoDBProtocol) Identify(packet []byte) bool {
	if len(packet) < 16 {
		return false
	}

	// Check MongoDB Wire Protocol message header
	messageLength := binary.LittleEndian.Uint32(packet[0:4])
	if int(messageLength) != len(packet) {
		return false
	}

	// Check if message length is reasonable (not too large or too small)
	if messageLength < 16 || messageLength > uint32(p.config.MaxBSONSize) {
		return false
	}

	// Check operation codes
	opCode := binary.LittleEndian.Uint32(packet[12:16])
	return p.isValidOpCode(opCode)
}

// IsConnectionRequest checks if the packet is a connection request
func (p *MongoDBProtocol) IsConnectionRequest(packet []byte) bool {
	if len(packet) < 20 {
		return false
	}

	// Check if this is an OP_MSG with isMaster/hello command
	opCode := binary.LittleEndian.Uint32(packet[12:16])
	if opCode == OpMsgOpCode {
		return p.containsHandshakeCommand(packet[16:])
	}

	// Check for legacy OP_QUERY with isMaster
	if opCode == OpQueryOpCode {
		return p.containsLegacyHandshakeCommand(packet[16:])
	}

	return false
}

// IsConnectionClose checks if the packet is a connection close request
func (p *MongoDBProtocol) IsConnectionClose(packet []byte) bool {
	if len(packet) < 16 {
		return false
	}

	// MongoDB doesn't have an explicit close command in the protocol
	// Connection close is handled at the TCP level
	// However, we can detect logout commands or admin shutdown commands
	opCode := binary.LittleEndian.Uint32(packet[12:16])
	
	if opCode == OpMsgOpCode {
		return p.containsCloseCommand(packet[16:])
	}

	return false
}

// BuildErrorResponse builds a MongoDB-specific error response
func (p *MongoDBProtocol) BuildErrorResponse(errorCode interfaces.ErrorCode) []byte {
	var mongoError MongoError
	
	switch errorCode {
	case interfaces.ErrorCodeMaxConnectionsReached:
		mongoError = MongoError{
			Code:    18, // TooManyConnections
			Message: "too many connections",
		}
	case interfaces.ErrorCodeQueueTimeout:
		mongoError = MongoError{
			Code:    50, // ExceededTimeLimit
			Message: "connection request timeout",
		}
	case interfaces.ErrorCodeResourceExhausted:
		mongoError = MongoError{
			Code:    8000, // ResourceExhausted
			Message: "system resources exhausted",
		}
	default:
		mongoError = MongoError{
			Code:    13, // Unauthorized
			Message: "connection rejected",
		}
	}

	return p.buildErrorReply(mongoError)
}

// isValidOpCode checks if the operation code is valid for MongoDB
func (p *MongoDBProtocol) isValidOpCode(opCode uint32) bool {
	validOpCodes := []uint32{
		OpReplyOpCode,    // 1 - OP_REPLY
		OpMsgOpCode,      // 2013 - OP_MSG (MongoDB 3.6+)
		OpQueryOpCode,    // 2004 - OP_QUERY (legacy)
		OpGetMoreOpCode,  // 2005 - OP_GET_MORE (legacy)
		OpInsertOpCode,   // 2002 - OP_INSERT (legacy)
		OpUpdateOpCode,   // 2001 - OP_UPDATE (legacy)
		OpDeleteOpCode,   // 2006 - OP_DELETE (legacy)
		OpKillCursorsOpCode, // 2007 - OP_KILL_CURSORS (legacy)
	}

	for _, validOp := range validOpCodes {
		if opCode == validOp {
			return true
		}
	}
	return false
}

// containsHandshakeCommand checks for isMaster/hello commands in OP_MSG
func (p *MongoDBProtocol) containsHandshakeCommand(payload []byte) bool {
	if len(payload) < 4 {
		return false
	}

	// Parse OP_MSG sections
	sections := p.parseOpMsgSections(payload)
	for _, section := range sections {
		if p.containsHandshakeInBSON(section) {
			return true
		}
	}

	return false
}

// containsLegacyHandshakeCommand checks for isMaster in legacy OP_QUERY
func (p *MongoDBProtocol) containsLegacyHandshakeCommand(payload []byte) bool {
	if len(payload) < 8 {
		return false
	}

	// Skip flags (4 bytes) and collection name
	offset := 4
	
	// Find null terminator for collection name
	for offset < len(payload) && payload[offset] != 0 {
		offset++
	}
	offset++ // Skip null terminator

	if offset >= len(payload) {
		return false
	}

	// Parse query document
	return p.containsHandshakeInBSON(payload[offset:])
}

// containsCloseCommand checks for logout or shutdown commands
func (p *MongoDBProtocol) containsCloseCommand(payload []byte) bool {
	sections := p.parseOpMsgSections(payload)
	for _, section := range sections {
		if p.containsCloseCommandInBSON(section) {
			return true
		}
	}
	return false
}

// containsHandshakeInBSON checks if BSON document contains handshake commands
func (p *MongoDBProtocol) containsHandshakeInBSON(bsonData []byte) bool {
	if len(bsonData) < 4 {
		return false
	}

	// Parse BSON document to look for isMaster or hello fields
	fields := p.extractBSONFields(bsonData)
	
	for fieldName := range fields {
		lowerField := strings.ToLower(fieldName)
		if lowerField == "ismaster" || lowerField == "hello" || lowerField == "ismasterlegacy" {
			return true
		}
	}

	return false
}

// containsCloseCommandInBSON checks if BSON document contains close commands
func (p *MongoDBProtocol) containsCloseCommandInBSON(bsonData []byte) bool {
	if len(bsonData) < 4 {
		return false
	}

	fields := p.extractBSONFields(bsonData)
	
	for fieldName := range fields {
		lowerField := strings.ToLower(fieldName)
		if lowerField == "logout" || lowerField == "shutdown" || lowerField == "killop" {
			return true
		}
	}

	return false
}

// parseOpMsgSections parses OP_MSG sections
func (p *MongoDBProtocol) parseOpMsgSections(payload []byte) [][]byte {
	var sections [][]byte
	
	if len(payload) < 4 {
		return sections
	}

	// Skip flags (4 bytes)
	offset := 4

	for offset < len(payload) {
		if offset+1 >= len(payload) {
			break
		}

		sectionType := payload[offset]
		offset++

		switch sectionType {
		case 0: // Body section
			if offset+4 > len(payload) {
				return sections
			}
			docSize := binary.LittleEndian.Uint32(payload[offset:offset+4])
			if offset+int(docSize) > len(payload) {
				return sections
			}
			sections = append(sections, payload[offset:offset+int(docSize)])
			offset += int(docSize)

		case 1: // Document sequence section
			if offset+4 > len(payload) {
				return sections
			}
			sequenceSize := binary.LittleEndian.Uint32(payload[offset:offset+4])
			if offset+int(sequenceSize) > len(payload) {
				return sections
			}
			// Skip sequence identifier (null-terminated string)
			seqOffset := offset + 4
			for seqOffset < offset+int(sequenceSize) && payload[seqOffset] != 0 {
				seqOffset++
			}
			seqOffset++ // Skip null terminator
			
			// Parse documents in sequence
			for seqOffset < offset+int(sequenceSize) {
				if seqOffset+4 > len(payload) {
					break
				}
				docSize := binary.LittleEndian.Uint32(payload[seqOffset:seqOffset+4])
				if seqOffset+int(docSize) > len(payload) {
					break
				}
				sections = append(sections, payload[seqOffset:seqOffset+int(docSize)])
				seqOffset += int(docSize)
			}
			offset += int(sequenceSize)

		default:
			// Unknown section type, break parsing
			return sections
		}
	}

	return sections
}

// extractBSONFields extracts field names from BSON document
func (p *MongoDBProtocol) extractBSONFields(bsonData []byte) map[string]interface{} {
	fields := make(map[string]interface{})
	
	if len(bsonData) < 4 {
		return fields
	}

	docSize := binary.LittleEndian.Uint32(bsonData[0:4])
	if int(docSize) > len(bsonData) {
		return fields
	}

	offset := 4
	for offset < int(docSize)-1 {
		if offset >= len(bsonData) {
			break
		}

		elementType := bsonData[offset]
		offset++

		// Extract field name (null-terminated string)
		nameStart := offset
		for offset < len(bsonData) && bsonData[offset] != 0 {
			offset++
		}
		
		if offset >= len(bsonData) {
			break
		}

		fieldName := string(bsonData[nameStart:offset])
		offset++ // Skip null terminator

		// Skip value based on type
		valueSize := p.getBSONValueSize(elementType, bsonData[offset:])
		if valueSize < 0 || offset+valueSize > len(bsonData) {
			break
		}

		fields[fieldName] = nil // We only need field names
		offset += valueSize
	}

	return fields
}

// getBSONValueSize returns the size of a BSON value based on its type
func (p *MongoDBProtocol) getBSONValueSize(elementType byte, data []byte) int {
	switch elementType {
	case 0x01: // double
		return 8
	case 0x02: // string
		if len(data) < 4 {
			return -1
		}
		stringLen := binary.LittleEndian.Uint32(data[0:4])
		return 4 + int(stringLen)
	case 0x03, 0x04: // document, array
		if len(data) < 4 {
			return -1
		}
		docLen := binary.LittleEndian.Uint32(data[0:4])
		return int(docLen)
	case 0x05: // binary
		if len(data) < 5 {
			return -1
		}
		binLen := binary.LittleEndian.Uint32(data[0:4])
		return 5 + int(binLen)
	case 0x07: // ObjectId
		return 12
	case 0x08: // boolean
		return 1
	case 0x09, 0x11: // datetime, timestamp
		return 8
	case 0x0A: // null
		return 0
	case 0x10: // int32
		return 4
	case 0x12: // int64
		return 8
	default:
		return -1
	}
}