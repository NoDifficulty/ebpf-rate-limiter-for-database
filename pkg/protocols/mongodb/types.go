package mongodb

import (
	"encoding/binary"
	"fmt"
)

// MongoDB Wire Protocol Operation Codes
const (
	OpReplyOpCode       = 1    // OP_REPLY
	OpUpdateOpCode      = 2001 // OP_UPDATE (legacy)
	OpInsertOpCode      = 2002 // OP_INSERT (legacy)
	OpQueryOpCode       = 2004 // OP_QUERY (legacy)
	OpGetMoreOpCode     = 2005 // OP_GET_MORE (legacy)
	OpDeleteOpCode      = 2006 // OP_DELETE (legacy)
	OpKillCursorsOpCode = 2007 // OP_KILL_CURSORS (legacy)
	OpMsgOpCode         = 2013 // OP_MSG (MongoDB 3.6+)
)

// MongoDB Error represents a MongoDB error response
type MongoError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// MongoDBMessage represents a parsed MongoDB wire protocol message
type MongoDBMessage struct {
	Header  MessageHeader `json:"header"`
	Payload []byte        `json:"payload"`
}

// MessageHeader represents the MongoDB wire protocol message header
type MessageHeader struct {
	MessageLength uint32 `json:"message_length"`
	RequestID     uint32 `json:"request_id"`
	ResponseTo    uint32 `json:"response_to"`
	OpCode        uint32 `json:"op_code"`
}

// ConnectionState represents the state of a MongoDB connection
type ConnectionState struct {
	IsAuthenticated bool              `json:"is_authenticated"`
	Username        string            `json:"username"`
	Database        string            `json:"database"`
	IsMongos        bool              `json:"is_mongos"`
	ShardedCluster  bool              `json:"sharded_cluster"`
	ServerInfo      map[string]string `json:"server_info"`
}

// MongosInfo represents information about a mongos instance
type MongosInfo struct {
	Host            string            `json:"host"`
	Port            int               `json:"port"`
	Version         string            `json:"version"`
	ActiveShards    []string          `json:"active_shards"`
	ConfigServers   []string          `json:"config_servers"`
	MaxConnections  int               `json:"max_connections"`
	CurrentConnections int            `json:"current_connections"`
	Metadata        map[string]string `json:"metadata"`
}

// ClusterTopology represents the MongoDB cluster topology
type ClusterTopology struct {
	MongosInstances map[string]*MongosInfo `json:"mongos_instances"`
	ShardInfo       map[string]ShardInfo   `json:"shard_info"`
	ConfigServers   []string               `json:"config_servers"`
	IsSharded       bool                   `json:"is_sharded"`
	LastUpdated     int64                  `json:"last_updated"`
}

// ShardInfo represents information about a shard
type ShardInfo struct {
	ShardID   string   `json:"shard_id"`
	Hosts     []string `json:"hosts"`
	State     string   `json:"state"`
	Tags      map[string]string `json:"tags"`
}

// buildErrorReply builds a MongoDB error reply message
func (p *MongoDBProtocol) buildErrorReply(mongoError MongoError) []byte {
	// Build error document
	errorDoc := fmt.Sprintf(`{
		"ok": 0,
		"errmsg": "%s",
		"code": %d,
		"codeName": "%s"
	}`, mongoError.Message, mongoError.Code, p.getErrorCodeName(mongoError.Code))

	// Calculate document size (including null terminator)
	docSize := len(errorDoc) + 1
	
	// Build message header
	messageSize := 16 + docSize // header + document
	header := make([]byte, 16)
	
	binary.LittleEndian.PutUint32(header[0:4], uint32(messageSize))   // message length
	binary.LittleEndian.PutUint32(header[4:8], 0)                    // request ID
	binary.LittleEndian.PutUint32(header[8:12], 0)                   // response to
	binary.LittleEndian.PutUint32(header[12:16], OpReplyOpCode)      // op code

	// Combine header and document
	message := make([]byte, messageSize)
	copy(message[0:16], header)
	copy(message[16:16+len(errorDoc)], []byte(errorDoc))
	message[messageSize-1] = 0 // null terminator

	return message
}

// getErrorCodeName returns the error code name for a given error code
func (p *MongoDBProtocol) getErrorCodeName(code int) string {
	errorNames := map[int]string{
		13:   "Unauthorized",
		18:   "TooManyConnections",
		50:   "ExceededTimeLimit",
		8000: "ResourceExhausted",
	}
	
	if name, exists := errorNames[code]; exists {
		return name
	}
	return "UnknownError"
}

// ParseMessage parses a MongoDB wire protocol message
func ParseMessage(data []byte) (*MongoDBMessage, error) {
	if len(data) < 16 {
		return nil, fmt.Errorf("message too short for header")
	}

	header := MessageHeader{
		MessageLength: binary.LittleEndian.Uint32(data[0:4]),
		RequestID:     binary.LittleEndian.Uint32(data[4:8]),
		ResponseTo:    binary.LittleEndian.Uint32(data[8:12]),
		OpCode:        binary.LittleEndian.Uint32(data[12:16]),
	}

	if int(header.MessageLength) != len(data) {
		return nil, fmt.Errorf("message length mismatch")
	}

	payload := data[16:]
	
	return &MongoDBMessage{
		Header:  header,
		Payload: payload,
	}, nil
}

// IsHandshakeMessage checks if the message is a handshake message
func (msg *MongoDBMessage) IsHandshakeMessage() bool {
	if msg.Header.OpCode == OpMsgOpCode {
		// Check for isMaster/hello in OP_MSG
		return containsHandshakeFields(msg.Payload)
	}
	
	if msg.Header.OpCode == OpQueryOpCode {
		// Check for isMaster in legacy OP_QUERY
		return containsLegacyHandshakeFields(msg.Payload)
	}
	
	return false
}

// containsHandshakeFields checks if payload contains handshake fields
func containsHandshakeFields(payload []byte) bool {
	// Simplified check for handshake commands
	handshakeCommands := []string{"isMaster", "hello", "ismaster"}
	
	payloadStr := string(payload)
	for _, cmd := range handshakeCommands {
		if containsString(payloadStr, cmd) {
			return true
		}
	}
	
	return false
}

// containsLegacyHandshakeFields checks legacy OP_QUERY for handshake
func containsLegacyHandshakeFields(payload []byte) bool {
	// Skip flags and collection name to get to query document
	if len(payload) < 8 {
		return false
	}
	
	return containsHandshakeFields(payload[8:])
}

// containsString checks if haystack contains needle (case-insensitive)
func containsString(haystack, needle string) bool {
	// Simple case-insensitive search
	haystackLower := make([]byte, len(haystack))
	needleLower := make([]byte, len(needle))
	
	for i, b := range []byte(haystack) {
		if b >= 'A' && b <= 'Z' {
			haystackLower[i] = b + 32
		} else {
			haystackLower[i] = b
		}
	}
	
	for i, b := range []byte(needle) {
		if b >= 'A' && b <= 'Z' {
			needleLower[i] = b + 32
		} else {
			needleLower[i] = b
		}
	}
	
	return contains(haystackLower, needleLower)
}

// contains checks if slice a contains subslice b
func contains(a, b []byte) bool {
	if len(b) == 0 {
		return true
	}
	if len(a) < len(b) {
		return false
	}
	
	for i := 0; i <= len(a)-len(b); i++ {
		if equal(a[i:i+len(b)], b) {
			return true
		}
	}
	return false
}

// equal checks if two byte slices are equal
func equal(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}