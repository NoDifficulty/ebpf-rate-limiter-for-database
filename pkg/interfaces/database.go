package interfaces

import (
	"net"
)

// DatabaseProtocol defines the interface for database protocol handlers
type DatabaseProtocol interface {
	// Identify checks if the packet belongs to this protocol
	Identify(packet []byte) bool

	// IsConnectionRequest checks if the packet is a connection request
	IsConnectionRequest(packet []byte) bool

	// IsConnectionClose checks if the packet is a connection close request
	IsConnectionClose(packet []byte) bool

	// BuildErrorResponse builds a protocol-specific error response
	BuildErrorResponse(errorCode ErrorCode) []byte

	// Name returns the protocol name
	Name() string
}

// ErrorCode represents different types of errors
type ErrorCode int

const (
	ErrorCodeNone ErrorCode = iota

	// Connection related errors
	ErrorCodeMaxConnectionsReached
	ErrorCodeQueueFull
	ErrorCodeQueueTimeout
	ErrorCodeResourceExhausted

	// System errors
	ErrorCodeSystemError
	ErrorCodeProtocolError
	ErrorCodeConfigError
)

// ErrorMessages maps error codes to human-readable messages
var ErrorMessages = map[ErrorCode]string{
	ErrorCodeMaxConnectionsReached: "Maximum connections reached",
	ErrorCodeQueueFull:            "Connection queue is full",
	ErrorCodeQueueTimeout:         "Connection request timeout",
	ErrorCodeResourceExhausted:    "System resources exhausted",
	ErrorCodeSystemError:          "Internal system error",
	ErrorCodeProtocolError:        "Protocol parsing error",
	ErrorCodeConfigError:          "Configuration error",
}