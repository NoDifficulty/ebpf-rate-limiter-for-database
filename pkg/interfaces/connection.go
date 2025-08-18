package interfaces

import (
	"net"
	"time"
)

// Connection represents a database connection
type Connection struct {
	ID         string
	ClientAddr net.Addr
	ServerAddr net.Addr
	Protocol   string
	StartTime  time.Time
}

// ConnectionRequest represents a pending connection request
type ConnectionRequest struct {
	ID          string
	ClientAddr  net.Addr
	ServerAddr  net.Addr
	Protocol    string
	Timestamp   time.Time
	TimeoutChan chan error
}

// ConnectionManager interface for managing database connections
type ConnectionManager interface {
	// CanAcceptConnection checks if a new connection can be accepted
	CanAcceptConnection(clientAddr net.Addr) (bool, error)

	// RegisterConnection registers a new connection
	RegisterConnection(conn Connection) error

	// UnregisterConnection removes a connection
	UnregisterConnection(connID string) error

	// GetActiveConnections returns the current number of active connections
	GetActiveConnections() int

	// GetQueueLength returns the current queue length
	GetQueueLength() int

	// GetConnectionsByProtocol returns connections filtered by protocol
	GetConnectionsByProtocol(protocol string) []Connection

	// SetMaxConnections updates the maximum connection limit
	SetMaxConnections(max int)

	// GetMaxConnections returns the current maximum connection limit
	GetMaxConnections() int
}