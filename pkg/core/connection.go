package core

import (
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/interfaces"
)

// BasicConnectionManager implements the ConnectionManager interface
type BasicConnectionManager struct {
	// Active connections mapped by connection ID
	connections map[string]interfaces.Connection

	// Configuration
	maxConnections int

	// Synchronization
	mu sync.RWMutex

	// Statistics
	totalConnections    int64
	rejectedConnections int64
}

// NewBasicConnectionManager creates a new basic connection manager
func NewBasicConnectionManager(maxConnections int) *BasicConnectionManager {
	return &BasicConnectionManager{
		connections:    make(map[string]interfaces.Connection),
		maxConnections: maxConnections,
	}
}

// CanAcceptConnection checks if a new connection can be accepted
func (cm *BasicConnectionManager) CanAcceptConnection(clientAddr net.Addr) (bool, error) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	currentConnections := len(cm.connections)
	return currentConnections < cm.maxConnections, nil
}

// RegisterConnection registers a new connection
func (cm *BasicConnectionManager) RegisterConnection(conn interfaces.Connection) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if len(cm.connections) >= cm.maxConnections {
		cm.rejectedConnections++
		return fmt.Errorf("maximum connections reached")
	}

	cm.connections[conn.ID] = conn
	cm.totalConnections++
	return nil
}

// UnregisterConnection removes a connection
func (cm *BasicConnectionManager) UnregisterConnection(connID string) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if _, exists := cm.connections[connID]; !exists {
		return fmt.Errorf("connection %s not found", connID)
	}

	delete(cm.connections, connID)
	return nil
}

// GetActiveConnections returns the current number of active connections
func (cm *BasicConnectionManager) GetActiveConnections() int {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return len(cm.connections)
}

// GetQueueLength returns the current queue length (always 0 for basic manager)
func (cm *BasicConnectionManager) GetQueueLength() int {
	return 0
}

// GetConnectionsByProtocol returns connections filtered by protocol
func (cm *BasicConnectionManager) GetConnectionsByProtocol(protocol string) []interfaces.Connection {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	var filtered []interfaces.Connection
	for _, conn := range cm.connections {
		if conn.Protocol == protocol {
			filtered = append(filtered, conn)
		}
	}
	return filtered
}

// SetMaxConnections updates the maximum connection limit
func (cm *BasicConnectionManager) SetMaxConnections(max int) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.maxConnections = max
}

// GetMaxConnections returns the current maximum connection limit
func (cm *BasicConnectionManager) GetMaxConnections() int {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.maxConnections
}

// GetStats returns connection manager statistics
func (cm *BasicConnectionManager) GetStats() ConnectionManagerStats {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	return ConnectionManagerStats{
		ActiveConnections:   len(cm.connections),
		MaxConnections:      cm.maxConnections,
		TotalConnections:    cm.totalConnections,
		RejectedConnections: cm.rejectedConnections,
	}
}

// ConnectionManagerStats represents connection manager statistics
type ConnectionManagerStats struct {
	ActiveConnections   int   `json:"active_connections"`
	MaxConnections      int   `json:"max_connections"`
	TotalConnections    int64 `json:"total_connections"`
	RejectedConnections int64 `json:"rejected_connections"`
}