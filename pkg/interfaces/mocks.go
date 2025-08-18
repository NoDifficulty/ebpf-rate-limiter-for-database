package interfaces

import (
	"context"
	"net"
	"sync"
	"time"
)

// MockDatabaseProtocol provides a mock implementation of DatabaseProtocol interface
type MockDatabaseProtocol struct {
	IdentifyFunc               func(packet []byte) bool
	IsConnectionRequestFunc    func(packet []byte) bool
	IsConnectionCloseFunc      func(packet []byte) bool
	BuildErrorResponseFunc     func(errorCode ErrorCode) []byte
	NameFunc                   func() string
}

func (m *MockDatabaseProtocol) Identify(packet []byte) bool {
	if m.IdentifyFunc != nil {
		return m.IdentifyFunc(packet)
	}
	return false
}

func (m *MockDatabaseProtocol) IsConnectionRequest(packet []byte) bool {
	if m.IsConnectionRequestFunc != nil {
		return m.IsConnectionRequestFunc(packet)
	}
	return false
}

func (m *MockDatabaseProtocol) IsConnectionClose(packet []byte) bool {
	if m.IsConnectionCloseFunc != nil {
		return m.IsConnectionCloseFunc(packet)
	}
	return false
}

func (m *MockDatabaseProtocol) BuildErrorResponse(errorCode ErrorCode) []byte {
	if m.BuildErrorResponseFunc != nil {
		return m.BuildErrorResponseFunc(errorCode)
	}
	return []byte("mock error response")
}

func (m *MockDatabaseProtocol) Name() string {
	if m.NameFunc != nil {
		return m.NameFunc()
	}
	return "mock"
}

// MockConnectionManager provides a mock implementation of ConnectionManager interface
type MockConnectionManager struct {
	connections      map[string]Connection
	activeCount      int
	queueLength      int
	mu               sync.RWMutex
	
	CanAcceptFunc    func(clientAddr net.Addr) (bool, error)
	RegisterFunc     func(conn Connection) error
	UnregisterFunc   func(connID string) error
}

func NewMockConnectionManager() *MockConnectionManager {
	return &MockConnectionManager{
		connections: make(map[string]Connection),
	}
}

func (m *MockConnectionManager) CanAcceptConnection(clientAddr net.Addr) (bool, error) {
	if m.CanAcceptFunc != nil {
		return m.CanAcceptFunc(clientAddr)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.activeCount < 100, nil // Default limit for testing
}

func (m *MockConnectionManager) RegisterConnection(conn Connection) error {
	if m.RegisterFunc != nil {
		return m.RegisterFunc(conn)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.connections[conn.ID()] = conn
	m.activeCount++
	return nil
}

func (m *MockConnectionManager) UnregisterConnection(connID string) error {
	if m.UnregisterFunc != nil {
		return m.UnregisterFunc(connID)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.connections[connID]; exists {
		delete(m.connections, connID)
		m.activeCount--
	}
	return nil
}

func (m *MockConnectionManager) GetActiveConnections() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.activeCount
}

func (m *MockConnectionManager) GetQueueLength() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.queueLength
}

// SetQueueLength allows tests to set the queue length
func (m *MockConnectionManager) SetQueueLength(length int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queueLength = length
}

// MockResourceMonitor provides a mock implementation of ResourceMonitor interface
type MockResourceMonitor struct {
	cpuUsage         float64
	memoryUsage      float64
	maxConnections   int
	isRunning        bool
	
	GetCPUUsageFunc    func() (float64, error)
	GetMemoryUsageFunc func() (float64, error)
	CalculateMaxFunc   func() (int, error)
}

func NewMockResourceMonitor() *MockResourceMonitor {
	return &MockResourceMonitor{
		cpuUsage:       50.0,
		memoryUsage:    60.0,
		maxConnections: 1000,
	}
}

func (m *MockResourceMonitor) GetCPUUsage() (float64, error) {
	if m.GetCPUUsageFunc != nil {
		return m.GetCPUUsageFunc()
	}
	return m.cpuUsage, nil
}

func (m *MockResourceMonitor) GetMemoryUsage() (float64, error) {
	if m.GetMemoryUsageFunc != nil {
		return m.GetMemoryUsageFunc()
	}
	return m.memoryUsage, nil
}

func (m *MockResourceMonitor) CalculateMaxConnections() (int, error) {
	if m.CalculateMaxFunc != nil {
		return m.CalculateMaxFunc()
	}
	return m.maxConnections, nil
}

func (m *MockResourceMonitor) Start(ctx context.Context) error {
	m.isRunning = true
	return nil
}

func (m *MockResourceMonitor) Stop() error {
	m.isRunning = false
	return nil
}

func (m *MockResourceMonitor) IsRunning() bool {
	return m.isRunning
}

// SetCPUUsage allows tests to set CPU usage
func (m *MockResourceMonitor) SetCPUUsage(usage float64) {
	m.cpuUsage = usage
}

// SetMemoryUsage allows tests to set memory usage
func (m *MockResourceMonitor) SetMemoryUsage(usage float64) {
	m.memoryUsage = usage
}

// MockConnection provides a mock implementation of Connection interface
type MockConnection struct {
	id         string
	clientAddr net.Addr
	serverAddr net.Addr
	protocol   string
	createdAt  time.Time
	isActive   bool
}

func NewMockConnection(id string) *MockConnection {
	return &MockConnection{
		id:        id,
		createdAt: time.Now(),
		isActive:  true,
	}
}

func (m *MockConnection) ID() string {
	return m.id
}

func (m *MockConnection) ClientAddr() net.Addr {
	return m.clientAddr
}

func (m *MockConnection) ServerAddr() net.Addr {
	return m.serverAddr
}

func (m *MockConnection) Protocol() string {
	return m.protocol
}

func (m *MockConnection) CreatedAt() time.Time {
	return m.createdAt
}

func (m *MockConnection) IsActive() bool {
	return m.isActive
}

func (m *MockConnection) Close() error {
	m.isActive = false
	return nil
}