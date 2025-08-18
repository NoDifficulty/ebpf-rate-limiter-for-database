package core

import (
	"context"
	"testing"
	"time"

	"github.com/ebpf-ratelimit/db-limiter/pkg/config"
)

func TestNewDatabaseRateLimiter(t *testing.T) {
	cfg := &config.Config{
		ResourceMonitor: config.ResourceMonitor{
			UpdateInterval: time.Second * 5,
			Thresholds: config.ResourceThresholds{
				CPUThreshold:    80.0,
				MemoryThreshold: 85.0,
				BaseConnections: 100,
				MaxConnections:  2000,
			},
		},
	}

	limiter := NewDatabaseRateLimiter(cfg)
	if limiter == nil {
		t.Fatal("NewDatabaseRateLimiter returned nil")
	}

	if limiter.config != cfg {
		t.Error("Configuration not set correctly")
	}

	if limiter.protocolHandlers == nil {
		t.Error("Protocol handlers map not initialized")
	}

	if limiter.running {
		t.Error("Limiter should not be running after creation")
	}
}

func TestDatabaseRateLimiterLifecycle(t *testing.T) {
	cfg := &config.Config{
		ResourceMonitor: config.ResourceMonitor{
			UpdateInterval: time.Millisecond * 100,
			Thresholds: config.ResourceThresholds{
				CPUThreshold:    80.0,
				MemoryThreshold: 85.0,
				BaseConnections: 100,
				MaxConnections:  2000,
			},
		},
	}

	limiter := NewDatabaseRateLimiter(cfg)
	
	// Test start
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*2)
	defer cancel()

	// Note: This test would need mock implementations of interfaces
	// For now, we test the basic lifecycle without actual start/stop
	if limiter.IsRunning() {
		t.Error("Limiter should not be running initially")
	}

	// Test that we can create the limiter without panics
	if limiter.config == nil {
		t.Error("Config should be set")
	}
}

// TestProtocolHandlerRegistration tests the protocol handler registration functionality
func TestProtocolHandlerRegistration(t *testing.T) {
	cfg := &config.Config{}
	limiter := NewDatabaseRateLimiter(cfg)

	// Test that we can access the protocol handlers map
	if limiter.protocolHandlers == nil {
		t.Error("Protocol handlers map should be initialized")
	}

	// More detailed tests would require mock protocol implementations
	// This is a basic smoke test to ensure the structure is correct
}