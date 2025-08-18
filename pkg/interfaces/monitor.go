package interfaces

import (
	"context"
	"time"
)

// ResourceMonitor interface for monitoring system resources
type ResourceMonitor interface {
	// GetCPUUsage returns the current CPU usage percentage
	GetCPUUsage() (float64, error)

	// GetMemoryUsage returns the current memory usage percentage
	GetMemoryUsage() (float64, error)

	// CalculateMaxConnections calculates the recommended maximum connections
	// based on current resource usage
	CalculateMaxConnections() (int, error)

	// Start begins resource monitoring
	Start(ctx context.Context) error

	// Stop stops resource monitoring
	Stop() error

	// GetResourceStats returns detailed resource statistics
	GetResourceStats() (ResourceStats, error)

	// SetThresholds updates resource thresholds
	SetThresholds(thresholds ResourceThresholds) error

	// GetThresholds returns current resource thresholds
	GetThresholds() ResourceThresholds
}

// ResourceStats represents detailed resource statistics
type ResourceStats struct {
	CPUUsage           float64
	MemoryUsage        float64
	CPUCores           int
	TotalMemory        uint64
	AvailableMemory    uint64
	LoadAverage        float64
	Timestamp          time.Time
	RecommendedMaxConn int
}

// ResourceThresholds defines resource usage thresholds
type ResourceThresholds struct {
	CPUThreshold    float64       // CPU usage threshold percentage
	MemoryThreshold float64       // Memory usage threshold percentage
	BaseConnections int           // Base number of connections
	MaxConnections  int           // Maximum number of connections
	UpdateInterval  time.Duration // Interval for updating calculations
}