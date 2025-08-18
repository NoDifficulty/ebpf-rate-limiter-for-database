package config

import (
	"time"
)

// Config represents the main configuration structure
type Config struct {
	Server          ServerConfig          `yaml:"server" json:"server"`
	EBPF            EBPFConfig            `yaml:"ebpf" json:"ebpf"`
	ResourceMonitor ResourceMonitorConfig `yaml:"resource_monitor" json:"resource_monitor"`
	Queue           QueueConfig           `yaml:"queue" json:"queue"`
	Databases       DatabaseConfigs       `yaml:"databases" json:"databases"`
	Logging         LoggingConfig         `yaml:"logging" json:"logging"`
	Metrics         MetricsConfig         `yaml:"metrics" json:"metrics"`
}

// ServerConfig defines server-related configuration
type ServerConfig struct {
	ListenAddress string `yaml:"listen_address" json:"listen_address"`
	MetricsPath   string `yaml:"metrics_path" json:"metrics_path"`
	ReadTimeout   time.Duration `yaml:"read_timeout" json:"read_timeout"`
	WriteTimeout  time.Duration `yaml:"write_timeout" json:"write_timeout"`
}

// EBPFConfig defines eBPF program configuration
type EBPFConfig struct {
	Programs []EBPFProgramConfig `yaml:"programs" json:"programs"`
}

// EBPFProgramConfig defines individual eBPF program configuration
type EBPFProgramConfig struct {
	Name      string `yaml:"name" json:"name"`
	Path      string `yaml:"path" json:"path"`
	Interface string `yaml:"interface" json:"interface"`
	Type      string `yaml:"type" json:"type"` // xdp, tc, socket
}

// ResourceMonitorConfig defines resource monitoring configuration
type ResourceMonitorConfig struct {
	Type           string                `yaml:"type" json:"type"` // cgroup_v2, proc, etc.
	CgroupPath     string                `yaml:"cgroup_path" json:"cgroup_path"`
	UpdateInterval time.Duration         `yaml:"update_interval" json:"update_interval"`
	Thresholds     ResourceThresholds    `yaml:"thresholds" json:"thresholds"`
}

// ResourceThresholds defines resource usage thresholds
type ResourceThresholds struct {
	CPUThreshold    float64       `yaml:"cpu_threshold" json:"cpu_threshold"`
	MemoryThreshold float64       `yaml:"memory_threshold" json:"memory_threshold"`
	BaseConnections int           `yaml:"base_connections" json:"base_connections"`
	MaxConnections  int           `yaml:"max_connections" json:"max_connections"`
	UpdateInterval  time.Duration `yaml:"update_interval" json:"update_interval"`
}

// QueueConfig defines queue management configuration
type QueueConfig struct {
	MaxSize         int           `yaml:"max_size" json:"max_size"`
	DefaultTimeout  time.Duration `yaml:"default_timeout" json:"default_timeout"`
	CleanupInterval time.Duration `yaml:"cleanup_interval" json:"cleanup_interval"`
}

// DatabaseConfigs contains configuration for all supported databases
type DatabaseConfigs struct {
	MySQL   DatabaseConfig `yaml:"mysql" json:"mysql"`
	Redis   DatabaseConfig `yaml:"redis" json:"redis"`
	MongoDB DatabaseConfig `yaml:"mongodb" json:"mongodb"`
}

// DatabaseConfig defines configuration for a specific database type
type DatabaseConfig struct {
	Enabled        bool                   `yaml:"enabled" json:"enabled"`
	Ports          []int                  `yaml:"ports" json:"ports"`
	MaxConnections int                    `yaml:"max_connections" json:"max_connections"`
	ProtocolConfig map[string]interface{} `yaml:"protocol_config" json:"protocol_config"`
}

// LoggingConfig defines logging configuration
type LoggingConfig struct {
	Level  string `yaml:"level" json:"level"`   // debug, info, warn, error
	Format string `yaml:"format" json:"format"` // json, text
	Output string `yaml:"output" json:"output"` // stdout, stderr, file path
}

// MetricsConfig defines metrics collection configuration
type MetricsConfig struct {
	Enabled  bool              `yaml:"enabled" json:"enabled"`
	Interval time.Duration     `yaml:"interval" json:"interval"`
	Labels   map[string]string `yaml:"labels" json:"labels"`
	Port     int               `yaml:"port" json:"port"`
	Path     string            `yaml:"path" json:"path"`
}

// DefaultConfig returns a default configuration
func DefaultConfig() *Config {
	return &Config{
		Server: ServerConfig{
			ListenAddress: "0.0.0.0:8080",
			MetricsPath:   "/metrics",
			ReadTimeout:   30 * time.Second,
			WriteTimeout:  30 * time.Second,
		},
		EBPF: EBPFConfig{
			Programs: []EBPFProgramConfig{},
		},
		ResourceMonitor: ResourceMonitorConfig{
			Type:           "cgroup_v2",
			CgroupPath:     "/sys/fs/cgroup",
			UpdateInterval: 5 * time.Second,
			Thresholds: ResourceThresholds{
				CPUThreshold:    80.0,
				MemoryThreshold: 85.0,
				BaseConnections: 100,
				MaxConnections:  2000,
				UpdateInterval:  5 * time.Second,
			},
		},
		Queue: QueueConfig{
			MaxSize:         500,
			DefaultTimeout:  30 * time.Second,
			CleanupInterval: 10 * time.Second,
		},
		Databases: DatabaseConfigs{
			MySQL: DatabaseConfig{
				Enabled:        false,
				Ports:          []int{3306},
				MaxConnections: 1000,
				ProtocolConfig: map[string]interface{}{
					"handshake_timeout": "10s",
					"max_packet_size":   16777216,
				},
			},
			Redis: DatabaseConfig{
				Enabled:        false,
				Ports:          []int{6379},
				MaxConnections: 5000,
				ProtocolConfig: map[string]interface{}{
					"ping_interval":        "30s",
					"max_command_length":   512000000,
				},
			},
			MongoDB: DatabaseConfig{
				Enabled:        false,
				Ports:          []int{27017},
				MaxConnections: 800,
				ProtocolConfig: map[string]interface{}{
					"handshake_timeout": "10s",
					"max_bson_size":     16777216,
				},
			},
		},
		Logging: LoggingConfig{
			Level:  "info",
			Format: "json",
			Output: "stdout",
		},
		Metrics: MetricsConfig{
			Enabled:  true,
			Interval: 15 * time.Second,
			Labels:   make(map[string]string),
			Port:     8080,
			Path:     "/metrics",
		},
	}
}

// Validate validates the configuration
func (c *Config) Validate() error {
	if c.Server.ListenAddress == "" {
		return NewConfigError("server listen address cannot be empty")
	}

	if c.ResourceMonitor.UpdateInterval <= 0 {
		return NewConfigError("resource monitor update interval must be positive")
	}

	if c.ResourceMonitor.Thresholds.CPUThreshold <= 0 || c.ResourceMonitor.Thresholds.CPUThreshold > 100 {
		return NewConfigError("CPU threshold must be between 0 and 100")
	}

	if c.ResourceMonitor.Thresholds.MemoryThreshold <= 0 || c.ResourceMonitor.Thresholds.MemoryThreshold > 100 {
		return NewConfigError("memory threshold must be between 0 and 100")
	}

	if c.Queue.MaxSize <= 0 {
		return NewConfigError("queue max size must be positive")
	}

	if c.Queue.DefaultTimeout <= 0 {
		return NewConfigError("queue default timeout must be positive")
	}

	return nil
}

// ConfigError represents a configuration error
type ConfigError struct {
	Message string
}

// Error implements the error interface
func (e *ConfigError) Error() string {
	return e.Message
}

// NewConfigError creates a new configuration error
func NewConfigError(message string) *ConfigError {
	return &ConfigError{Message: message}
}

// IsConfigError checks if an error is a configuration error
func IsConfigError(err error) bool {
	_, ok := err.(*ConfigError)
	return ok
}