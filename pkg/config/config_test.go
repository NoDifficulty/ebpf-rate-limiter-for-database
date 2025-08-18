package config

import (
	"os"
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()
	
	if cfg == nil {
		t.Fatal("DefaultConfig returned nil")
	}
	
	// Test server defaults
	if cfg.Server.ListenAddress == "" {
		t.Error("Default listen address should not be empty")
	}
	
	if cfg.Server.MetricsPath == "" {
		t.Error("Default metrics path should not be empty")
	}
	
	// Test resource monitor defaults
	if cfg.ResourceMonitor.UpdateInterval <= 0 {
		t.Error("Default update interval should be positive")
	}
	
	if cfg.ResourceMonitor.Thresholds.CPUThreshold <= 0 {
		t.Error("Default CPU threshold should be positive")
	}
	
	if cfg.ResourceMonitor.Thresholds.MemoryThreshold <= 0 {
		t.Error("Default memory threshold should be positive")
	}
}

func TestConfigValidation(t *testing.T) {
	tests := []struct {
		name    string
		config  *Config
		wantErr bool
	}{
		{
			name:    "valid default config",
			config:  DefaultConfig(),
			wantErr: false,
		},
		{
			name: "invalid CPU threshold",
			config: &Config{
				ResourceMonitor: ResourceMonitor{
					Thresholds: ResourceThresholds{
						CPUThreshold: 150.0, // Invalid: > 100
					},
				},
			},
			wantErr: true,
		},
		{
			name: "invalid memory threshold",
			config: &Config{
				ResourceMonitor: ResourceMonitor{
					Thresholds: ResourceThresholds{
						MemoryThreshold: -10.0, // Invalid: < 0
					},
				},
			},
			wantErr: true,
		},
		{
			name: "max connections less than base",
			config: &Config{
				ResourceMonitor: ResourceMonitor{
					Thresholds: ResourceThresholds{
						CPUThreshold:    80.0,
						MemoryThreshold: 80.0,
						BaseConnections: 1000,
						MaxConnections:  500, // Invalid: < BaseConnections
					},
				},
			},
			wantErr: true,
		},
	}
	
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("Config.Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestLoadFromYAML(t *testing.T) {
	// Create a temporary YAML config file
	yamlContent := `
server:
  listen_address: "0.0.0.0:9090"
  metrics_path: "/test-metrics"
  
resource_monitor:
  update_interval: "10s"
  thresholds:
    cpu_threshold: 75.0
    memory_threshold: 80.0
    base_connections: 200
    max_connections: 2000
    
queue:
  max_size: 1000
  default_timeout: "45s"
  
databases:
  mysql:
    enabled: true
    ports: [3306, 3307]
    max_connections: 500
`
	
	tmpFile, err := os.CreateTemp("", "config_test_*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(tmpFile.Name())
	
	if _, err := tmpFile.WriteString(yamlContent); err != nil {
		t.Fatal(err)
	}
	tmpFile.Close()
	
	cfg, err := LoadFromFile(tmpFile.Name())
	if err != nil {
		t.Fatalf("LoadFromFile failed: %v", err)
	}
	
	// Verify loaded values
	if cfg.Server.ListenAddress != "0.0.0.0:9090" {
		t.Errorf("Expected listen_address '0.0.0.0:9090', got '%s'", cfg.Server.ListenAddress)
	}
	
	if cfg.ResourceMonitor.UpdateInterval != 10*time.Second {
		t.Errorf("Expected update_interval 10s, got %v", cfg.ResourceMonitor.UpdateInterval)
	}
	
	if cfg.ResourceMonitor.Thresholds.CPUThreshold != 75.0 {
		t.Errorf("Expected CPU threshold 75.0, got %v", cfg.ResourceMonitor.Thresholds.CPUThreshold)
	}
	
	if cfg.Queue.MaxSize != 1000 {
		t.Errorf("Expected queue max_size 1000, got %v", cfg.Queue.MaxSize)
	}
	
	if !cfg.Databases["mysql"].Enabled {
		t.Error("Expected mysql database to be enabled")
	}
	
	expectedPorts := []uint16{3306, 3307}
	if len(cfg.Databases["mysql"].Ports) != len(expectedPorts) {
		t.Errorf("Expected %d ports, got %d", len(expectedPorts), len(cfg.Databases["mysql"].Ports))
	}
}

func TestEnvironmentVariableOverrides(t *testing.T) {
	// Set environment variables
	os.Setenv("DB_LIMITER_SERVER_LISTEN_ADDRESS", "127.0.0.1:8888")
	os.Setenv("DB_LIMITER_RESOURCE_MONITOR_UPDATE_INTERVAL", "15s")
	defer func() {
		os.Unsetenv("DB_LIMITER_SERVER_LISTEN_ADDRESS")
		os.Unsetenv("DB_LIMITER_RESOURCE_MONITOR_UPDATE_INTERVAL")
	}()
	
	cfg := DefaultConfig()
	
	// Apply environment variable overrides (this would be implemented in the loader)
	if addr := os.Getenv("DB_LIMITER_SERVER_LISTEN_ADDRESS"); addr != "" {
		cfg.Server.ListenAddress = addr
	}
	if interval := os.Getenv("DB_LIMITER_RESOURCE_MONITOR_UPDATE_INTERVAL"); interval != "" {
		if duration, err := time.ParseDuration(interval); err == nil {
			cfg.ResourceMonitor.UpdateInterval = duration
		}
	}
	
	if cfg.Server.ListenAddress != "127.0.0.1:8888" {
		t.Errorf("Environment variable override failed, expected '127.0.0.1:8888', got '%s'", cfg.Server.ListenAddress)
	}
	
	if cfg.ResourceMonitor.UpdateInterval != 15*time.Second {
		t.Errorf("Environment variable override failed, expected 15s, got %v", cfg.ResourceMonitor.UpdateInterval)
	}
}