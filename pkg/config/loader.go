package config

import (
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

// LoadFromFile loads configuration from a YAML file
func LoadFromFile(filename string) (*Config, error) {
	if filename == "" {
		return nil, NewConfigError("configuration file path cannot be empty")
	}

	// Check if file exists
	if _, err := os.Stat(filename); os.IsNotExist(err) {
		return nil, NewConfigError(fmt.Sprintf("configuration file does not exist: %s", filename))
	}

	// Read file content
	data, err := ioutil.ReadFile(filename)
	if err != nil {
		return nil, NewConfigError(fmt.Sprintf("failed to read configuration file: %v", err))
	}

	// Parse YAML
	config := &Config{}
	if err := yaml.Unmarshal(data, config); err != nil {
		return nil, NewConfigError(fmt.Sprintf("failed to parse configuration file: %v", err))
	}

	// Apply environment variable overrides
	if err := applyEnvironmentOverrides(config); err != nil {
		return nil, NewConfigError(fmt.Sprintf("failed to apply environment overrides: %v", err))
	}

	// Validate configuration
	if err := config.Validate(); err != nil {
		return nil, err
	}

	return config, nil
}

// LoadFromYAML loads configuration from YAML data
func LoadFromYAML(data []byte) (*Config, error) {
	config := &Config{}
	if err := yaml.Unmarshal(data, config); err != nil {
		return nil, NewConfigError(fmt.Sprintf("failed to parse YAML configuration: %v", err))
	}

	// Apply environment variable overrides
	if err := applyEnvironmentOverrides(config); err != nil {
		return nil, NewConfigError(fmt.Sprintf("failed to apply environment overrides: %v", err))
	}

	// Validate configuration
	if err := config.Validate(); err != nil {
		return nil, err
	}

	return config, nil
}

// SaveToFile saves configuration to a YAML file
func SaveToFile(config *Config, filename string) error {
	if config == nil {
		return NewConfigError("configuration cannot be nil")
	}

	if filename == "" {
		return NewConfigError("filename cannot be empty")
	}

	// Create directory if it doesn't exist
	dir := filepath.Dir(filename)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return NewConfigError(fmt.Sprintf("failed to create directory %s: %v", dir, err))
	}

	// Marshal to YAML
	data, err := yaml.Marshal(config)
	if err != nil {
		return NewConfigError(fmt.Sprintf("failed to marshal configuration: %v", err))
	}

	// Write to file
	if err := ioutil.WriteFile(filename, data, 0644); err != nil {
		return NewConfigError(fmt.Sprintf("failed to write configuration file: %v", err))
	}

	return nil
}

// applyEnvironmentOverrides applies environment variable overrides to configuration
func applyEnvironmentOverrides(config *Config) error {
	// Server configuration
	if addr := os.Getenv("DB_LIMITER_LISTEN_ADDRESS"); addr != "" {
		config.Server.ListenAddress = addr
	}

	if path := os.Getenv("DB_LIMITER_METRICS_PATH"); path != "" {
		config.Server.MetricsPath = path
	}

	// Resource monitor configuration
	if cgroupPath := os.Getenv("DB_LIMITER_CGROUP_PATH"); cgroupPath != "" {
		config.ResourceMonitor.CgroupPath = cgroupPath
	}

	// Logging configuration
	if level := os.Getenv("DB_LIMITER_LOG_LEVEL"); level != "" {
		config.Logging.Level = strings.ToLower(level)
	}

	if format := os.Getenv("DB_LIMITER_LOG_FORMAT"); format != "" {
		config.Logging.Format = strings.ToLower(format)
	}

	// Database enabling via environment variables
	if mysql := os.Getenv("DB_LIMITER_MYSQL_ENABLED"); mysql != "" {
		config.Databases.MySQL.Enabled = strings.ToLower(mysql) == "true"
	}

	if redis := os.Getenv("DB_LIMITER_REDIS_ENABLED"); redis != "" {
		config.Databases.Redis.Enabled = strings.ToLower(redis) == "true"
	}

	if mongodb := os.Getenv("DB_LIMITER_MONGODB_ENABLED"); mongodb != "" {
		config.Databases.MongoDB.Enabled = strings.ToLower(mongodb) == "true"
	}

	return nil
}

// GetDefaultConfigPath returns the default configuration file path
func GetDefaultConfigPath() string {
	// Check for configuration file in the following order:
	// 1. Current directory
	// 2. /etc/db-limiter/
	// 3. $HOME/.config/db-limiter/

	paths := []string{
		"db-limiter.yaml",
		"/etc/db-limiter/config.yaml",
	}

	if home := os.Getenv("HOME"); home != "" {
		paths = append(paths, filepath.Join(home, ".config", "db-limiter", "config.yaml"))
	}

	for _, path := range paths {
		if _, err := os.Stat(path); err == nil {
			return path
		}
	}

	return ""
}

// CreateDefaultConfig creates a default configuration file at the specified path
func CreateDefaultConfig(filename string) error {
	config := DefaultConfig()
	return SaveToFile(config, filename)
}