package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/ebpf-ratelimit/db-limiter/pkg/config"
	"github.com/ebpf-ratelimit/db-limiter/pkg/core"
)

func main() {
	var (
		configFile = flag.String("config", "", "Path to configuration file")
		showHelp   = flag.Bool("help", false, "Show help message")
		version    = flag.Bool("version", false, "Show version information")
	)
	flag.Parse()

	if *showHelp {
		showUsage()
		return
	}

	if *version {
		showVersion()
		return
	}

	// Load configuration
	cfg, err := loadConfiguration(*configFile)
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}

	// Create factory and rate limiter
	factory := core.NewFactory(cfg)
	rateLimiter, err := factory.CreateDatabaseRateLimiter()
	if err != nil {
		log.Fatalf("Failed to create rate limiter: %v", err)
	}

	// Set up graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle shutdown signals
	go func() {
		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
		<-sigChan
		
		log.Println("Received shutdown signal, stopping gracefully...")
		cancel()
	}()

	// Start the rate limiter
	log.Println("Starting database rate limiter...")
	if err := rateLimiter.Start(); err != nil {
		log.Fatalf("Failed to start rate limiter: %v", err)
	}

	log.Printf("Database rate limiter started successfully")
	log.Printf("Metrics available at: %s", cfg.Server.ListenAddress+cfg.Server.MetricsPath)

	// Wait for shutdown signal
	<-ctx.Done()

	// Stop the rate limiter
	log.Println("Stopping database rate limiter...")
	if err := rateLimiter.Stop(); err != nil {
		log.Printf("Error stopping rate limiter: %v", err)
	} else {
		log.Println("Database rate limiter stopped successfully")
	}
}

// loadConfiguration loads configuration from file or uses defaults
func loadConfiguration(configFile string) (*config.Config, error) {
	if configFile == "" {
		configFile = config.GetDefaultConfigPath()
	}

	if configFile == "" {
		log.Println("No configuration file found, using default configuration")
		return config.DefaultConfig(), nil
	}

	log.Printf("Loading configuration from: %s", configFile)
	cfg, err := config.LoadFromFile(configFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load config from %s: %w", configFile, err)
	}

	return cfg, nil
}

// showUsage displays usage information
func showUsage() {
	fmt.Printf(`Usage: %s [OPTIONS]

Database Rate Limiter - eBPF-based database connection rate limiting tool

OPTIONS:
  -config string    Path to configuration file
  -help            Show this help message
  -version         Show version information

ENVIRONMENT VARIABLES:
  DB_LIMITER_LISTEN_ADDRESS    Server listen address (default: 0.0.0.0:8080)
  DB_LIMITER_METRICS_PATH      Metrics endpoint path (default: /metrics)
  DB_LIMITER_CGROUP_PATH       Cgroup path for resource monitoring
  DB_LIMITER_LOG_LEVEL         Log level (debug, info, warn, error)
  DB_LIMITER_LOG_FORMAT        Log format (json, text)
  DB_LIMITER_MYSQL_ENABLED     Enable MySQL protocol support (true/false)
  DB_LIMITER_REDIS_ENABLED     Enable Redis protocol support (true/false)
  DB_LIMITER_MONGODB_ENABLED   Enable MongoDB protocol support (true/false)

EXAMPLES:
  # Run with default configuration
  %s

  # Run with custom configuration file
  %s -config /etc/db-limiter/config.yaml

  # Create default configuration file
  %s -config /etc/db-limiter/config.yaml (will create if doesn't exist)

For more information, visit: https://github.com/ebpf-ratelimit/db-limiter
`, os.Args[0], os.Args[0], os.Args[0], os.Args[0])
}

// showVersion displays version information
func showVersion() {
	const (
		Version = "1.0.0"
		Build   = "dev"
		Commit  = "unknown"
	)

	fmt.Printf(`Database Rate Limiter
Version:    %s
Build:      %s
Commit:     %s
Go Version: %s
Platform:   %s

Built with eBPF technology for high-performance database connection rate limiting.
`, Version, Build, Commit, "go1.21+", "linux/amd64")
}