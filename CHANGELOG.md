# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Initial project structure and architecture
- Core eBPF-based database rate limiting framework
- Abstract interfaces for modular database protocol support
- Resource-aware connection limiting based on CPU and memory usage
- Configuration management with YAML support and environment variable overrides
- Prometheus metrics collection and export
- Queue management with timeout and priority support
- Graceful shutdown handling
- Comprehensive build system with Makefile
- Docker support with multi-stage builds
- Database-specific protocol handlers framework
- Example implementations for MySQL, Redis, MongoDB, and Cassandra protocols
- Extensive documentation including installation and design guides

### Architecture
- Modular interface-driven design with clean separation of concerns
- eBPF program management for kernel-space traffic interception
- Resource monitoring via cgroup v2 API
- Factory pattern for component creation
- Error handling framework with custom error types
- Connection and queue management abstractions

### Developer Experience
- Complete build automation with `make` targets
- Cross-compilation support for multiple architectures
- Integration with GitHub Actions for CI/CD
- Comprehensive test framework with mocks and fixtures
- Development server mode with debug logging
- Linting and security analysis integration

### Documentation
- Detailed README with architecture overview and usage instructions
- Installation guide with multiple deployment options
- Design document with technical architecture details
- Contributing guidelines for developers
- Security policy and vulnerability reporting process
- CLAUDE.md for AI assistant guidance

## [1.0.0] - TBD

Initial stable release planned with:
- Complete eBPF program implementations
- Production-ready database protocol handlers
- Resource monitor implementations
- Comprehensive test coverage
- Performance benchmarks
- Production deployment guides