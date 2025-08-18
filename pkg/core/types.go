package core

import (
	"fmt"
)

// Status represents the current status of the database rate limiter
type Status struct {
	Running             bool   `json:"running"`
	ActiveConnections   int    `json:"active_connections"`
	QueuedConnections   int    `json:"queued_connections"`
	EBPFProgramsLoaded  bool   `json:"ebpf_programs_loaded"`
	RegisteredProtocols int    `json:"registered_protocols"`
}

// ValidationError represents a validation error
type ValidationError struct {
	Message string
}

// Error implements the error interface
func (e *ValidationError) Error() string {
	return fmt.Sprintf("validation error: %s", e.Message)
}

// NewValidationError creates a new validation error
func NewValidationError(message string) *ValidationError {
	return &ValidationError{Message: message}
}

// IsValidationError checks if an error is a validation error
func IsValidationError(err error) bool {
	_, ok := err.(*ValidationError)
	return ok
}