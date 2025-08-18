package errors

import (
	"fmt"
)

// ErrorCode represents different types of errors in the system
type ErrorCode int

const (
	ErrorCodeNone ErrorCode = iota

	// Connection related errors
	ErrorCodeMaxConnectionsReached
	ErrorCodeQueueFull
	ErrorCodeQueueTimeout
	ErrorCodeResourceExhausted

	// System errors
	ErrorCodeSystemError
	ErrorCodeProtocolError
	ErrorCodeConfigError
	ErrorCodeEBPFError
	ErrorCodeNetworkError

	// Validation errors
	ErrorCodeInvalidConfig
	ErrorCodeInvalidPacket
	ErrorCodeInvalidProtocol
)

// ErrorMessages maps error codes to human-readable messages
var ErrorMessages = map[ErrorCode]string{
	ErrorCodeNone:                  "No error",
	ErrorCodeMaxConnectionsReached: "Maximum connections reached",
	ErrorCodeQueueFull:             "Connection queue is full",
	ErrorCodeQueueTimeout:          "Connection request timeout",
	ErrorCodeResourceExhausted:     "System resources exhausted",
	ErrorCodeSystemError:           "Internal system error",
	ErrorCodeProtocolError:         "Protocol parsing error",
	ErrorCodeConfigError:           "Configuration error",
	ErrorCodeEBPFError:             "eBPF program error",
	ErrorCodeNetworkError:          "Network error",
	ErrorCodeInvalidConfig:         "Invalid configuration",
	ErrorCodeInvalidPacket:         "Invalid packet format",
	ErrorCodeInvalidProtocol:       "Invalid protocol",
}

// RateLimiterError represents an error in the rate limiter system
type RateLimiterError struct {
	Code    ErrorCode
	Message string
	Cause   error
}

// Error implements the error interface
func (e *RateLimiterError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Cause)
	}
	return e.Message
}

// Unwrap returns the underlying error
func (e *RateLimiterError) Unwrap() error {
	return e.Cause
}

// NewRateLimiterError creates a new rate limiter error
func NewRateLimiterError(code ErrorCode, message string, cause error) *RateLimiterError {
	if message == "" {
		message = ErrorMessages[code]
	}
	return &RateLimiterError{
		Code:    code,
		Message: message,
		Cause:   cause,
	}
}

// NewRateLimiterErrorf creates a new rate limiter error with formatted message
func NewRateLimiterErrorf(code ErrorCode, format string, args ...interface{}) *RateLimiterError {
	return &RateLimiterError{
		Code:    code,
		Message: fmt.Sprintf(format, args...),
	}
}

// IsRateLimiterError checks if an error is a RateLimiterError
func IsRateLimiterError(err error) bool {
	_, ok := err.(*RateLimiterError)
	return ok
}

// GetErrorCode extracts the error code from a RateLimiterError
func GetErrorCode(err error) ErrorCode {
	if rlErr, ok := err.(*RateLimiterError); ok {
		return rlErr.Code
	}
	return ErrorCodeSystemError
}