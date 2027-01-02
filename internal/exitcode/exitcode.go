// Package exitcode defines stable process exit codes for the standalone addax CLI
// and helpers to classify runtime errors without coupling to addax-server.
package exitcode

import (
	"context"
	"errors"
	"net"
	"strings"
	"syscall"
)

const (
	OK                 = 0
	GeneralError       = 1
	CLIUsage           = 2
	ConfigError        = 10
	PluginNotFound     = 11
	SecretError        = 12
	AuthFailed         = 20
	NetworkError       = 21
	Timeout            = 22
	SourceSchemaError  = 30
	TargetSchemaError  = 31
	PartitionError     = 32
	ExecutionError     = 40
	DataError          = 42
	CheckpointError    = 43
	SystemResource     = 50
	ExternalProcError  = 51
	InterruptedSIGINT  = 130
	InterruptedSIGTERM = 143
)

// CodedError attaches an Addax exit code to an underlying error.
type CodedError struct {
	Code int
	Err  error
}

func (e *CodedError) Error() string {
	if e == nil || e.Err == nil {
		return ""
	}
	return e.Err.Error()
}

func (e *CodedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Wrap returns err annotated with code. A nil error stays nil.
func Wrap(code int, err error) error {
	if err == nil {
		return nil
	}
	return &CodedError{Code: code, Err: err}
}

// CodeOf extracts the Addax exit code from err. Nil returns OK.
// If err has no explicit CodedError wrapper, Classify is used with GeneralError fallback.
func CodeOf(err error) int {
	if err == nil {
		return OK
	}
	var ce *CodedError
	if errors.As(err, &ce) && ce.Code != 0 {
		return ce.Code
	}
	return Classify(err, GeneralError)
}

// Name returns the canonical symbolic name for a known exit code.
func Name(code int) string {
	switch code {
	case OK:
		return "OK"
	case GeneralError:
		return "GENERAL_ERROR"
	case CLIUsage:
		return "CLI_USAGE"
	case ConfigError:
		return "CONFIG_ERROR"
	case PluginNotFound:
		return "PLUGIN_NOT_FOUND"
	case SecretError:
		return "SECRET_ERROR"
	case AuthFailed:
		return "AUTH_FAILED"
	case NetworkError:
		return "NETWORK_ERROR"
	case Timeout:
		return "TIMEOUT"
	case SourceSchemaError:
		return "SOURCE_SCHEMA_ERROR"
	case TargetSchemaError:
		return "TARGET_SCHEMA_ERROR"
	case PartitionError:
		return "PARTITION_ERROR"
	case ExecutionError:
		return "EXECUTION_ERROR"
	case DataError:
		return "DATA_ERROR"
	case CheckpointError:
		return "CHECKPOINT_ERROR"
	case SystemResource:
		return "SYSTEM_RESOURCE"
	case ExternalProcError:
		return "EXTERNAL_PROC_ERROR"
	case InterruptedSIGINT:
		return "INTERRUPTED_SIGINT"
	case InterruptedSIGTERM:
		return "INTERRUPTED_SIGTERM"
	default:
		return "UNKNOWN"
	}
}

// IsNonRetryable reports whether an exit code denotes a deterministic failure
// that should not trigger automatic retries (config, auth, schema, data,
// resource, or explicit signal interruption). Legacy/unknown codes (0, 1, etc.)
// return false so callers preserve backward-compatible retry behavior.
func IsNonRetryable(code int) bool {
	switch code {
	case CLIUsage,
		ConfigError,
		PluginNotFound,
		SecretError,
		AuthFailed,
		SourceSchemaError,
		TargetSchemaError,
		DataError,
		CheckpointError,
		SystemResource,
		InterruptedSIGINT,
		InterruptedSIGTERM:
		return true
	default:
		return false
	}
}

// Classify maps an error to a deterministic exit code.
// Explicit CodedError wrappers win first; otherwise concrete cause codes
// (auth, timeout, network, data, resource, external process) take precedence
// over the supplied fallback stage code.
func Classify(err error, fallback int) int {
	if err == nil {
		return OK
	}
	var ce *CodedError
	if errors.As(err, &ce) && ce.Code != 0 {
		return ce.Code
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return Timeout
	}
	// Check explicit non-network syscall errnos before net.Error because
	// syscall.Errno implements Timeout()/Temporary() and therefore satisfies net.Error.
	if errors.Is(err, syscall.ENOSPC) {
		return SystemResource
	}
	if errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.EHOSTUNREACH) {
		return NetworkError
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return Timeout
		}
		var errno syscall.Errno
		if !errors.As(err, &errno) {
			return NetworkError
		}
	}

	msg := strings.ToLower(err.Error())
	switch {
	case containsAny(msg,
		"access denied",
		"authentication",
		"password authentication failed",
		"unauthorized",
		"kerberos",
		"permission denied",
		"invalid credentials",
		"login failed",
	):
		return AuthFailed
	case containsAny(msg,
		"deadline exceeded",
		"timed out",
		"timeout",
	):
		return Timeout
	case containsAny(msg,
		"connection refused",
		"no route to host",
		"broken pipe",
		"connection reset",
		"dial tcp",
		"network is unreachable",
		"unexpected eof",
		"bad connection",
	):
		return NetworkError
	case containsAny(msg,
		"jdbc bridge",
		"jdbc-bridge",
		"external plugin",
	):
		return ExternalProcError
	case containsAny(msg,
		"no space left on device",
		"disk full",
		"out of memory",
		"cannot allocate memory",
	):
		return SystemResource
	case containsAny(msg,
		"duplicate key",
		"duplicate entry",
		"unique constraint",
		"primary key",
		"dirty record",
		"error limit",
		"invalid input syntax",
		"value out of range",
		"overflow",
		"truncat",
		"data too long",
		"cannot parse",
		"parse error",
	):
		return DataError
	case containsAny(msg, "decrypt", "${enc:"):
		return SecretError
	}

	if fallback == 0 {
		return GeneralError
	}
	return fallback
}

// SignalExitCode converts an OS signal into a POSIX 128+signal exit code when
// recognized, otherwise returns 0.
func SignalExitCode(sig interface{ String() string }) int {
	if sig == nil {
		return 0
	}
	switch sig {
	case syscall.SIGINT:
		return InterruptedSIGINT
	case syscall.SIGTERM:
		return InterruptedSIGTERM
	default:
		return 0
	}
}

func containsAny(s string, patterns ...string) bool {
	for _, p := range patterns {
		if strings.Contains(s, p) {
			return true
		}
	}
	return false
}
