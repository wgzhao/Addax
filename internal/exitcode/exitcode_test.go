package exitcode

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"
)

func TestClassifyPrecedence(t *testing.T) {
	// Explicit CodedError wins over message keywords.
	wrapped := Wrap(PartitionError, fmt.Errorf("custom error"))
	if got := CodeOf(wrapped); got != PartitionError {
		t.Fatalf("expected %d, got %d", PartitionError, got)
	}

	// Concrete cause code wins over stage fallback.
	if got := Classify(errors.New("FATAL: password authentication failed"), PartitionError); got != AuthFailed {
		t.Fatalf("expected AuthFailed (%d), got %d", AuthFailed, got)
	}
	if got := Classify(fmt.Errorf("query: %w", context.DeadlineExceeded), ExecutionError); got != Timeout {
		t.Fatalf("expected Timeout (%d), got %d", Timeout, got)
	}
	if got := Classify(fmt.Errorf("write: %w", syscall.ECONNRESET), ExecutionError); got != NetworkError {
		t.Fatalf("expected NetworkError (%d), got %d", NetworkError, got)
	}
	if got := Classify(errors.New("ERROR: duplicate key value violates unique constraint"), ExecutionError); got != DataError {
		t.Fatalf("expected DataError (%d), got %d", DataError, got)
	}
	if got := Classify(fmt.Errorf("flush: %w", syscall.ENOSPC), ExecutionError); got != SystemResource {
		t.Fatalf("expected SystemResource (%d), got %d", SystemResource, got)
	}

	// Unclassified error uses stage fallback.
	if got := Classify(errors.New("something unexpected"), SourceSchemaError); got != SourceSchemaError {
		t.Fatalf("expected SourceSchemaError (%d), got %d", SourceSchemaError, got)
	}
	if got := Classify(errors.New("something unexpected"), 0); got != GeneralError {
		t.Fatalf("expected GeneralError (%d), got %d", GeneralError, got)
	}
	if got := CodeOf(nil); got != OK {
		t.Fatalf("expected OK (0), got %d", got)
	}
}

func TestSignalExitCode(t *testing.T) {
	if got := SignalExitCode(syscall.SIGINT); got != InterruptedSIGINT {
		t.Fatalf("expected %d, got %d", InterruptedSIGINT, got)
	}
	if got := SignalExitCode(syscall.SIGTERM); got != InterruptedSIGTERM {
		t.Fatalf("expected %d, got %d", InterruptedSIGTERM, got)
	}
	if got := SignalExitCode(nil); got != 0 {
		t.Fatalf("expected 0, got %d", got)
	}
}

func TestIsNonRetryable(t *testing.T) {
	nonRetry := []int{
		CLIUsage, ConfigError, PluginNotFound, SecretError,
		AuthFailed, SourceSchemaError, TargetSchemaError,
		DataError, CheckpointError, SystemResource,
		InterruptedSIGINT, InterruptedSIGTERM,
	}
	for _, code := range nonRetry {
		if !IsNonRetryable(code) {
			t.Fatalf("expected exit code %d (%s) to be non-retryable", code, Name(code))
		}
	}
	retry := []int{OK, GeneralError, NetworkError, Timeout, PartitionError, ExecutionError, ExternalProcError, 137}
	for _, code := range retry {
		if IsNonRetryable(code) {
			t.Fatalf("expected exit code %d (%s) not to be marked non-retryable", code, Name(code))
		}
	}
}
