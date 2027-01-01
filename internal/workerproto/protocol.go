// Package workerproto defines the bidirectional control-plane protocol shared
// between addax-server and addax worker nodes.
package workerproto

import (
	"encoding/json"
	"strings"
)

// Envelope message types exchanged over the Server <-> Worker WebSocket.
const (
	// Worker -> Server messages.
	TypeRegister      = "register"
	TypeHeartbeat     = "heartbeat"
	TypeExecEvent     = "exec_event"
	TypeLogChunk      = "log_chunk"
	TypeInspectResult = "inspect_result"

	// Server -> Worker messages.
	TypeRegisterAck    = "register_ack"
	TypeDispatchExec   = "dispatch_exec"
	TypeCancelExec     = "cancel_exec"
	TypeInspectRequest = "inspect_request"
)

// Execution lifecycle statuses.
const (
	StatusPending    = "pending"
	StatusDispatched = "dispatched"
	StatusRunning    = "running"
	StatusSucceeded  = "succeeded"
	StatusFailed     = "failed"
	StatusCancelled  = "cancelled"
)

// IsTerminalStatus reports whether an execution status is final.
func IsTerminalStatus(status string) bool {
	switch status {
	case StatusSucceeded, StatusFailed, StatusCancelled:
		return true
	default:
		return false
	}
}

// Envelope wraps every protocol frame with its message type and correlation ID.
type Envelope struct {
	Type      string          `json:"type"`
	RequestID string          `json:"requestId,omitempty"`
	Timestamp int64           `json:"timestamp"`
	Payload   json.RawMessage `json:"payload,omitempty"`
}

// ActiveExecState describes an execution still running on a worker during
// initial registration or post-restart reconciliation.
type ActiveExecState struct {
	ExecutionID string       `json:"executionId"`
	JobID       string       `json:"jobId,omitempty"`
	Status      string       `json:"status"`
	StartedAt   int64        `json:"startedAt"`
	LastLogSeq  int64        `json:"lastLogSeq"`
	Metrics     *ExecMetrics `json:"metrics,omitempty"`
}

// RegisterPayload is sent by a worker immediately after establishing a connection.
type RegisterPayload struct {
	WorkerID       string             `json:"workerId"`
	Hostname       string             `json:"hostname"`
	Version        string             `json:"version"`
	OS             string             `json:"os"`
	Arch           string             `json:"arch"`
	Labels         map[string]string  `json:"labels,omitempty"`
	MaxSlots       int                `json:"maxSlots"`
	ActiveExecs    []ActiveExecState  `json:"activeExecs,omitempty"`
	PendingResults []ExecEventPayload `json:"pendingResults,omitempty"`
}

// RegisterAckPayload is returned by the server in response to RegisterPayload.
// KnownExecs maps executionId -> last persisted log seq so the worker can replay
// only the missed tail logs after a server restart.
type RegisterAckPayload struct {
	Accepted            bool             `json:"accepted"`
	Message             string           `json:"message,omitempty"`
	HeartbeatIntervalMs int64            `json:"heartbeatIntervalMs,omitempty"`
	KnownExecs          map[string]int64 `json:"knownExecs,omitempty"`
}

// HeartbeatPayload reports worker liveness and current slot/resource utilization.
type HeartbeatPayload struct {
	WorkerID     string  `json:"workerId"`
	ActiveSlots  int     `json:"activeSlots"`
	MaxSlots     int     `json:"maxSlots"`
	NumGoroutine int     `json:"numGoroutine,omitempty"`
	MemAllocMB   float64 `json:"memAllocMB,omitempty"`
}

// ExecMetrics captures structured progress and final statistics parsed from addax.
type ExecMetrics struct {
	TotalRows   int64   `json:"totalRows"`
	FailedRows  int64   `json:"failedRows"`
	TotalBytes  int64   `json:"totalBytes"`
	SplitsDone  int64   `json:"splitsDone"`
	SplitsTotal int64   `json:"splitsTotal"`
	RowsPerSec  float64 `json:"rowsPerSec"`
	MBPerSec    float64 `json:"mbPerSec"`
	DurationMs  int64   `json:"durationMs,omitempty"`
}

// ExecEventPayload reports a status transition or metrics update for an execution.
type ExecEventPayload struct {
	ExecutionID string       `json:"executionId"`
	Status      string       `json:"status"`
	ExitCode    int          `json:"exitCode"`
	Error       string       `json:"error,omitempty"`
	StartedAt   int64        `json:"startedAt,omitempty"`
	FinishedAt  int64        `json:"finishedAt,omitempty"`
	Metrics     *ExecMetrics `json:"metrics,omitempty"`
}

// LogChunkPayload streams a sequential stdout/stderr chunk from a child process.
type LogChunkPayload struct {
	ExecutionID string `json:"executionId"`
	Seq         int64  `json:"seq"`
	Stream      string `json:"stream"` // "stdout" | "stderr"
	Data        string `json:"data"`
	Timestamp   int64  `json:"timestamp"`
}

// DispatchExecPayload instructs a worker to execute a frozen Addax job snapshot.
type DispatchExecPayload struct {
	ExecutionID   string            `json:"executionId"`
	JobID         string            `json:"jobId,omitempty"`
	JobName       string            `json:"jobName,omitempty"`
	JobConfig     json.RawMessage   `json:"jobConfig"`
	Vars          map[string]string `json:"vars,omitempty"`
	TimeoutSec    int               `json:"timeoutSec,omitempty"`
	InitialLogSeq int64             `json:"initialLogSeq,omitempty"`
}

// CancelExecPayload asks a worker to stop a running execution.
type CancelExecPayload struct {
	ExecutionID    string `json:"executionId"`
	GracePeriodSec int    `json:"gracePeriodSec,omitempty"`
}

// InspectRequestPayload delegates control-plane metadata discovery or managed
// DDL execution to a worker located in a specific network zone.
type InspectRequestPayload struct {
	RequestID  string          `json:"requestId"`
	Action     string          `json:"action"` // "test-conn" | "schemas" | "tables" | "describe" | "plugin-schema" | "exec-ddl" | "max-value"
	Plugin     string          `json:"plugin"`
	Param      json.RawMessage `json:"param,omitempty"`
	Schema     string          `json:"schema,omitempty"`
	Table      string          `json:"table,omitempty"`
	Column     string          `json:"column,omitempty"`
	Filter     string          `json:"filter,omitempty"`
	Statements []string        `json:"statements,omitempty"`
	TimeoutSec int             `json:"timeoutSec,omitempty"`
}

// InspectResultPayload carries the response to an InspectRequestPayload.
type InspectResultPayload struct {
	RequestID string          `json:"requestId"`
	OK        bool            `json:"ok"`
	Error     string          `json:"error,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
}

// MatchLabels reports whether workerLabels satisfies every key=value pair in required.
func MatchLabels(workerLabels, required map[string]string) bool {
	for k, v := range required {
		if workerLabels[k] != v {
			return false
		}
	}
	return true
}

// ParseLabels parses a comma-separated "k=v,k2=v2" label string.
func ParseLabels(raw string) map[string]string {
	out := make(map[string]string)
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		if !ok {
			out[k] = "true"
		} else {
			out[k] = strings.TrimSpace(v)
		}
	}
	return out
}
