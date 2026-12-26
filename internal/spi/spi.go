package spi

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"

	"github.com/wgzhao/addax/internal/columnar"
)

// DirtyRecordError may be implemented by errors returned from SplitWriter.WriteBatch
// when a writer can report the exact number of rejected/dirty rows in a batch.
// Otherwise, the engine counts the entire batch's rows toward errorLimit.
type DirtyRecordError interface {
	error
	FailedRows() int64
}

// Split represents a deterministic unit of work produced by Reader.Plan and
// dynamically claimed by worker goroutines (work stealing).
type Split struct {
	ID      string
	Payload json.RawMessage
}

// BatchSink receives ownership of columnar batches from a Reader.
type BatchSink interface {
	Send(ctx context.Context, batch *columnar.Batch) error
}

// Reader is the source plugin contract.
type Reader interface {
	Init(rawParam json.RawMessage) error
	Schema() *columnar.Schema
	Plan(concurrency int) ([]Split, error)
	ReadSplit(ctx context.Context, split Split, pool *columnar.BoundedPool, sink BatchSink) error
	Close() error
}

// SplitFactorAware is an optional hook a Reader can implement to receive the
// per-channel split multiplier from conf/core.json (core.container.taskGroup.channel).
type SplitFactorAware interface {
	SetDefaultSplitFactor(factor int)
}

// Logger is the minimal leveled logger injected into plugins by the engine.
type Logger interface {
	Debug(component, format string, args ...any)
	Info(component, format string, args ...any)
	Warn(component, format string, args ...any)
	Error(component, format string, args ...any)
}

// LogAware is an optional hook a Reader or Writer can implement to receive
// the job's leveled logger.
type LogAware interface {
	SetLogger(l Logger)
}

// NopLogger discards all log messages when no engine logger is injected.
type NopLogger struct{}

func (NopLogger) Debug(string, string, ...any) {}
func (NopLogger) Info(string, string, ...any)  {}
func (NopLogger) Warn(string, string, ...any)  {}
func (NopLogger) Error(string, string, ...any) {}

// SplitWriter writes all batches belonging to a single split and commits them
// atomically/idempotently on Commit.
type SplitWriter interface {
	WriteBatch(ctx context.Context, batch *columnar.Batch) error
	Commit(ctx context.Context) error
	Abort(ctx context.Context) error
}

// Writer is the destination plugin contract.
type Writer interface {
	Init(rawParam json.RawMessage, jobID string) error
	Prepare(ctx context.Context, schema *columnar.Schema) error
	OpenSplit(ctx context.Context, splitID string) (SplitWriter, error)
	CommitJob(ctx context.Context, splitIDs []string) error
	Close() error
}

type ReaderFactory func() Reader
type WriterFactory func() Writer

var (
	regMu   sync.RWMutex
	readers = map[string]ReaderFactory{}
	writers = map[string]WriterFactory{}
)

func RegisterReader(name string, f ReaderFactory) {
	regMu.Lock()
	defer regMu.Unlock()
	readers[name] = f
}

func RegisterWriter(name string, f WriterFactory) {
	regMu.Lock()
	defer regMu.Unlock()
	writers[name] = f
}

func NewReader(name string) (Reader, error) {
	regMu.RLock()
	defer regMu.RUnlock()
	f, ok := readers[name]
	if !ok {
		return nil, fmt.Errorf("unknown reader plugin %q", name)
	}
	return f(), nil
}

func NewWriter(name string) (Writer, error) {
	regMu.RLock()
	defer regMu.RUnlock()
	f, ok := writers[name]
	if !ok {
		return nil, fmt.Errorf("unknown writer plugin %q", name)
	}
	return f(), nil
}

// ListReaders returns all registered reader plugin names in sorted order.
func ListReaders() []string {
	regMu.RLock()
	defer regMu.RUnlock()
	names := make([]string, 0, len(readers))
	for name := range readers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// ListWriters returns all registered writer plugin names in sorted order.
func ListWriters() []string {
	regMu.RLock()
	defer regMu.RUnlock()
	names := make([]string, 0, len(writers))
	for name := range writers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
