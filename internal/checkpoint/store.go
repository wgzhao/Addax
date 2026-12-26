package checkpoint

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type SplitStatus string

const (
	StatusPending   SplitStatus = "PENDING"
	StatusCommitted SplitStatus = "COMMITTED"
)

type SplitRecord struct {
	ID          string          `json:"id"`
	Status      SplitStatus     `json:"status"`
	Payload     json.RawMessage `json:"payload"`
	Rows        int64           `json:"rows"`
	Bytes       int64           `json:"bytes"`
	CommittedAt *time.Time      `json:"committedAt,omitempty"`
}

type JobState struct {
	JobID        string        `json:"jobId"`
	CreatedAt    time.Time     `json:"createdAt"`
	UpdatedAt    time.Time     `json:"updatedAt"`
	JobCommitted bool          `json:"jobCommitted,omitempty"`
	Splits       []SplitRecord `json:"splits"`
}

// Store persists deterministic split plans and atomic split commits to a local
// JSON file so interrupted jobs can resume without re-running committed splits.
type Store struct {
	mu      sync.Mutex
	path    string
	enabled bool
	state   JobState
	index   map[string]int
}

func NewStore(stateDir, jobID string, enabled bool) *Store {
	var path string
	if enabled && stateDir != "" && jobID != "" {
		path = filepath.Join(stateDir, jobID+".state.json")
	}
	return &Store{
		path:    path,
		enabled: enabled && path != "",
		index:   make(map[string]int),
	}
}

// LoadOrInit loads an existing state file when resume is true; otherwise writes
// a fresh deterministic split plan to disk.
func (s *Store) LoadOrInit(jobID string, resume bool, plan []SplitRecord) ([]SplitRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.enabled && resume {
		if data, err := os.ReadFile(s.path); err == nil {
			var loaded JobState
			if err := json.Unmarshal(data, &loaded); err != nil {
				return nil, false, fmt.Errorf("parse state file %s: %w", s.path, err)
			}
			s.state = loaded
			s.rebuildIndex()
			return s.pendingSplitsLocked(), true, nil
		} else if !os.IsNotExist(err) {
			return nil, false, fmt.Errorf("read state file %s: %w", s.path, err)
		}
	}

	now := time.Now().UTC()
	s.state = JobState{
		JobID:     jobID,
		CreatedAt: now,
		UpdatedAt: now,
		Splits:    plan,
	}
	s.rebuildIndex()

	if s.enabled {
		if err := s.flushLocked(); err != nil {
			return nil, false, err
		}
	}
	return s.pendingSplitsLocked(), false, nil
}

func (s *Store) MarkCommitted(splitID string, rows, bytes int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	idx, ok := s.index[splitID]
	if !ok {
		return fmt.Errorf("unknown split id %q", splitID)
	}
	now := time.Now().UTC()
	s.state.Splits[idx].Status = StatusCommitted
	s.state.Splits[idx].Rows = rows
	s.state.Splits[idx].Bytes = bytes
	s.state.Splits[idx].CommittedAt = &now
	s.state.UpdatedAt = now

	if !s.enabled {
		return nil
	}
	return s.flushLocked()
}

// MarkJobCommitted records that Writer.CommitJob succeeded so a subsequent
// --resume invocation becomes a safe idempotent no-op.
func (s *Store) MarkJobCommitted() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.state.JobCommitted = true
	s.state.UpdatedAt = time.Now().UTC()
	if !s.enabled {
		return nil
	}
	return s.flushLocked()
}

// IsJobCommitted reports whether the loaded checkpoint already completed CommitJob.
func (s *Store) IsJobCommitted() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.JobCommitted
}

func (s *Store) rebuildIndex() {
	s.index = make(map[string]int, len(s.state.Splits))
	for i, sp := range s.state.Splits {
		s.index[sp.ID] = i
	}
}

func (s *Store) pendingSplitsLocked() []SplitRecord {
	pending := make([]SplitRecord, 0, len(s.state.Splits))
	for _, sp := range s.state.Splits {
		if sp.Status != StatusCommitted {
			pending = append(pending, sp)
		}
	}
	return pending
}

func (s *Store) flushLocked() error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return fmt.Errorf("create state dir: %w", err)
	}
	data, err := json.MarshalIndent(s.state, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}
	// Atomic write via temp file + rename so crashes never corrupt state.
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("write temp state: %w", err)
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return fmt.Errorf("commit temp state: %w", err)
	}
	return nil
}
