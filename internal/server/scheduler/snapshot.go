package scheduler

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

const (
	// RedactedSnapshotValue replaces sensitive values inside stored execution job snapshots.
	RedactedSnapshotValue = "[REDACTED]"

	// DefaultSnapshotRetentionCount matches addax-admin execution.snapshot-retention-count.
	DefaultSnapshotRetentionCount = 30

	// SnapshotPurgeHour and SnapshotPurgeMinute match addax-admin's 0 40 2 * * * cron schedule.
	SnapshotPurgeHour   = 2
	SnapshotPurgeMinute = 40
)

var (
	urlUserInfoRe = regexp.MustCompile(`://([^:/@]+):([^@/]+)@`)
)

// HasJobSnapshot reports whether raw contains a non-empty JSON job snapshot.
func HasJobSnapshot(raw json.RawMessage) bool {
	return store.HasNonEmptyJobSnapshotText(string(raw))
}

// IsSensitiveKey matches addax-admin AuditSanitizer.isSensitiveKey semantics.
func IsSensitiveKey(key string) bool {
	if key == "" {
		return false
	}
	normalized := strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(key, "_", ""), "-", ""))
	// Boolean indicator of whether a credential is stored; contains no secret material.
	if normalized == "hasstoredpassword" {
		return false
	}
	switch normalized {
	case "pass", "pwd", "passwd", "authorization", "cookie":
		return true
	}
	for _, suffix := range []string{
		"token",
		"password",
		"passwd",
		"secret",
		"secretkey",
		"credential",
		"privatekey",
		"accesskey",
	} {
		if strings.HasSuffix(normalized, suffix) {
			return true
		}
	}
	return false
}

// RedactJobJSON recursively masks sensitive keys and inline credentials in an
// Addax job JSON document so secrets are never persisted in execution snapshots
// or returned by the snapshot inspection API.
func RedactJobJSON(raw json.RawMessage) (json.RawMessage, error) {
	if !HasJobSnapshot(raw) {
		return raw, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, fmt.Errorf("decode job snapshot for redaction: %w", err)
	}
	redacted := redactSnapshotNode(root)
	out, err := json.Marshal(redacted)
	if err != nil {
		return nil, fmt.Errorf("encode redacted job snapshot: %w", err)
	}
	return json.RawMessage(out), nil
}

// HasUnredactedSecrets reports whether raw contains any sensitive key whose
// value is not yet replaced by RedactedSnapshotValue.
func HasUnredactedSecrets(raw json.RawMessage) bool {
	if !HasJobSnapshot(raw) {
		return false
	}
	var root any
	if err := json.Unmarshal(raw, &root); err != nil {
		return false
	}
	return containsUnredactedNode(root)
}

func containsUnredactedNode(node any) bool {
	switch x := node.(type) {
	case map[string]any:
		for k, v := range x {
			if IsSensitiveKey(k) {
				s, ok := v.(string)
				if !ok || s != RedactedSnapshotValue {
					return true
				}
				continue
			}
			if containsUnredactedNode(v) {
				return true
			}
		}
	case []any:
		for _, item := range x {
			if containsUnredactedNode(item) {
				return true
			}
		}
	case string:
		if m := urlUserInfoRe.FindStringSubmatch(x); len(m) == 3 && m[2] != RedactedSnapshotValue {
			return true
		}
	}
	return false
}

func redactSnapshotNode(node any) any {
	switch x := node.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, v := range x {
			if IsSensitiveKey(k) {
				out[k] = RedactedSnapshotValue
			} else {
				out[k] = redactSnapshotNode(v)
			}
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = redactSnapshotNode(item)
		}
		return out
	case string:
		return redactSnapshotText(x)
	default:
		return node
	}
}

func redactSnapshotText(text string) string {
	if text == "" {
		return text
	}
	return urlUserInfoRe.ReplaceAllString(text, "://${1}:"+RedactedSnapshotValue+"@")
}

// JobSnapshotDigest computes the canonical SHA-256 hex digest of a redacted
// job snapshot JSON payload.
func JobSnapshotDigest(redacted json.RawMessage) string {
	if !HasJobSnapshot(redacted) {
		return ""
	}
	sum := sha256.Sum256(redacted)
	return hex.EncodeToString(sum[:])
}

// ShortDigest formats a SHA-256 digest for compact display and logs.
func ShortDigest(digest string) string {
	d := strings.TrimSpace(digest)
	if len(d) <= 18 {
		return d
	}
	return d[:12] + "…" + d[len(d)-6:]
}

// RestoreRedactedCredentials restores "[REDACTED]" sensitive slots inside a
// frozen job snapshot from live reader/writer datasource configs (for
// collections) or the saved job config (for standalone jobs) right before
// dispatching a rerun to a worker. Non-secret fields remain frozen.
func RestoreRedactedCredentials(snapshot, readerCfg, writerCfg, jobCfg json.RawMessage) (json.RawMessage, error) {
	if !HasJobSnapshot(snapshot) {
		return snapshot, nil
	}
	root, err := decodeJSONNumber(snapshot)
	if err != nil {
		return nil, fmt.Errorf("decode job snapshot for rerun: %w", err)
	}
	rootMap, ok := root.(map[string]any)
	if !ok {
		return snapshot, nil
	}

	if HasJobSnapshot(jobCfg) {
		srcRoot, err := decodeJSONNumber(jobCfg)
		if err == nil {
			restoreNodeSecrets(rootMap, srcRoot)
		}
	}

	var readerSrc, writerSrc any
	if HasJobSnapshot(readerCfg) {
		readerSrc, _ = decodeJSONNumber(readerCfg)
	}
	if HasJobSnapshot(writerCfg) {
		writerSrc, _ = decodeJSONNumber(writerCfg)
	}
	if readerSrc != nil || writerSrc != nil {
		if jobNode, ok := rootMap["job"].(map[string]any); ok {
			if contents, ok := jobNode["content"].([]any); ok {
				for _, item := range contents {
					cm, ok := item.(map[string]any)
					if !ok {
						continue
					}
					if readerSrc != nil {
						if rNode, ok := cm["reader"].(map[string]any); ok {
							if rParam, ok := rNode["parameter"].(map[string]any); ok {
								restoreNodeSecrets(rParam, readerSrc)
							}
						}
					}
					if writerSrc != nil {
						if wNode, ok := cm["writer"].(map[string]any); ok {
							if wParam, ok := wNode["parameter"].(map[string]any); ok {
								restoreNodeSecrets(wParam, writerSrc)
							}
						}
					}
				}
			}
		}
	}

	out, err := json.Marshal(rootMap)
	if err != nil {
		return nil, fmt.Errorf("encode restored job config for rerun: %w", err)
	}
	return json.RawMessage(out), nil
}

func decodeJSONNumber(raw json.RawMessage) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return v, nil
}

func restoreNodeSecrets(dst, src any) {
	switch d := dst.(type) {
	case map[string]any:
		sMap, ok := src.(map[string]any)
		if !ok {
			return
		}
		for k, dv := range d {
			sv, exists := sMap[k]
			if !exists {
				continue
			}
			if IsSensitiveKey(k) {
				if ds, ok := dv.(string); ok && ds == RedactedSnapshotValue {
					d[k] = sv
				}
				continue
			}
			if ds, ok := dv.(string); ok {
				if ss, ok := sv.(string); ok && strings.Contains(ds, ":"+RedactedSnapshotValue+"@") {
					if redactSnapshotText(ss) == ds {
						d[k] = ss
						continue
					}
				}
			}
			restoreNodeSecrets(dv, sv)
		}
	case []any:
		sArr, ok := src.([]any)
		if !ok {
			return
		}
		limit := len(d)
		if len(sArr) < limit {
			limit = len(sArr)
		}
		for i := 0; i < limit; i++ {
			if ds, ok := d[i].(string); ok {
				if ss, ok := sArr[i].(string); ok && strings.Contains(ds, ":"+RedactedSnapshotValue+"@") {
					if redactSnapshotText(ss) == ds {
						d[i] = ss
						continue
					}
				}
			}
			restoreNodeSecrets(d[i], sArr[i])
		}
	}
}

// SetSnapshotRetentionCount overrides the per-collection/job snapshot retention
// limit (default 30, aligned with addax-admin). Values < 1 disable purging.
func (s *Scheduler) SetSnapshotRetentionCount(n int) {
	s.snapshotPurgeMu.Lock()
	s.snapshotRetentionCount = n
	s.snapshotPurgeMu.Unlock()
}

// SnapshotRetentionCount returns the configured per-collection/job snapshot retention count.
func (s *Scheduler) SnapshotRetentionCount() int {
	s.snapshotPurgeMu.Lock()
	defer s.snapshotPurgeMu.Unlock()
	return s.snapshotRetentionCount
}

// MaybePurgeOldSnapshots runs snapshot retention once per business day at or
// after 02:40 in the configured business timezone.
func (s *Scheduler) MaybePurgeOldSnapshots(ctx context.Context, now time.Time) {
	local := s.calendar.NowInLocation(ctx, now)
	if local.Hour()*60+local.Minute() < SnapshotPurgeHour*60+SnapshotPurgeMinute {
		return
	}
	dayKey := local.Format(dashDateLayout)

	s.snapshotPurgeMu.Lock()
	if s.snapshotPurgeLastDate == dayKey {
		s.snapshotPurgeMu.Unlock()
		return
	}
	s.snapshotPurgeLastDate = dayKey
	s.snapshotPurgeMu.Unlock()

	if _, err := s.PurgeOldSnapshots(ctx); err != nil {
		// Allow retry on the next tick after a transient DB failure.
		s.snapshotPurgeMu.Lock()
		if s.snapshotPurgeLastDate == dayKey {
			s.snapshotPurgeLastDate = ""
		}
		s.snapshotPurgeMu.Unlock()
	}
}

// PurgeOldSnapshots clears stored job snapshots beyond the configured newest N
// per collection (or standalone job). Matches addax-admin ExecutionSnapshotRetention.
func (s *Scheduler) PurgeOldSnapshots(ctx context.Context) (int64, error) {
	keep := s.SnapshotRetentionCount()
	if keep < 1 {
		s.logger.Printf("WARN: execution snapshot retention is %d, refusing to purge", keep)
		return 0, nil
	}
	cleared, err := s.store.PurgeOldJobSnapshots(ctx, keep)
	if err != nil {
		s.logger.Printf("WARN: failed to purge old execution job snapshots (keep=%d): %v", keep, err)
		return cleared, err
	}
	if cleared > 0 {
		s.logger.Printf("INFO: cleared %d execution job snapshot(s) beyond the newest %d per collection/job", cleared, keep)
	}
	return cleared, nil
}
