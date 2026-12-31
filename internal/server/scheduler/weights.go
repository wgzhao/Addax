package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

const concurrencyConfigTTL = 30 * time.Second

// NormalizeNodeWeights validates and canonicalizes the NODE_WEIGHTS JSON object
// mapping worker hostnames (or worker IDs) to finite weights in [0.0, 1.0].
// Matches addax-admin's DictService.normalizeNodeWeights semantics.
func NormalizeNodeWeights(raw string) (string, map[string]float64, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "{}", map[string]float64{}, nil
	}
	var generic any
	if err := json.Unmarshal([]byte(trimmed), &generic); err != nil {
		return "", nil, fmt.Errorf("NODE_WEIGHTS is not valid JSON: %w", err)
	}
	obj, ok := generic.(map[string]any)
	if !ok {
		return "", nil, errors.New("NODE_WEIGHTS must be a JSON object mapping hostnames to weights")
	}

	normalized := make(map[string]float64, len(obj))
	keys := make([]string, 0, len(obj))
	for k, v := range obj {
		host := strings.TrimSpace(k)
		if host == "" {
			return "", nil, errors.New("NODE_WEIGHTS hostname must not be empty")
		}
		w, ok := v.(float64)
		if !ok {
			return "", nil, fmt.Errorf("weight for node %q must be a number", host)
		}
		if math.IsNaN(w) || math.IsInf(w, 0) || w < 0.0 || w > 1.0 {
			return "", nil, fmt.Errorf("weight for node %q must be between 0.0 and 1.0", host)
		}
		normalized[host] = w
		keys = append(keys, host)
	}
	sort.Strings(keys)

	var b strings.Builder
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		kb, _ := json.Marshal(k)
		vb, _ := json.Marshal(normalized[k])
		b.Write(kb)
		b.WriteByte(':')
		b.Write(vb)
	}
	b.WriteByte('}')
	return b.String(), normalized, nil
}

// EffectiveWorkerSlots computes a worker's effective concurrency limit using
// addax-admin's formula: max(1, floor(baseSlots * clamp(weight, 0, 1))).
// A baseSlots <= 0 means unbounded (returns 0).
func EffectiveWorkerSlots(baseSlots int, weight float64) int {
	if baseSlots <= 0 {
		return 0
	}
	if math.IsNaN(weight) || math.IsInf(weight, 0) {
		weight = 1.0
	} else if weight < 0 {
		weight = 0
	} else if weight > 1 {
		weight = 1
	}
	eff := int(math.Floor(float64(baseSlots) * weight))
	if eff < 1 {
		return 1
	}
	return eff
}

func weightForWorker(info WorkerInfo, weights map[string]float64) float64 {
	if len(weights) == 0 {
		return 1.0
	}
	if h := strings.TrimSpace(info.Hostname); h != "" {
		if w, ok := weights[h]; ok {
			return w
		}
	}
	if id := strings.TrimSpace(info.WorkerID); id != "" {
		if w, ok := weights[id]; ok {
			return w
		}
	}
	return 1.0
}

func effectiveSlotsForWorker(info WorkerInfo, weights map[string]float64, globalLimit int) (float64, int) {
	w := weightForWorker(info, weights)
	base := info.MaxSlots
	if base <= 0 {
		base = globalLimit
	}
	return w, EffectiveWorkerSlots(base, w)
}

// InvalidateConcurrencyConfig clears the cached NODE_WEIGHTS / CONCURRENT_LIMIT
// snapshot so the next worker listing or dispatch picks up changes immediately.
func (s *Scheduler) InvalidateConcurrencyConfig() {
	if s == nil {
		return
	}
	s.concMu.Lock()
	s.concLoadedAt = time.Time{}
	s.nodeWeights = nil
	s.concLimit = 0
	s.concMu.Unlock()
}

func (s *Scheduler) loadConcurrencyConfig(ctx context.Context) (int, map[string]float64) {
	if s == nil || s.store == nil {
		return store.DefaultConcurrentLimit, nil
	}
	now := time.Now()
	s.concMu.RLock()
	fresh := !s.concLoadedAt.IsZero() && now.Sub(s.concLoadedAt) < concurrencyConfigTTL
	cachedLimit := s.concLimit
	cachedWeights := s.nodeWeights
	s.concMu.RUnlock()
	if fresh {
		return cachedLimit, cachedWeights
	}

	limit := store.DefaultConcurrentLimit
	if it, err := s.store.GetSysItem(ctx, store.DictCodeSystemConfig, store.SettingConcurrentLimit); err == nil {
		if n, parseErr := strconv.Atoi(strings.TrimSpace(it.ItemValue)); parseErr == nil && n > 0 {
			limit = n
		}
	}
	var weights map[string]float64
	if it, err := s.store.GetSysItem(ctx, store.DictCodeSystemConfig, store.SettingNodeWeights); err == nil {
		_, parsed, parseErr := NormalizeNodeWeights(it.ItemValue)
		if parseErr != nil {
			if s.logger != nil {
				s.logger.Printf("WARN: failed to parse %s: %v; using default weight 1.0", store.SettingNodeWeights, parseErr)
			}
		} else {
			weights = parsed
		}
	}

	s.concMu.Lock()
	s.concLimit = limit
	s.nodeWeights = weights
	s.concLoadedAt = now
	s.concMu.Unlock()
	return limit, weights
}
