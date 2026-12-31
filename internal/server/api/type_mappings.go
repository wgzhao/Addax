package api

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

const hiveTypeMapCacheTTL = 60 * time.Second

// TypeMappingDTO exposes dict 2011 (source type -> HDFS/Hive target type)
// without leaking raw sys_items key/value fields.
type TypeMappingDTO struct {
	SourceType string `json:"sourceType"`
	TargetType string `json:"targetType"`
	Remark     string `json:"remark,omitempty"`
}

func (s *Server) getHiveTypeMapping(ctx context.Context) map[string]string {
	if s == nil || s.store == nil {
		return nil
	}
	now := time.Now()
	s.typeMapMu.RLock()
	cached := s.hiveTypeMap
	fresh := cached != nil && now.Sub(s.hiveTypeMapLoadedAt) < hiveTypeMapCacheTTL
	s.typeMapMu.RUnlock()
	if fresh {
		return cached
	}

	items, err := s.store.ListSysItems(ctx, store.DictCodeHiveTypeMap)
	if err != nil {
		s.logf("WARN: failed to load type mapping dict %d: %v; falling back to built-in rules", store.DictCodeHiveTypeMap, err)
		return nil
	}
	loaded := make(map[string]string, len(items))
	for _, it := range items {
		k := strings.ToLower(strings.TrimSpace(it.ItemKey))
		v := strings.TrimSpace(it.ItemValue)
		if k != "" && v != "" {
			loaded[k] = v
		}
	}
	s.typeMapMu.Lock()
	s.hiveTypeMap = loaded
	s.hiveTypeMapLoadedAt = now
	s.typeMapMu.Unlock()
	return loaded
}

func (s *Server) invalidateHiveTypeMapping() {
	if s == nil {
		return
	}
	s.typeMapMu.Lock()
	s.hiveTypeMap = nil
	s.hiveTypeMapLoadedAt = time.Time{}
	s.typeMapMu.Unlock()
}

func (s *Server) handleListTypeMappings(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListSysItems(r.Context(), store.DictCodeHiveTypeMap)
	if err != nil {
		s.logf("ERROR: failed to list type mappings: %v", err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	mappings := make([]TypeMappingDTO, 0, len(items))
	for _, it := range items {
		mappings = append(mappings, TypeMappingDTO{
			SourceType: it.ItemKey,
			TargetType: it.ItemValue,
			Remark:     it.Remark,
		})
	}
	sort.Slice(mappings, func(i, j int) bool {
		return mappings[i].SourceType < mappings[j].SourceType
	})
	writeJSON(w, http.StatusOK, map[string]any{"mappings": mappings})
}

func (s *Server) handleCreateTypeMapping(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	var req TypeMappingDTO
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	src := strings.TrimSpace(req.SourceType)
	dst := strings.TrimSpace(req.TargetType)
	if src == "" {
		writeError(w, http.StatusBadRequest, "sourceType is required")
		return
	}
	if dst == "" {
		writeError(w, http.StatusBadRequest, "targetType is required")
		return
	}
	if _, err := s.store.GetSysItem(r.Context(), store.DictCodeHiveTypeMap, src); err == nil {
		writeError(w, http.StatusConflict, "sourceType already exists: "+src)
		return
	} else if !errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	item := &store.SysItem{
		DictCode:  store.DictCodeHiveTypeMap,
		ItemKey:   src,
		ItemValue: dst,
		Remark:    strings.TrimSpace(req.Remark),
		UpdatedAt: time.Now().UnixMilli(),
	}
	if err := s.store.UpsertSysItem(r.Context(), item); err != nil {
		s.logf("ERROR: failed to create type mapping %q -> %q: %v", src, dst, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.invalidateHiveTypeMapping()
	s.recordAudit(r, "type_mapping.create", "type_mapping", src, "", store.AuditOutcomeSuccess, map[string]any{
		"sourceType": src,
		"targetType": dst,
	})
	s.logf("INFO: created type mapping %q -> %q", src, dst)
	writeJSON(w, http.StatusCreated, TypeMappingDTO{
		SourceType: item.ItemKey,
		TargetType: item.ItemValue,
		Remark:     item.Remark,
	})
}

func (s *Server) handleUpdateTypeMapping(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	src := strings.TrimSpace(r.PathValue("sourceType"))
	if src == "" {
		writeError(w, http.StatusBadRequest, "sourceType is required")
		return
	}
	var req TypeMappingDTO
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	dst := strings.TrimSpace(req.TargetType)
	if dst == "" {
		writeError(w, http.StatusBadRequest, "targetType is required")
		return
	}
	existing, err := s.store.GetSysItem(r.Context(), store.DictCodeHiveTypeMap, src)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "sourceType not found: "+src)
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	item := &store.SysItem{
		DictCode:  store.DictCodeHiveTypeMap,
		ItemKey:   existing.ItemKey,
		ItemValue: dst,
		Remark:    strings.TrimSpace(req.Remark),
		UpdatedAt: time.Now().UnixMilli(),
	}
	if err := s.store.UpsertSysItem(r.Context(), item); err != nil {
		s.logf("ERROR: failed to update type mapping %q -> %q: %v", src, dst, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.invalidateHiveTypeMapping()
	s.recordAudit(r, "type_mapping.update", "type_mapping", src, "", store.AuditOutcomeSuccess, map[string]any{
		"sourceType":    src,
		"oldTargetType": existing.ItemValue,
		"newTargetType": dst,
	})
	s.logf("INFO: updated type mapping %q: %q -> %q", src, existing.ItemValue, dst)
	writeJSON(w, http.StatusOK, TypeMappingDTO{
		SourceType: item.ItemKey,
		TargetType: item.ItemValue,
		Remark:     item.Remark,
	})
}

func (s *Server) handleDeleteTypeMapping(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	src := strings.TrimSpace(r.PathValue("sourceType"))
	if src == "" {
		writeError(w, http.StatusBadRequest, "sourceType is required")
		return
	}
	existing, err := s.store.GetSysItem(r.Context(), store.DictCodeHiveTypeMap, src)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "sourceType not found: "+src)
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if err := s.store.DeleteSysItem(r.Context(), store.DictCodeHiveTypeMap, existing.ItemKey); err != nil {
		s.logf("ERROR: failed to delete type mapping %q: %v", src, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.invalidateHiveTypeMapping()
	s.recordAudit(r, "type_mapping.delete", "type_mapping", src, "", store.AuditOutcomeSuccess, map[string]any{
		"sourceType": src,
		"targetType": existing.ItemValue,
	})
	s.logf("INFO: deleted type mapping %q (was %q)", src, existing.ItemValue)
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}
