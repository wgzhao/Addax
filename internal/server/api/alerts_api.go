package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

type alertChannelResponse struct {
	store.AlertChannel
	Config json.RawMessage `json:"config"`
}

func (s *Server) toChannelResponse(ch store.AlertChannel) alertChannelResponse {
	plain := ch.ConfigEncrypted
	if dec, err := s.secrets.Decrypt(ch.ConfigEncrypted); err == nil {
		plain = dec
	}
	return alertChannelResponse{
		AlertChannel: ch,
		Config:       MaskConfigJSON(json.RawMessage(plain)),
	}
}

func validAlertChannelType(t string) bool {
	switch strings.ToUpper(strings.TrimSpace(t)) {
	case store.AlertChannelWeCom, store.AlertChannelDingTalk, store.AlertChannelFeishu,
		store.AlertChannelSMTP, store.AlertChannelWebhook:
		return true
	default:
		return false
	}
}

// --- Alert Channels ---

func (s *Server) handleListAlertChannels(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListAlertChannels(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	resp := make([]alertChannelResponse, 0, len(items))
	for _, ch := range items {
		resp = append(resp, s.toChannelResponse(ch))
	}
	writeJSON(w, http.StatusOK, map[string]any{"channels": resp})
}

func (s *Server) handleGetAlertChannel(w http.ResponseWriter, r *http.Request) {
	ch, err := s.store.GetAlertChannel(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "alert channel not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s.toChannelResponse(*ch))
}

func (s *Server) handleCreateAlertChannel(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	var body struct {
		Name        string          `json:"name"`
		ChannelType string          `json:"channelType"`
		Config      json.RawMessage `json:"config"`
		Description string          `json:"description"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	name := strings.TrimSpace(body.Name)
	ctype := strings.ToUpper(strings.TrimSpace(body.ChannelType))
	if name == "" || !validAlertChannelType(ctype) {
		writeError(w, http.StatusBadRequest, "name and valid channelType (WECOM|DINGTALK|FEISHU|SMTP|WEBHOOK) are required")
		return
	}
	if len(body.Config) == 0 || !json.Valid(body.Config) {
		writeError(w, http.StatusBadRequest, "config must be valid JSON")
		return
	}
	encCfg, err := s.secrets.Encrypt(string(body.Config))
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	now := time.Now().UnixMilli()
	ch := &store.AlertChannel{
		ID:              "ach-" + randomHex(6),
		Name:            name,
		ChannelType:     ctype,
		ConfigEncrypted: encCfg,
		Enabled:         false, // Must pass test-send gate before enabling.
		TestPassed:      false,
		Description:     strings.TrimSpace(body.Description),
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	if err := s.store.CreateAlertChannel(r.Context(), ch); err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	s.recordAudit(r, "alert.channel.create", "alert_channel", ch.ID, "", store.AuditOutcomeSuccess, map[string]any{"name": ch.Name, "type": ch.ChannelType})
	writeJSON(w, http.StatusCreated, s.toChannelResponse(*ch))
}

func (s *Server) handleUpdateAlertChannel(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	id := r.PathValue("id")
	ch, err := s.store.GetAlertChannel(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "alert channel not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	var body struct {
		Name        string          `json:"name"`
		ChannelType string          `json:"channelType"`
		Config      json.RawMessage `json:"config"`
		Description *string         `json:"description"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(body.Name) != "" {
		ch.Name = strings.TrimSpace(body.Name)
	}
	if strings.TrimSpace(body.ChannelType) != "" {
		ctype := strings.ToUpper(strings.TrimSpace(body.ChannelType))
		if !validAlertChannelType(ctype) {
			writeError(w, http.StatusBadRequest, "invalid channelType")
			return
		}
		if ctype != ch.ChannelType {
			ch.ChannelType = ctype
			ch.TestPassed = false
			ch.Enabled = false
		}
	}
	if body.Description != nil {
		ch.Description = strings.TrimSpace(*body.Description)
	}
	if len(body.Config) > 0 {
		if !json.Valid(body.Config) {
			writeError(w, http.StatusBadRequest, "config must be valid JSON")
			return
		}
		existingPlain, _ := s.secrets.Decrypt(ch.ConfigEncrypted)
		merged := MergeMaskedConfig(json.RawMessage(existingPlain), body.Config)
		encCfg, err := s.secrets.Encrypt(string(merged))
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		ch.ConfigEncrypted = encCfg
		ch.TestPassed = false
		ch.Enabled = false
	}
	ch.UpdatedAt = time.Now().UnixMilli()
	if err := s.store.UpdateAlertChannel(r.Context(), ch); err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	s.recordAudit(r, "alert.channel.update", "alert_channel", ch.ID, "", store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, s.toChannelResponse(*ch))
}

func (s *Server) handleDeleteAlertChannel(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	id := r.PathValue("id")
	if err := s.store.DeleteAlertChannel(r.Context(), id); errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "alert channel not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "alert.channel.delete", "alert_channel", id, "", store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

func (s *Server) handleTestAlertChannel(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	id := r.PathValue("id")
	ch, err := s.alerts.TestChannel(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "alert channel not found")
		return
	}
	if err != nil {
		s.recordAudit(r, "alert.channel.test", "alert_channel", id, "", store.AuditOutcomeFailed, map[string]any{"error": err.Error()})
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"ok":      false,
			"error":   err.Error(),
			"channel": s.toChannelResponse(*ch),
		})
		return
	}
	s.recordAudit(r, "alert.channel.test", "alert_channel", id, "", store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"channel": s.toChannelResponse(*ch),
	})
}

func (s *Server) handleSetAlertChannelEnabled(enable bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.requireAdmin(w, r) {
			return
		}
		id := r.PathValue("id")
		ch, err := s.store.GetAlertChannel(r.Context(), id)
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "alert channel not found")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if enable && !ch.TestPassed {
			writeError(w, http.StatusConflict, "channel must pass test-send before it can be enabled")
			return
		}
		ch.Enabled = enable
		ch.UpdatedAt = time.Now().UnixMilli()
		if err := s.store.UpdateAlertChannel(r.Context(), ch); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		action := "alert.channel.disable"
		if enable {
			action = "alert.channel.enable"
		}
		s.recordAudit(r, action, "alert_channel", ch.ID, "", store.AuditOutcomeSuccess, nil)
		writeJSON(w, http.StatusOK, s.toChannelResponse(*ch))
	}
}

// --- Alert Rules ---

func (s *Server) handleListAlertRules(w http.ResponseWriter, r *http.Request) {
	rules, err := s.store.ListAlertRules(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rules": rules})
}

func (s *Server) handleCreateAlertRule(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	var body struct {
		Name        string   `json:"name"`
		EventType   string   `json:"eventType"`
		ScopeType   string   `json:"scopeType"`
		ScopeID     string   `json:"scopeId"`
		ChannelIDs  []string `json:"channelIds"`
		Enabled     *bool    `json:"enabled"`
		Description string   `json:"description"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	name := strings.TrimSpace(body.Name)
	if name == "" {
		writeError(w, http.StatusBadRequest, "name is required")
		return
	}
	eventType := strings.ToUpper(strings.TrimSpace(body.EventType))
	if eventType == "" {
		eventType = "*"
	}
	scopeType := strings.ToUpper(strings.TrimSpace(body.ScopeType))
	if scopeType == "" {
		scopeType = store.AlertScopeGlobal
	}
	enabled := true
	if body.Enabled != nil {
		enabled = *body.Enabled
	}
	now := time.Now().UnixMilli()
	rule := &store.AlertRule{
		ID:          "ar-" + randomHex(6),
		Name:        name,
		EventType:   eventType,
		ScopeType:   scopeType,
		ScopeID:     strings.TrimSpace(body.ScopeID),
		ChannelIDs:  body.ChannelIDs,
		Enabled:     enabled,
		Description: strings.TrimSpace(body.Description),
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if err := s.store.CreateAlertRule(r.Context(), rule); err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	s.recordAudit(r, "alert.rule.create", "alert_rule", rule.ID, "", store.AuditOutcomeSuccess, map[string]any{"name": rule.Name})
	writeJSON(w, http.StatusCreated, rule)
}

func (s *Server) handleUpdateAlertRule(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	id := r.PathValue("id")
	rule, err := s.store.GetAlertRule(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "alert rule not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	var body struct {
		Name        string   `json:"name"`
		EventType   string   `json:"eventType"`
		ScopeType   string   `json:"scopeType"`
		ScopeID     *string  `json:"scopeId"`
		ChannelIDs  []string `json:"channelIds"`
		Enabled     *bool    `json:"enabled"`
		Description *string  `json:"description"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(body.Name) != "" {
		rule.Name = strings.TrimSpace(body.Name)
	}
	if strings.TrimSpace(body.EventType) != "" {
		rule.EventType = strings.ToUpper(strings.TrimSpace(body.EventType))
	}
	if strings.TrimSpace(body.ScopeType) != "" {
		rule.ScopeType = strings.ToUpper(strings.TrimSpace(body.ScopeType))
	}
	if body.ScopeID != nil {
		rule.ScopeID = strings.TrimSpace(*body.ScopeID)
	}
	if body.ChannelIDs != nil {
		rule.ChannelIDs = body.ChannelIDs
	}
	if body.Enabled != nil {
		rule.Enabled = *body.Enabled
	}
	if body.Description != nil {
		rule.Description = strings.TrimSpace(*body.Description)
	}
	rule.UpdatedAt = time.Now().UnixMilli()
	if err := s.store.UpdateAlertRule(r.Context(), rule); err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	s.recordAudit(r, "alert.rule.update", "alert_rule", rule.ID, "", store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, rule)
}

func (s *Server) handleDeleteAlertRule(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	id := r.PathValue("id")
	if err := s.store.DeleteAlertRule(r.Context(), id); errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "alert rule not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "alert.rule.delete", "alert_rule", id, "", store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

// --- Alert Silences ---

func (s *Server) handleListAlertSilences(w http.ResponseWriter, r *http.Request) {
	var activeAt int64
	if strings.EqualFold(r.URL.Query().Get("activeOnly"), "true") {
		activeAt = time.Now().UnixMilli()
	}
	items, err := s.store.ListAlertSilences(r.Context(), activeAt)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"silences": items})
}

func (s *Server) handleCreateAlertSilence(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	var body struct {
		Name      string `json:"name"`
		EventType string `json:"eventType"`
		ScopeType string `json:"scopeType"`
		ScopeID   string `json:"scopeId"`
		StartsAt  int64  `json:"startsAt"`
		EndsAt    int64  `json:"endsAt"`
		Reason    string `json:"reason"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(body.Name) == "" || body.EndsAt <= body.StartsAt {
		writeError(w, http.StatusBadRequest, "name and valid startsAt < endsAt are required")
		return
	}
	eventType := strings.ToUpper(strings.TrimSpace(body.EventType))
	if eventType == "" {
		eventType = "*"
	}
	scopeType := strings.ToUpper(strings.TrimSpace(body.ScopeType))
	if scopeType == "" {
		scopeType = store.AlertScopeGlobal
	}
	createdBy := "admin"
	if p := principalFromContext(r.Context()); p != nil {
		createdBy = p.Username
	}
	sil := &store.AlertSilence{
		ID:        "as-" + randomHex(6),
		Name:      strings.TrimSpace(body.Name),
		EventType: eventType,
		ScopeType: scopeType,
		ScopeID:   strings.TrimSpace(body.ScopeID),
		StartsAt:  body.StartsAt,
		EndsAt:    body.EndsAt,
		Reason:    strings.TrimSpace(body.Reason),
		CreatedBy: createdBy,
		CreatedAt: time.Now().UnixMilli(),
	}
	if err := s.store.CreateAlertSilence(r.Context(), sil); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "alert.silence.create", "alert_silence", sil.ID, "", store.AuditOutcomeSuccess, map[string]any{"name": sil.Name})
	writeJSON(w, http.StatusCreated, sil)
}

func (s *Server) handleDeleteAlertSilence(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	id := r.PathValue("id")
	if err := s.store.DeleteAlertSilence(r.Context(), id); errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "alert silence not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "alert.silence.delete", "alert_silence", id, "", store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

// --- Alert Events & Deliveries ---

func (s *Server) handleListAlertEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	paged, page, pageSize, err := s.parsePageParams(r, "alert-events.list", defaultListPageSize, maxListPageSize)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !paged {
		limit, _ := strconv.Atoi(q.Get("limit"))
		items, err := s.store.ListAlertEvents(r.Context(), q.Get("status"), q.Get("eventType"), limit)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"events": items})
		return
	}
	items, total, err := s.store.ListAlertEventsPage(r.Context(), q.Get("status"), q.Get("eventType"), page, pageSize)
	if err != nil {
		s.logf("ERROR: alert-events.list paged failed (page=%d pageSize=%d): %v", page, pageSize, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"events":     items,
		"page":       page,
		"pageSize":   pageSize,
		"total":      total,
		"totalPages": calcTotalPages(total, pageSize),
	})
}

func (s *Server) handleResolveAlertEvent(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	ev, err := s.store.GetAlertEvent(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "alert event not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	now := time.Now().UnixMilli()
	ev.Status = store.AlertStatusResolved
	ev.ResolvedAt = now
	ev.LastSeenAt = now
	if err := s.store.UpdateAlertEvent(r.Context(), ev); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "alert.event.resolve", "alert_event", ev.ID, ev.SourceID, store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, ev)
}

func (s *Server) handleListAlertDeliveries(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	paged, page, pageSize, err := s.parsePageParams(r, "alert-deliveries.list", defaultListPageSize, maxListPageSize)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !paged {
		limit, _ := strconv.Atoi(q.Get("limit"))
		items, err := s.store.ListAlertDeliveries(r.Context(), q.Get("eventId"), q.Get("status"), limit)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deliveries": items})
		return
	}
	items, total, err := s.store.ListAlertDeliveriesPage(r.Context(), q.Get("eventId"), q.Get("status"), page, pageSize)
	if err != nil {
		s.logf("ERROR: alert-deliveries.list paged failed (page=%d pageSize=%d): %v", page, pageSize, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"deliveries": items,
		"page":       page,
		"pageSize":   pageSize,
		"total":      total,
		"totalPages": calcTotalPages(total, pageSize),
	})
}

func (s *Server) handleRetryAlertDelivery(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	d, err := s.alerts.DeliverNow(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "alert delivery not found")
		return
	}
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error(), "delivery": d})
		return
	}
	s.recordAudit(r, "alert.delivery.retry", "alert_delivery", d.ID, "", store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, d)
}
