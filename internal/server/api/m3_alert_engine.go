package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

// AlertEngine coordinates failure fact recording, alert event deduplication,
// rule-to-channel routing, silence window evaluation, and retryable delivery.
type AlertEngine struct {
	st       store.Store
	secrets  *SecretBox
	notifier *AlertNotifier
	logger   *log.Logger
}

// NewAlertEngine constructs an AlertEngine.
func NewAlertEngine(st store.Store, secrets *SecretBox, logger *log.Logger) *AlertEngine {
	if secrets == nil {
		secrets = NewSecretBox("", "")
	}
	if logger == nil {
		logger = log.New(os.Stderr, "[addax-alert] ", log.LstdFlags)
	}
	return &AlertEngine{
		st:       st,
		secrets:  secrets,
		notifier: NewAlertNotifier(),
		logger:   logger,
	}
}

// StartRetryLoop periodically retries due failed/pending alert deliveries until
// ctx is cancelled.
func (eng *AlertEngine) StartRetryLoop(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				eng.ProcessDueRetries(ctx)
			}
		}
	}()
}

// ProcessDueRetries scans and retries all deliveries whose next_retry_at is due.
func (eng *AlertEngine) ProcessDueRetries(ctx context.Context) {
	due, err := eng.st.ListDueAlertDeliveries(ctx, time.Now().UnixMilli(), 20)
	if err != nil {
		eng.logger.Printf("list due alert deliveries: %v", err)
		return
	}
	for i := range due {
		_, _ = eng.DeliverNow(ctx, due[i].ID)
	}
}

// RecordExecutionOutcome handles terminal execution transitions:
//   - failed: persists a structured FailureFact and opens/updates a COLLECTION_FAILED AlertEvent
//   - succeeded: resolves any OPEN AlertEvent for the same collection/job and emits COLLECTION_RECOVERED
func (eng *AlertEngine) RecordExecutionOutcome(ctx context.Context, ex *store.Execution) {
	if ex == nil || !workerproto.IsTerminalStatus(ex.Status) {
		return
	}

	var (
		sourceID       string
		sourceName     string
		collectionName = ex.JobName
	)
	if ex.CollectionID != "" {
		if col, err := eng.st.GetCollection(ctx, ex.CollectionID); err == nil {
			sourceID = col.SourceID
			sourceName = col.SourceName
			collectionName = col.Name
		}
	}

	eventKey := "job:" + ex.JobID
	if ex.CollectionID != "" {
		eventKey = "collection:" + ex.CollectionID
	}

	switch ex.Status {
	case workerproto.StatusFailed:
		var logTail string
		if logs, err := eng.st.ListLogs(ctx, ex.ID, 0, 200); err == nil && len(logs) > 0 {
			start := 0
			if len(logs) > 30 {
				start = len(logs) - 30
			}
			var sb strings.Builder
			for _, l := range logs[start:] {
				sb.WriteString(l.Data)
				if !strings.HasSuffix(l.Data, "\n") {
					sb.WriteByte('\n')
				}
			}
			logTail = sb.String()
		}

		cf := ClassifyFailureWithExitCode(ex.ExitCode, "", ex.ErrorMessage, logTail)
		now := time.Now().UnixMilli()
		fact := &store.FailureFact{
			ID:             "ff-" + randomHex(6),
			ExecutionID:    ex.ID,
			CollectionID:   ex.CollectionID,
			SourceID:       sourceID,
			SourceName:     sourceName,
			CollectionName: collectionName,
			BizDate:        ex.BizDate,
			Stage:          cf.Stage,
			Category:       cf.Category,
			ExitCode:       ex.ExitCode,
			Fingerprint:    cf.Fingerprint,
			Summary:        cf.Summary,
			Detail:         cf.Detail,
			LogRef:         ex.ID,
			CreatedAt:      now,
		}
		if err := eng.st.CreateFailureFact(ctx, fact); err != nil {
			eng.logger.Printf("create failure fact exec=%s: %v", ex.ID, err)
		}

		payload, _ := json.Marshal(map[string]any{
			"failureFactId": fact.ID,
			"stage":         fact.Stage,
			"category":      fact.Category,
			"fingerprint":   fact.Fingerprint,
			"bizDate":       ex.BizDate,
			"executionId":   ex.ID,
		})
		title := fmt.Sprintf("采集失败: %s", collectionName)
		msg := fmt.Sprintf("阶段: %s | 类别: %s | 业务日期: %s\n摘要: %s\n执行ID: %s",
			fact.Stage, fact.Category, ex.BizDate, fact.Summary, ex.ID)
		_, _ = eng.EmitEvent(ctx, AlertEmitInput{
			EventKey:     eventKey,
			EventType:    store.AlertEventCollectionFailed,
			Severity:     store.AlertSeverityCritical,
			SourceID:     sourceID,
			CollectionID: ex.CollectionID,
			ExecutionID:  ex.ID,
			Title:        title,
			Message:      msg,
			Payload:      payload,
		})

	case workerproto.StatusSucceeded:
		openEv, err := eng.st.GetOpenAlertEventByKey(ctx, eventKey)
		if err != nil || openEv == nil {
			return
		}
		now := time.Now().UnixMilli()
		openEv.Status = store.AlertStatusResolved
		openEv.ResolvedAt = now
		openEv.LastSeenAt = now
		if err := eng.st.UpdateAlertEvent(ctx, openEv); err != nil {
			eng.logger.Printf("resolve alert event %s: %v", openEv.ID, err)
		}

		payload, _ := json.Marshal(map[string]any{
			"resolvedEventId": openEv.ID,
			"bizDate":         ex.BizDate,
			"executionId":     ex.ID,
			"totalRows":       ex.TotalRows,
		})
		title := fmt.Sprintf("采集已恢复: %s", collectionName)
		msg := fmt.Sprintf("业务日期: %s | 写入行数: %d | 执行ID: %s", ex.BizDate, ex.TotalRows, ex.ID)
		_, _ = eng.EmitEvent(ctx, AlertEmitInput{
			EventKey:       eventKey + ":recovered:" + ex.ID,
			EventType:      store.AlertEventCollectionRecovered,
			Severity:       store.AlertSeverityInfo,
			SourceID:       sourceID,
			CollectionID:   ex.CollectionID,
			ExecutionID:    ex.ID,
			Title:          title,
			Message:        msg,
			Payload:        payload,
			AutoResolved:   true,
			SkipOpenDedupe: true,
		})
	}
}

// AlertEmitInput describes an alert condition to record and dispatch.
type AlertEmitInput struct {
	EventKey       string
	EventType      string
	Severity       string
	SourceID       string
	CollectionID   string
	ExecutionID    string
	Title          string
	Message        string
	Payload        json.RawMessage
	AutoResolved   bool
	SkipOpenDedupe bool
}

// EmitEvent persists (or updates an OPEN deduplicated) AlertEvent, matches
// rules & silences, creates AlertDelivery rows, and attempts delivery.
func (eng *AlertEngine) EmitEvent(ctx context.Context, in AlertEmitInput) (*store.AlertEvent, error) {
	now := time.Now().UnixMilli()
	if strings.TrimSpace(in.Severity) == "" {
		in.Severity = store.AlertSeverityCritical
	}
	if strings.TrimSpace(in.EventKey) == "" {
		in.EventKey = strings.ToLower(in.EventType) + ":" + randomHex(6)
	}

	var ev *store.AlertEvent
	if !in.SkipOpenDedupe {
		existing, err := eng.st.GetOpenAlertEventByKey(ctx, in.EventKey)
		if err == nil && existing != nil {
			existing.OccurrenceCount++
			existing.LastSeenAt = now
			existing.ExecutionID = in.ExecutionID
			existing.Title = in.Title
			existing.Message = in.Message
			if len(in.Payload) > 0 {
				existing.Payload = in.Payload
			}
			if err := eng.st.UpdateAlertEvent(ctx, existing); err != nil {
				return nil, err
			}
			ev = existing
		}
	}

	if ev == nil {
		status := store.AlertStatusOpen
		var resolvedAt int64
		if in.AutoResolved {
			status = store.AlertStatusResolved
			resolvedAt = now
		}
		ev = &store.AlertEvent{
			ID:              "ae-" + randomHex(6),
			EventKey:        in.EventKey,
			EventType:       in.EventType,
			Severity:        in.Severity,
			Status:          status,
			SourceID:        in.SourceID,
			CollectionID:    in.CollectionID,
			ExecutionID:     in.ExecutionID,
			Title:           in.Title,
			Message:         in.Message,
			Payload:         in.Payload,
			OccurrenceCount: 1,
			FirstSeenAt:     now,
			LastSeenAt:      now,
			ResolvedAt:      resolvedAt,
		}
		if err := eng.st.CreateAlertEvent(ctx, ev); err != nil {
			return nil, err
		}
	}

	channels, err := eng.resolveTargetChannels(ctx, ev)
	if err != nil {
		return ev, err
	}
	if len(channels) == 0 {
		return ev, nil
	}

	silenced, silenceReason := eng.isSilenced(ctx, ev, now)

	for _, ch := range channels {
		d := &store.AlertDelivery{
			ID:          "ad-" + randomHex(6),
			EventID:     ev.ID,
			ChannelID:   ch.ID,
			ChannelName: ch.Name,
			ChannelType: ch.ChannelType,
			Status:      store.DeliveryStatusPending,
			Attempts:    0,
			MaxAttempts: 3,
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		if silenced {
			d.Status = store.DeliveryStatusSilenced
			d.ErrorMessage = silenceReason
			_ = eng.st.CreateAlertDelivery(ctx, d)
			continue
		}
		if err := eng.st.CreateAlertDelivery(ctx, d); err != nil {
			eng.logger.Printf("create alert delivery event=%s ch=%s: %v", ev.ID, ch.ID, err)
			continue
		}
		_, _ = eng.deliver(ctx, d, ev, &ch)
	}
	return ev, nil
}

// DeliverNow executes an immediate delivery attempt for an existing delivery ID.
func (eng *AlertEngine) DeliverNow(ctx context.Context, deliveryID string) (*store.AlertDelivery, error) {
	d, err := eng.st.GetAlertDelivery(ctx, deliveryID)
	if err != nil {
		return nil, err
	}
	ev, err := eng.st.GetAlertEvent(ctx, d.EventID)
	if err != nil {
		return nil, err
	}
	ch, err := eng.st.GetAlertChannel(ctx, d.ChannelID)
	if err != nil {
		return nil, err
	}
	return eng.deliver(ctx, d, ev, ch)
}

func (eng *AlertEngine) deliver(ctx context.Context, d *store.AlertDelivery, ev *store.AlertEvent, ch *store.AlertChannel) (*store.AlertDelivery, error) {
	plainCfg, err := eng.secrets.Decrypt(ch.ConfigEncrypted)
	now := time.Now().UnixMilli()
	d.Attempts++
	d.UpdatedAt = now
	if err != nil {
		d.Status = store.DeliveryStatusFailed
		d.ErrorMessage = fmt.Sprintf("decrypt channel config: %v", err)
		d.NextRetryAt = 0
		_ = eng.st.UpdateAlertDelivery(ctx, d)
		return d, err
	}

	code, body, sendErr := eng.notifier.Send(ctx, ch.ChannelType, plainCfg, ev.Title, ev.Message, ev.Payload)
	d.ResponseCode = code
	d.ResponseBody = truncateAlertStr(body, 1024)
	if sendErr == nil {
		d.Status = store.DeliveryStatusSent
		d.ErrorMessage = ""
		d.NextRetryAt = 0
		d.SentAt = now
	} else {
		d.ErrorMessage = truncateAlertStr(sendErr.Error(), 1024)
		if d.Attempts < d.MaxAttempts {
			d.Status = store.DeliveryStatusPending
			d.NextRetryAt = now + alertRetryBackoff(d.Attempts).Milliseconds()
		} else {
			d.Status = store.DeliveryStatusFailed
			d.NextRetryAt = 0
		}
	}
	_ = eng.st.UpdateAlertDelivery(ctx, d)
	return d, sendErr
}

// TestChannel sends a synthetic test alert through ch and updates its
// test_passed gate in the store.
func (eng *AlertEngine) TestChannel(ctx context.Context, channelID string) (*store.AlertChannel, error) {
	ch, err := eng.st.GetAlertChannel(ctx, channelID)
	if err != nil {
		return nil, err
	}
	plainCfg, err := eng.secrets.Decrypt(ch.ConfigEncrypted)
	now := time.Now().UnixMilli()
	ch.LastTestedAt = now
	ch.UpdatedAt = now
	if err != nil {
		ch.TestPassed = false
		ch.Enabled = false
		ch.LastTestError = err.Error()
		_ = eng.st.UpdateAlertChannel(ctx, ch)
		return ch, err
	}

	_, _, sendErr := eng.notifier.Send(
		ctx,
		ch.ChannelType,
		plainCfg,
		"Addax Server 告警通道测试",
		fmt.Sprintf("通道 %s (%s) 连通性测试成功。", ch.Name, ch.ChannelType),
		json.RawMessage(`{"test":true}`),
	)
	if sendErr != nil {
		ch.TestPassed = false
		ch.Enabled = false
		ch.LastTestError = truncateAlertStr(sendErr.Error(), 1024)
		_ = eng.st.UpdateAlertChannel(ctx, ch)
		return ch, sendErr
	}

	ch.TestPassed = true
	ch.LastTestError = ""
	if err := eng.st.UpdateAlertChannel(ctx, ch); err != nil {
		return ch, err
	}
	return ch, nil
}

func (eng *AlertEngine) resolveTargetChannels(ctx context.Context, ev *store.AlertEvent) ([]store.AlertChannel, error) {
	allChannels, err := eng.st.ListAlertChannels(ctx)
	if err != nil {
		return nil, err
	}
	var allEnabled []store.AlertChannel
	for _, ch := range allChannels {
		if ch.Enabled {
			allEnabled = append(allEnabled, ch)
		}
	}
	if len(allEnabled) == 0 {
		return nil, nil
	}

	rules, err := eng.st.ListAlertRules(ctx)
	if err != nil {
		return nil, err
	}

	matchedIDs := make(map[string]bool)
	anyRuleMatched := false
	for _, r := range rules {
		if !r.Enabled {
			continue
		}
		if !alertRuleMatches(r.EventType, r.ScopeType, r.ScopeID, ev) {
			continue
		}
		anyRuleMatched = true
		for _, cid := range r.ChannelIDs {
			matchedIDs[cid] = true
		}
	}

	if !anyRuleMatched {
		return allEnabled, nil
	}

	var selected []store.AlertChannel
	for _, ch := range allEnabled {
		if matchedIDs[ch.ID] {
			selected = append(selected, ch)
		}
	}
	return selected, nil
}

func (eng *AlertEngine) isSilenced(ctx context.Context, ev *store.AlertEvent, nowMs int64) (bool, string) {
	silences, err := eng.st.ListAlertSilences(ctx, nowMs)
	if err != nil || len(silences) == 0 {
		return false, ""
	}
	for _, sil := range silences {
		if alertRuleMatches(sil.EventType, sil.ScopeType, sil.ScopeID, ev) {
			reason := strings.TrimSpace(sil.Reason)
			if reason == "" {
				reason = "silenced by window " + sil.Name
			}
			return true, reason
		}
	}
	return false, ""
}

func alertRuleMatches(eventType, scopeType, scopeID string, ev *store.AlertEvent) bool {
	et := strings.ToUpper(strings.TrimSpace(eventType))
	if et != "" && et != "*" && et != strings.ToUpper(ev.EventType) {
		return false
	}
	switch strings.ToUpper(strings.TrimSpace(scopeType)) {
	case "", store.AlertScopeGlobal:
		return true
	case store.AlertScopeSource:
		return scopeID != "" && scopeID == ev.SourceID
	case store.AlertScopeCollection:
		return scopeID != "" && scopeID == ev.CollectionID
	default:
		return false
	}
}

func alertRetryBackoff(attempt int) time.Duration {
	switch attempt {
	case 1:
		return 30 * time.Second
	case 2:
		return 2 * time.Minute
	default:
		return 5 * time.Minute
	}
}

func truncateAlertStr(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
