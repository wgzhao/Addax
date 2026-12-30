package store

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"
)

func TestM3StoreFailureFactsAndAggregation(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "m3.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	now := time.Now().UnixMilli()

	facts := []*FailureFact{
		{
			ID:             "ff-1",
			ExecutionID:    "ex-1",
			CollectionID:   "col-1",
			SourceID:       "src-1",
			SourceName:     "core_pg",
			CollectionName: "orders",
			BizDate:        "2026-12-29",
			Stage:          FailureStageExecution,
			Category:       FailureCategoryNetwork,
			Fingerprint:    "aaaa1111bbbb2222",
			Summary:        "dial tcp 10.0.0.1:5432: connection refused",
			Detail:         "full trace 1",
			LogRef:         "ex-1",
			CreatedAt:      now - 2000,
		},
		{
			ID:             "ff-2",
			ExecutionID:    "ex-2",
			CollectionID:   "col-2",
			SourceID:       "src-1",
			SourceName:     "core_pg",
			CollectionName: "customers",
			BizDate:        "2026-12-29",
			Stage:          FailureStageExecution,
			Category:       FailureCategoryNetwork,
			Fingerprint:    "aaaa1111bbbb2222",
			Summary:        "dial tcp 10.0.0.2:5432: connection refused",
			Detail:         "full trace 2",
			LogRef:         "ex-2",
			CreatedAt:      now - 1000,
		},
		{
			ID:             "ff-3",
			ExecutionID:    "ex-3",
			CollectionID:   "col-3",
			SourceID:       "src-2",
			SourceName:     "crm_mysql",
			CollectionName: "tickets",
			BizDate:        "2026-12-29",
			Stage:          FailureStagePrepare,
			Category:       FailureCategoryAuth,
			Fingerprint:    "cccc3333dddd4444",
			Summary:        "Access denied for user",
			Detail:         "full trace 3",
			LogRef:         "ex-3",
			CreatedAt:      now,
		},
	}
	for _, f := range facts {
		if err := st.CreateFailureFact(ctx, f); err != nil {
			t.Fatalf("CreateFailureFact(%s): %v", f.ID, err)
		}
	}

	got, err := st.GetFailureFact(ctx, "ff-2")
	if err != nil {
		t.Fatalf("GetFailureFact: %v", err)
	}
	if got.CollectionName != "customers" || got.Category != FailureCategoryNetwork {
		t.Fatalf("unexpected failure fact: %+v", got)
	}

	list, err := st.ListFailureFacts(ctx, FailureFilter{SourceID: "src-1"})
	if err != nil {
		t.Fatalf("ListFailureFacts: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("expected 2 failure facts for src-1, got %d", len(list))
	}

	aggs, err := st.AggregateFailureFacts(ctx, FailureFilter{})
	if err != nil {
		t.Fatalf("AggregateFailureFacts: %v", err)
	}
	if len(aggs) != 2 {
		t.Fatalf("expected 2 fingerprint aggregates, got %d", len(aggs))
	}
	if aggs[0].Fingerprint != "aaaa1111bbbb2222" || aggs[0].Count != 2 || aggs[0].AffectedCollections != 2 {
		t.Fatalf("unexpected top aggregate: %+v", aggs[0])
	}
}

func TestM3StoreAlertsLifecycle(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "m3-alerts.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	now := time.Now().UnixMilli()

	ch := &AlertChannel{
		ID:              "ach-1",
		Name:            "ops-webhook",
		ChannelType:     AlertChannelWebhook,
		ConfigEncrypted: "enc:v2:dummy",
		Enabled:         false,
		TestPassed:      false,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	if err := st.CreateAlertChannel(ctx, ch); err != nil {
		t.Fatalf("CreateAlertChannel: %v", err)
	}
	ch.TestPassed = true
	ch.Enabled = true
	ch.UpdatedAt = now + 100
	if err := st.UpdateAlertChannel(ctx, ch); err != nil {
		t.Fatalf("UpdateAlertChannel: %v", err)
	}

	rule := &AlertRule{
		ID:         "ar-1",
		Name:       "all-failures",
		EventType:  AlertEventCollectionFailed,
		ScopeType:  AlertScopeGlobal,
		ChannelIDs: []string{"ach-1"},
		Enabled:    true,
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	if err := st.CreateAlertRule(ctx, rule); err != nil {
		t.Fatalf("CreateAlertRule: %v", err)
	}
	rules, err := st.ListAlertRules(ctx)
	if err != nil || len(rules) != 1 || len(rules[0].ChannelIDs) != 1 || rules[0].ChannelIDs[0] != "ach-1" {
		t.Fatalf("unexpected alert rules: %+v, err=%v", rules, err)
	}

	sil := &AlertSilence{
		ID:        "as-1",
		Name:      "maint",
		EventType: "*",
		ScopeType: AlertScopeGlobal,
		StartsAt:  now - 60000,
		EndsAt:    now + 60000,
		Reason:    "window",
		CreatedBy: "admin",
		CreatedAt: now,
	}
	if err := st.CreateAlertSilence(ctx, sil); err != nil {
		t.Fatalf("CreateAlertSilence: %v", err)
	}
	active, err := st.ListAlertSilences(ctx, now)
	if err != nil || len(active) != 1 {
		t.Fatalf("expected 1 active silence, got %d (err=%v)", len(active), err)
	}
	expired, err := st.ListAlertSilences(ctx, now+120000)
	if err != nil || len(expired) != 0 {
		t.Fatalf("expected 0 active silences after endsAt, got %d (err=%v)", len(expired), err)
	}

	ev := &AlertEvent{
		ID:              "ae-1",
		EventKey:        "collection:col-1",
		EventType:       AlertEventCollectionFailed,
		Severity:        AlertSeverityCritical,
		Status:          AlertStatusOpen,
		SourceID:        "src-1",
		CollectionID:    "col-1",
		ExecutionID:     "ex-1",
		Title:           "failed",
		Message:         "boom",
		Payload:         json.RawMessage(`{"x":1}`),
		OccurrenceCount: 1,
		FirstSeenAt:     now,
		LastSeenAt:      now,
	}
	if err := st.CreateAlertEvent(ctx, ev); err != nil {
		t.Fatalf("CreateAlertEvent: %v", err)
	}
	openEv, err := st.GetOpenAlertEventByKey(ctx, "collection:col-1")
	if err != nil || openEv == nil || openEv.ID != "ae-1" {
		t.Fatalf("GetOpenAlertEventByKey failed: ev=%+v err=%v", openEv, err)
	}

	del := &AlertDelivery{
		ID:          "ad-1",
		EventID:     "ae-1",
		ChannelID:   "ach-1",
		ChannelName: "ops-webhook",
		ChannelType: AlertChannelWebhook,
		Status:      DeliveryStatusPending,
		Attempts:    1,
		MaxAttempts: 3,
		NextRetryAt: now - 100,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if err := st.CreateAlertDelivery(ctx, del); err != nil {
		t.Fatalf("CreateAlertDelivery: %v", err)
	}
	due, err := st.ListDueAlertDeliveries(ctx, now, 10)
	if err != nil || len(due) != 1 || due[0].ID != "ad-1" {
		t.Fatalf("expected 1 due delivery, got %+v (err=%v)", due, err)
	}
}

func TestM3StoreUsersGrantsAndAudit(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "m3-auth.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	now := time.Now().UnixMilli()

	u := &User{
		ID:           "usr-1",
		Username:     "alice",
		PasswordHash: "$2a$10$dummy",
		Role:         RoleUser,
		DisplayName:  "Alice",
		Enabled:      true,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if err := st.CreateUser(ctx, u); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	cnt, err := st.CountUsers(ctx)
	if err != nil || cnt != 1 {
		t.Fatalf("expected 1 user, got %d (err=%v)", cnt, err)
	}

	if err := st.ReplaceSourceGrants(ctx, "usr-1", []string{"src-1", "src-2"}, "admin", now); err != nil {
		t.Fatalf("ReplaceSourceGrants: %v", err)
	}
	ok1, err := st.HasSourceGrant(ctx, "usr-1", "src-1", PermissionOperate)
	if err != nil || !ok1 {
		t.Fatalf("expected OPERATE grant on src-1, got %v (err=%v)", ok1, err)
	}
	ok3, err := st.HasSourceGrant(ctx, "usr-1", "src-3", PermissionOperate)
	if err != nil || ok3 {
		t.Fatalf("expected no grant on src-3, got %v (err=%v)", ok3, err)
	}

	if err := st.CreateAuditEvent(ctx, &AuditEvent{
		ID:           "aud-1",
		Actor:        "alice",
		ActorRole:    RoleUser,
		Action:       "collection.run",
		ResourceType: "collection",
		ResourceID:   "col-1",
		SourceID:     "src-1",
		Outcome:      AuditOutcomeSuccess,
		IP:           "127.0.0.1",
		Detail:       json.RawMessage(`{"bizDate":"2026-12-29"}`),
		CreatedAt:    now,
	}); err != nil {
		t.Fatalf("CreateAuditEvent: %v", err)
	}
	auds, err := st.ListAuditEvents(ctx, AuditFilter{Actor: "alice"})
	if err != nil || len(auds) != 1 || auds[0].Action != "collection.run" {
		t.Fatalf("unexpected audit events: %+v (err=%v)", auds, err)
	}
}
