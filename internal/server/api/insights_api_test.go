package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

func seedInsightsExec(t *testing.T, st store.Store, id, colID, bizDate string, rows int64, secs int, finishedAt int64) {
	t.Helper()
	startedAt := finishedAt - int64(secs)*1000
	err := st.CreateExecution(context.Background(), &store.Execution{
		ID:           id,
		JobID:        colID,
		JobName:      colID,
		CollectionID: colID,
		TriggerType:  "schedule",
		BizDate:      bizDate,
		Status:       workerproto.StatusSucceeded,
		TotalRows:    rows,
		CreatedAt:    startedAt,
		StartedAt:    startedAt,
		FinishedAt:   finishedAt,
	})
	if err != nil {
		t.Fatalf("create execution %s: %v", id, err)
	}
}

func TestInsightsAnomaliesDedupAndPrecedence(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "insights.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	bizDateStr := sched.Calendar().GlobalBizDate(ctx, time.Now())
	bizTime, err := time.Parse("2006-01-02", bizDateStr)
	if err != nil {
		t.Fatalf("parse bizDate: %v", err)
	}
	d := func(offset int) string {
		return bizTime.AddDate(0, 0, offset).Format("2006-01-02")
	}
	// Created 30 days ago so the entire 3-day window is eligible.
	createdMs := bizTime.AddDate(0, 0, -30).UnixMilli()
	baseFin := bizTime.UnixMilli()

	// Sources: enabled src1, disabled src2.
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s1", Name: "Alpha", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: createdMs, UpdatedAt: createdMs})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s2", Name: "Disabled", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: false, CreatedAt: createdMs, UpdatedAt: createdMs})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "t1", Name: "Hive", Plugin: "hdfswriter", Kind: "writer", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: createdMs, UpdatedAt: createdMs})

	addCol := func(id, srcID, cal string, paused bool, retired int64) {
		t.Helper()
		err := st.CreateCollection(ctx, &store.Collection{
			ID: id, Name: id, SourceID: srcID, SourceTable: id, TargetID: "t1", TargetTable: id,
			Calendar: cal, Paused: paused, RetiredAt: retired, CreatedAt: createdMs, UpdatedAt: createdMs,
		})
		if err != nil {
			t.Fatalf("create collection %s: %v", id, err)
		}
	}

	// Excluded tables.
	addCol("paused", "s1", "NATURAL_DAY", true, 0)
	addCol("retired", "s1", "NATURAL_DAY", false, createdMs)
	addCol("disabled-src", "s2", "NATURAL_DAY", false, 0)

	// Anomaly tables evaluated over a 3-day window [d(-2), d(-1), d(0)].
	addCol("missing", "s1", "NATURAL_DAY", false, 0)      // only 2 days collected, flat rows -> missingCollect ONLY
	addCol("empty", "s1", "NATURAL_DAY", false, 0)        // one day with 0 rows
	addCol("nochange", "s1", "NATURAL_DAY", false, 0)     // flat 500 rows for 15 days
	addCol("lowchange", "s1", "NATURAL_DAY", false, 0)    // 1000 -> 1010 (1%)
	addCol("high-time", "s1", "NATURAL_DAY", false, 0)    // 100 -> 200 (100%) and 10s -> 30s (200%)
	addCol("dedup-ok", "s1", "NATURAL_DAY", false, 0)     // earlier attempt 0 rows, latest attempt normal
	addCol("trade-unseeded", "s1", "TRADE_DAY", false, 0) // unseeded TRADE_DAY calendar -> warning, no missingCollect

	// missing: 2 flat days out of 3 -> missingCollect suppresses noChange.
	seedInsightsExec(t, st, "m1", "missing", d(-2), 100, 10, baseFin-2000)
	seedInsightsExec(t, st, "m2", "missing", d(-1), 100, 10, baseFin-1000)

	// empty: 0 rows on d(-1).
	seedInsightsExec(t, st, "em1", "empty", d(-2), 50, 5, baseFin-2000)
	seedInsightsExec(t, st, "em2", "empty", d(-1), 0, 5, baseFin-1000)
	seedInsightsExec(t, st, "em3", "empty", d(0), 50, 5, baseFin)

	// nochange: 500 rows flat since d(-14).
	seedInsightsExec(t, st, "nc0", "nochange", d(-14), 500, 5, baseFin-14000)
	seedInsightsExec(t, st, "nc1", "nochange", d(-2), 500, 5, baseFin-2000)
	seedInsightsExec(t, st, "nc2", "nochange", d(-1), 500, 5, baseFin-1000)
	seedInsightsExec(t, st, "nc3", "nochange", d(0), 500, 5, baseFin)

	// lowchange: 1% fluctuation (< 2%).
	seedInsightsExec(t, st, "lc1", "lowchange", d(-2), 1000, 10, baseFin-2000)
	seedInsightsExec(t, st, "lc2", "lowchange", d(-1), 1005, 10, baseFin-1000)
	seedInsightsExec(t, st, "lc3", "lowchange", d(0), 1010, 10, baseFin)

	// high-time: row rate 100% (> 40%) and time rate 200% (> 40%).
	seedInsightsExec(t, st, "ht1", "high-time", d(-2), 100, 10, baseFin-2000)
	seedInsightsExec(t, st, "ht2", "high-time", d(-1), 150, 20, baseFin-1000)
	seedInsightsExec(t, st, "ht3", "high-time", d(0), 200, 30, baseFin)

	// dedup-ok: older run on d(-1) had 0 rows, newer run had 110 rows -> 10% change, healthy.
	seedInsightsExec(t, st, "dk1", "dedup-ok", d(-2), 100, 10, baseFin-2000)
	seedInsightsExec(t, st, "dk2-old", "dedup-ok", d(-1), 0, 10, baseFin-1500)
	seedInsightsExec(t, st, "dk2-new", "dedup-ok", d(-1), 110, 10, baseFin-1000)
	seedInsightsExec(t, st, "dk3", "dedup-ok", d(0), 105, 10, baseFin)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/insights?days=3", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /insights expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp insightResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp.Summary.MonitoredTables != 7 {
		t.Fatalf("expected 7 monitored tables (excluding paused/retired/disabled-src), got %d", resp.Summary.MonitoredTables)
	}
	if len(resp.CalendarWarnings) == 0 {
		t.Fatalf("expected TRADE_DAY calendar warning when dictionary is empty")
	}

	byID := make(map[string]insightItem, len(resp.Items))
	for _, it := range resp.Items {
		byID[it.CollectionID] = it
	}
	if _, ok := byID["dedup-ok"]; ok {
		t.Fatalf("dedup-ok should be healthy after taking latest attempt, got %+v", byID["dedup-ok"])
	}
	if _, ok := byID["trade-unseeded"]; ok {
		t.Fatalf("trade-unseeded should not be flagged as missingCollect without calendar data")
	}
	if !reflect.DeepEqual(byID["missing"].Types, []string{insightTypeMissing}) {
		t.Fatalf("missing should only report missingCollect, got %v", byID["missing"].Types)
	}
	if !reflect.DeepEqual(byID["empty"].Types, []string{insightTypeEmpty}) {
		t.Fatalf("empty types mismatch: %v", byID["empty"].Types)
	}
	if !reflect.DeepEqual(byID["nochange"].Types, []string{insightTypeNoChange}) {
		t.Fatalf("nochange types mismatch: %v", byID["nochange"].Types)
	}
	if byID["nochange"].StaticDays == nil || *byID["nochange"].StaticDays < 14 {
		t.Fatalf("expected nochange staticDays >= 14, got %+v", byID["nochange"].StaticDays)
	}
	if !reflect.DeepEqual(byID["lowchange"].Types, []string{insightTypeLowChange}) {
		t.Fatalf("lowchange types mismatch: %v", byID["lowchange"].Types)
	}
	if !reflect.DeepEqual(byID["high-time"].Types, []string{insightTypeHighChange, insightTypeTimeChange}) {
		t.Fatalf("high-time types mismatch: %v", byID["high-time"].Types)
	}

	// minStaticDays only filters noChange and must not drop missingCollect or emptyCollect.
	req2 := httptest.NewRequest(http.MethodGet, "/api/v1/insights?days=3&minStaticDays=20", nil)
	rec2 := httptest.NewRecorder()
	srv.ServeHTTP(rec2, req2)
	var resp2 insightResponse
	_ = json.Unmarshal(rec2.Body.Bytes(), &resp2)
	ids2 := map[string]bool{}
	for _, it := range resp2.Items {
		ids2[it.CollectionID] = true
	}
	if ids2["nochange"] {
		t.Fatalf("nochange (14d) should be filtered out by minStaticDays=20")
	}
	if !ids2["missing"] || !ids2["empty"] {
		t.Fatalf("missing and empty must remain visible under minStaticDays=20, got %v", ids2)
	}
}

func TestInsightsAckLifecycleAndRBAC(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "insights-ack.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test", AuthEnabled: true, JWTSecret: "secret-key"})

	adminToken, _, err := srv.jwt.Sign("u-admin", "admin", store.RoleAdmin)
	if err != nil {
		t.Fatalf("sign admin: %v", err)
	}
	_ = st.CreateUser(ctx, &store.User{ID: "u-admin", Username: "admin", PasswordHash: "x", Role: store.RoleAdmin, Enabled: true})
	_ = st.CreateUser(ctx, &store.User{ID: "u-guest", Username: "guest", PasswordHash: "x", Role: store.RoleGuest, Enabled: true})
	guestToken, _, err := srv.jwt.Sign("u-guest", "guest", store.RoleGuest)
	if err != nil {
		t.Fatalf("sign guest: %v", err)
	}

	bizDateStr := sched.Calendar().GlobalBizDate(ctx, time.Now())
	bizTime, _ := time.Parse("2006-01-02", bizDateStr)
	createdMs := bizTime.AddDate(0, 0, -10).UnixMilli()
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s1", Name: "Src", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: createdMs, UpdatedAt: createdMs})
	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "c1", Name: "c1", SourceID: "s1", SourceTable: "c1", TargetTable: "c1",
		Calendar: "NATURAL_DAY", CreatedAt: createdMs, UpdatedAt: createdMs,
	})
	seedInsightsExec(t, st, "e1", "c1", bizTime.AddDate(0, 0, -1).Format("2006-01-02"), 100, 10, bizTime.UnixMilli()-1000)
	seedInsightsExec(t, st, "e2", "c1", bizDateStr, 100, 10, bizTime.UnixMilli())

	// Guest cannot create an acknowledgement (403).
	body, _ := json.Marshal(map[string]string{
		"collectionId": "c1",
		"anomalyType":  insightTypeNoChange,
		"expiresOn":    bizTime.AddDate(0, 0, 5).Format("2006-01-02"),
		"reason":       "static dimension",
	})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/insights/acks", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+guestToken)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("guest ack expected 403, got %d: %s", rec.Code, rec.Body.String())
	}

	// Admin creates an ack -> anomaly disappears.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/insights/acks", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+adminToken)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("admin ack expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/insights?days=2", nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	var resp insightResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if len(resp.Items) != 0 || resp.Summary.AckedCount != 1 {
		t.Fatalf("expected acked item suppressed and ackedCount=1, got items=%d acked=%d", len(resp.Items), resp.Summary.AckedCount)
	}

	// Expired ack automatically resurfaces the anomaly.
	_ = st.UpsertInsightAck(ctx, &store.InsightAck{
		CollectionID: "c1",
		AnomalyType:  insightTypeNoChange,
		ExpiresOn:    bizTime.AddDate(0, 0, -1).Format("2006-01-02"),
		CreatedBy:    "admin",
		CreatedAt:    time.Now().UnixMilli(),
	})
	req = httptest.NewRequest(http.MethodGet, "/api/v1/insights?days=2", nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	resp = insightResponse{}
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if len(resp.Items) != 1 || resp.Summary.AckedCount != 0 {
		t.Fatalf("expected expired ack to resurface item, got items=%d acked=%d", len(resp.Items), resp.Summary.AckedCount)
	}

	// Re-ack and delete -> restored immediately.
	_ = st.UpsertInsightAck(ctx, &store.InsightAck{
		CollectionID: "c1",
		AnomalyType:  insightTypeNoChange,
		ExpiresOn:    bizDateStr,
		CreatedBy:    "admin",
		CreatedAt:    time.Now().UnixMilli(),
	})
	req = httptest.NewRequest(http.MethodDelete, "/api/v1/insights/acks/c1/"+insightTypeNoChange, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete ack expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodGet, "/api/v1/insights?days=2", nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	resp = insightResponse{}
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if len(resp.Items) != 1 {
		t.Fatalf("expected item restored after deleting ack, got %d", len(resp.Items))
	}
}
