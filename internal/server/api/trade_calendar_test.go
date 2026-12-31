package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
)

func TestBundledTradeCalendarCertPoolLoads(t *testing.T) {
	pool, err := buildTradeCalendarCertPool()
	if err != nil {
		t.Fatalf("build cert pool: %v", err)
	}
	if pool == nil {
		t.Fatalf("expected non-nil cert pool")
	}
}

func TestRefreshTradeCalendarRemoteSyncAndFallback(t *testing.T) {
	var mode atomic.Int32
	var gotYear atomic.Value
	var gotContentType atomic.Value

	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		gotYear.Store(string(body))
		gotContentType.Store(r.Header.Get("Content-Type"))

		switch mode.Load() {
		case 0:
			// Valid SSE payload mixed with another market and another year.
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"transactionCalendars": [
					[{"marketType": "SZHK", "restDate": "2026-04-03"}],
					[
						{"marketType": "SSE", "restDate": "2026-01-01"},
						{"marketType": "SSE", "restDate": "2026-01-02"},
						{"marketType": "SSE", "restDate": "2026-02-16"},
						{"marketType": "SSE", "restDate": "2026-02-17"},
						{"marketType": "SSE", "restDate": "2026-02-18"},
						{"marketType": "SSE", "restDate": "2026-10-01"},
						{"marketType": "SSE", "restDate": "2025-12-31"}
					]
				]
			}`))
		case 1:
			w.WriteHeader(http.StatusInternalServerError)
		case 2:
			_, _ = w.Write([]byte(`{"unexpected": []}`))
		case 3:
			// Fewer than minRemoteRestDays (5) weekday holidays for 2026.
			_, _ = w.Write([]byte(`{"transactionCalendars":[[{"marketType":"SSE","restDate":"2026-01-01"},{"marketType":"SSE","restDate":"2026-01-02"}]]}`))
		case 4:
			_, _ = w.Write([]byte(`{"transactionCalendars":[[{"marketType":"SSE","restDate":"not-a-date"}]]}`))
		}
	}))
	defer remote.Close()

	st, err := store.Open(filepath.Join(t.TempDir(), "trade-cal.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	now := time.Now().UnixMilli()
	// Seed a holiday entry (2026-01-01) and a manual non-SSE weekend entry (2026-01-03, Saturday)
	// that official SSE sync must remove.
	_, _ = st.InsertSysItemIfAbsent(ctx, &store.SysItem{DictCode: store.DictCodeTradeDay, ItemKey: "20260101", ItemValue: "20260101", Remark: "stale", UpdatedAt: now})
	_, _ = st.InsertSysItemIfAbsent(ctx, &store.SysItem{DictCode: store.DictCodeTradeDay, ItemKey: "20260103", ItemValue: "20260103", Remark: "stale", UpdatedAt: now})

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{
		Version:          "test",
		TradeCalendarURL: remote.URL,
	})

	// 1. Validation: only TRADE_DAY/1021 allowed and year must be in [2000, 2100].
	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/calendars/WORK_DAY/refresh-trade/2026", "", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for WORK_DAY, got %d", rec.Code)
	}
	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/calendars/1021/refresh-trade/1999", "", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for out-of-range year, got %d", rec.Code)
	}

	// 2. Official SSE sync removes non-trading entries and excludes non-SSE/other-year holidays.
	mode.Store(0)
	rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/calendars/1021/refresh-trade/2026", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("refresh SSE failed: %d %s", rec.Code, rec.Body.String())
	}
	if gotYear.Load() != "year=2026-01" {
		t.Fatalf("expected form body year=2026-01, got %v", gotYear.Load())
	}
	if ct, _ := gotContentType.Load().(string); !strings.Contains(ct, "application/x-www-form-urlencoded") {
		t.Fatalf("unexpected content-type: %q", ct)
	}
	var res TradeCalendarRefreshResult
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatalf("decode result: %v", err)
	}
	expectedTrading := len(weekdaysOfYear(2026)) - 6 // 6 SSE holidays in 2026
	if res.Source != tradeCalendarSourceSSE || res.TradingDays != expectedTrading || res.Removed != 2 || res.Warning != "" {
		t.Fatalf("unexpected SSE result: %+v (expected tradingDays=%d)", res, expectedTrading)
	}
	// Non-SSE restDate (2026-04-03, Friday) must still be present as a trading day.
	if _, err := st.GetSysItem(ctx, store.DictCodeTradeDay, "20260403"); err != nil {
		t.Fatalf("expected non-SSE rest date 20260403 to remain a trading day: %v", err)
	}
	// SSE holiday 2026-02-16 must have been excluded; stale 2026-01-01 must have been removed.
	if _, err := st.GetSysItem(ctx, store.DictCodeTradeDay, "20260101"); err == nil {
		t.Fatalf("expected stale holiday 20260101 to be removed")
	}

	// Idempotent second run.
	rec2 := doJSONReq(t, srv, http.MethodPost, "/api/v1/calendars/TRADE_DAY/refresh-trade/2026", "", nil)
	var res2 TradeCalendarRefreshResult
	_ = json.Unmarshal(rec2.Body.Bytes(), &res2)
	if res2.Added != 0 || res2.Removed != 0 || len(res2.RemovedDates) != 0 {
		t.Fatalf("expected idempotent rerun, got %+v", res2)
	}

	// 3. Fallback modes (HTTP 500, changed schema, too few rest days, bad date)
	// must be strictly additive and preserve a manually deleted holiday.
	_ = st.DeleteSysItem(ctx, store.DictCodeTradeDay, "20270503")
	for _, m := range []int32{1, 2, 3, 4} {
		mode.Store(m)
		// Seed a custom holiday removal scenario by adding a manual custom date (Saturday 2027-01-09).
		_, _ = st.InsertSysItemIfAbsent(ctx, &store.SysItem{DictCode: store.DictCodeTradeDay, ItemKey: "20270109", ItemValue: "20270109", Remark: "manual", UpdatedAt: now})
		fbRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/calendars/TRADE_DAY/refresh-trade/2027", "", nil)
		if fbRec.Code != http.StatusOK {
			t.Fatalf("mode %d expected 200 fallback, got %d %s", m, fbRec.Code, fbRec.Body.String())
		}
		var fbRes TradeCalendarRefreshResult
		_ = json.Unmarshal(fbRec.Body.Bytes(), &fbRes)
		if fbRes.Source != tradeCalendarSourceFallback || fbRes.Warning == "" || fbRes.Removed != 0 {
			t.Fatalf("mode %d unexpected fallback result: %+v", m, fbRes)
		}
		// Fixed rules exclude Jan 1-3 and Oct 1-7.
		for _, holiday := range []string{"20270101", "20271001", "20271007"} {
			if _, err := st.GetSysItem(ctx, store.DictCodeTradeDay, holiday); err == nil {
				t.Fatalf("mode %d expected fallback to exclude %s", m, holiday)
			}
		}
		// Manual date 2027-01-09 must not be wiped during fallback.
		if _, err := st.GetSysItem(ctx, store.DictCodeTradeDay, "20270109"); err != nil {
			t.Fatalf("mode %d fallback must not delete manual date 20270109: %v", m, err)
		}
	}
}

func TestRefreshTradeCalendarRequiresAdmin(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "trade-cal-auth.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	hash, _ := HashPassword("StrongPass!1")
	now := time.Now().UnixMilli()
	_ = st.CreateUser(ctx, &store.User{ID: "u-op", Username: "op", PasswordHash: hash, Role: store.RoleUser, Enabled: true, CreatedAt: now, UpdatedAt: now})

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test", AuthEnabled: true, JWTSecret: "trade-cal-secret"})

	tok, _, _ := srv.jwt.Sign("u-op", "op", store.RoleUser)
	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/calendars/TRADE_DAY/refresh-trade/2026", tok, nil); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-admin, got %d %s", rec.Code, rec.Body.String())
	}
}
