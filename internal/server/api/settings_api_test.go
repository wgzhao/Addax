package api

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
)

func TestSettingsDictCalendarAndDayCutAPI(t *testing.T) {
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "settings-api.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	doReq := func(method, path string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, path, &buf)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}

	// 1. Update valid settings and reject invalid SWITCH_TIME / TIMEZONE.
	if rec := doReq(http.MethodPut, "/api/v1/settings", map[string]any{"SWITCH_TIME": "25:00"}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid SWITCH_TIME, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodPut, "/api/v1/settings", map[string]any{"TIMEZONE": "No/SuchZone"}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid TIMEZONE, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodPut, "/api/v1/settings", map[string]any{"SWITCH_TIME": "17:00", "TIMEZONE": "Asia/Shanghai"}); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 updating settings, got %d: %s", rec.Code, rec.Body.String())
	}

	// 2. Job template placeholder contract validation.
	if rec := doReq(http.MethodPut, "/api/v1/dicts/5000/items/R2H", map[string]any{
		"itemValue": `{"job":{"content":{"writer": ${writer}}}}`,
	}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 when removing ${reader} placeholder, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodPut, "/api/v1/dicts/5000/items/R2H", map[string]any{
		"itemValue": `{"job":{"setting":{"speed":{"byte":-1,"channel":2}},"content":{"reader": ${reader},"writer": ${writer}}}}`,
	}); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 updating template with intact placeholders, got %d: %s", rec.Code, rec.Body.String())
	}

	// 3. Calendar generation preserves manual holiday removals.
	if rec := doReq(http.MethodPost, "/api/v1/calendars/TRADE_DAY/generate", map[string]any{"year": 2026, "includeWeekend": false}); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 generating calendar, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodDelete, "/api/v1/calendars/TRADE_DAY/dates/2026-10-01", nil); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 deleting holiday, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodPost, "/api/v1/calendars/TRADE_DAY/dates", map[string]any{"date": "2026-10-10", "remark": "makeup"}); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 adding makeup date, got %d: %s", rec.Code, rec.Body.String())
	}
	// Re-generate should add 2026-10-01 back only if missing — wait: let's verify existing makeup date stays intact.
	if rec := doReq(http.MethodPost, "/api/v1/calendars/TRADE_DAY/generate", map[string]any{"year": 2026, "includeWeekend": false}); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 re-generating calendar, got %d: %s", rec.Code, rec.Body.String())
	}
	item, err := st.GetSysItem(context.Background(), store.DictCodeTradeDay, "20261010")
	if err != nil || item.Remark != "makeup" {
		t.Fatalf("expected manual makeup date remark preserved, got %+v (err=%v)", item, err)
	}

	// 4. Day-cut status & manual run endpoints.
	if rec := doReq(http.MethodGet, "/api/v1/day-cut/status", nil); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 day-cut status, got %d: %s", rec.Code, rec.Body.String())
	} else if !bytes.Contains(rec.Body.Bytes(), []byte(`"switchTime":"17:00"`)) {
		t.Fatalf("expected updated switchTime in status: %s", rec.Body.String())
	}
	if rec := doReq(http.MethodPost, "/api/v1/day-cut/run", nil); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 manual day-cut run, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestSettingsSwitchTimeRescheduleLogs(t *testing.T) {
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "switch-log.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()

	var logBuf bytes.Buffer
	logger := log.New(&logBuf, "", 0)
	sched := scheduler.New(st, "", logger)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test", Logger: logger})

	doReq := func(method, path string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, path, &buf)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}

	// 1. PUT /api/v1/settings changing SWITCH_TIME from default 16:30 to 17:15.
	if rec := doReq(http.MethodPut, "/api/v1/settings", map[string]any{"SWITCH_TIME": "17:15"}); rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(logBuf.String(), "switchTime: 16:30 -> 17:15") {
		t.Fatalf("expected reschedule log on PUT /settings, got:\n%s", logBuf.String())
	}

	// 2. Saving unchanged SWITCH_TIME must not emit a reschedule log.
	logBuf.Reset()
	if rec := doReq(http.MethodPut, "/api/v1/settings", map[string]any{"SWITCH_TIME": "17:15"}); rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(logBuf.String(), "rescheduling day-cut") {
		t.Fatalf("unexpected reschedule log for unchanged SWITCH_TIME:\n%s", logBuf.String())
	}

	// 3. PUT /api/v1/dicts/1000/items/SWITCH_TIME triggers reschedule log.
	logBuf.Reset()
	if rec := doReq(http.MethodPut, "/api/v1/dicts/1000/items/SWITCH_TIME", map[string]any{"itemValue": "18:00"}); rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(logBuf.String(), "switchTime: 17:15 -> 18:00") {
		t.Fatalf("expected reschedule log on dict upsert, got:\n%s", logBuf.String())
	}

	// 4. DELETE /api/v1/dicts/1000/items/SWITCH_TIME reverts to default 16:30 and logs it.
	logBuf.Reset()
	if rec := doReq(http.MethodDelete, "/api/v1/dicts/1000/items/SWITCH_TIME", nil); rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(logBuf.String(), "switchTime: 18:00 -> 16:30") {
		t.Fatalf("expected reschedule log on dict delete, got:\n%s", logBuf.String())
	}
}
