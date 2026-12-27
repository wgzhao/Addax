package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/config"
)

func TestReportJobStatisticsSuccess(t *testing.T) {
	var (
		gotContentType string
		gotPayload     reportPayload
		called         bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		if r.Method != http.MethodPost {
			t.Errorf("expected POST, got %s", r.Method)
		}
		gotContentType = r.Header.Get("Content-Type")
		if err := json.NewDecoder(r.Body).Decode(&gotPayload); err != nil {
			t.Errorf("decode body: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := &config.JobConfig{
		Job: config.JobSpec{
			Content: config.ContentList{
				{
					Reader: config.PluginSpec{Name: "mysqlreader", Parameter: json.RawMessage(`{"password":"secret"}`)},
					Writer: config.PluginSpec{Name: "hdfswriter", Parameter: json.RawMessage(`{"path":"/ods/db_a/tbl_b"}`)},
				},
			},
		},
		Core: &config.CoreConfig{
			Core: config.CoreSection{
				Server: config.ServerConfig{Address: srv.URL, Timeout: 5},
			},
		},
	}

	start := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	stats := &Stats{
		StartTime:  start,
		EndTime:    start.Add(10 * time.Second),
		Duration:   10 * time.Second,
		TotalRows:  5000,
		FailedRows: 2,
		TotalBytes: 20000,
	}

	var logBuf bytes.Buffer
	logger := newJobLogger(&logBuf, LevelDebug, false)
	reportJobStatistics(context.Background(), cfg, Options{JobName: "ods.orders"}, stats, logger)

	if !called {
		t.Fatal("expected report server to be called")
	}
	if gotContentType != "application/json" {
		t.Fatalf("unexpected Content-Type %q", gotContentType)
	}
	if gotPayload.JobName != "ods.orders" {
		t.Errorf("jobName = %q, want %q", gotPayload.JobName, "ods.orders")
	}
	if gotPayload.StartTimeStamp != start.Unix() || gotPayload.EndTimeStamp != start.Add(10*time.Second).Unix() {
		t.Errorf("unexpected timestamps: %+v", gotPayload)
	}
	if gotPayload.TotalCosts != 10 || gotPayload.TotalBytes != 20000 || gotPayload.ByteSpeedPerSecond != 2000 {
		t.Errorf("unexpected byte stats: %+v", gotPayload)
	}
	if gotPayload.TotalReadRecords != 5002 || gotPayload.TotalErrorRecords != 2 || gotPayload.RecordSpeedPerSecond != 500 {
		t.Errorf("unexpected record stats: %+v", gotPayload)
	}
	if strings.Contains(gotPayload.JobContent, "secret") {
		t.Errorf("jobContent leaked secret: %s", gotPayload.JobContent)
	}
	if !strings.Contains(logBuf.String(), "job statistics uploaded successfully") {
		t.Errorf("expected success log, got:\n%s", logBuf.String())
	}
}

func TestResolveReportJobNameFallback(t *testing.T) {
	cfg := &config.JobConfig{
		Job: config.JobSpec{
			Content: config.ContentList{
				{
					Writer: config.PluginSpec{
						Name:      "hdfswriter",
						Parameter: json.RawMessage(`{"path":"/warehouse/ods/orders/dt=20261227"}`),
					},
				},
			},
		},
	}
	if got := resolveReportJobName("", cfg); got != "ods.orders" {
		t.Fatalf("resolveReportJobName from writer path = %q, want %q", got, "ods.orders")
	}

	emptyCfg := &config.JobConfig{}
	if got := resolveReportJobName("", emptyCfg); got != "jobName" {
		t.Fatalf("resolveReportJobName fallback = %q, want %q", got, "jobName")
	}
}

func TestReportJobStatisticsNonFatalOnServerError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	cfg := &config.JobConfig{
		Core: &config.CoreConfig{
			Core: config.CoreSection{
				Server: config.ServerConfig{Address: srv.URL, Timeout: 2},
			},
		},
	}
	var logBuf bytes.Buffer
	logger := newJobLogger(&logBuf, LevelWarn, false)
	reportJobStatistics(context.Background(), cfg, Options{}, &Stats{
		StartTime: time.Now(),
		EndTime:   time.Now(),
	}, logger)

	if !strings.Contains(logBuf.String(), "status=500") {
		t.Fatalf("expected WARN with status=500, got:\n%s", logBuf.String())
	}
}
