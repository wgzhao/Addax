package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

func TestDashboardSummaryAPI(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "dash.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	nowMs := time.Now().UnixMilli()
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s1", Name: "src", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "t1", Name: "dst", Plugin: "hdfswriter", Kind: "writer", Config: json.RawMessage(`{}`), Enabled: false, CreatedAt: nowMs, UpdatedAt: nowMs})

	_ = st.CreateCollection(ctx, &store.Collection{ID: "c1", Name: "c1", SourceID: "s1", SourceTable: "a", TargetTable: "a", CollectionStatus: store.CollectionStatusCollected, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c2", Name: "c2", SourceID: "s1", SourceTable: "b", TargetTable: "b", Paused: true, CollectionStatus: store.CollectionStatusNotCollected, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c3", Name: "c3", SourceID: "s1", SourceTable: "c", TargetTable: "c", RetiredAt: nowMs, CreatedAt: nowMs, UpdatedAt: nowMs})

	_ = st.CreateExecution(ctx, &store.Execution{ID: "e1", JobID: "c1", JobName: "c1", CollectionID: "c1", Status: workerproto.StatusSucceeded, TotalRows: 100, TotalBytes: 2048, JobSnapshot: json.RawMessage(`{"huge":true}`), CreatedAt: nowMs})
	_ = st.CreateExecution(ctx, &store.Execution{ID: "e2", JobID: "c1", JobName: "c1", CollectionID: "c1", Status: workerproto.StatusFailed, CreatedAt: nowMs})

	_ = st.CreateFailureFact(ctx, &store.FailureFact{ID: "f1", CollectionID: "c1", Stage: "EXECUTION", Category: "NETWORK", Fingerprint: "fp-net", Summary: "timeout", CreatedAt: nowMs})
	_ = st.CreateFailureFact(ctx, &store.FailureFact{ID: "f2", CollectionID: "c1", Stage: "EXECUTION", Category: "NETWORK", Fingerprint: "fp-net", Summary: "timeout", CreatedAt: nowMs})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/summary", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var body struct {
		DataSources struct {
			Readers  int `json:"readers"`
			Writers  int `json:"writers"`
			Disabled int `json:"disabled"`
		} `json:"datasources"`
		Collections struct {
			Active   int            `json:"active"`
			Paused   int            `json:"paused"`
			Retired  int            `json:"retired"`
			ByStatus map[string]int `json:"byStatus"`
		} `json:"collections"`
		Executions7d struct {
			Total       int     `json:"total"`
			Succeeded   int     `json:"succeeded"`
			Failed      int     `json:"failed"`
			SuccessRate float64 `json:"successRate"`
			TotalRows   int64   `json:"totalRows"`
			Trend       []any   `json:"trend"`
		} `json:"executions7d"`
		TopFailures      []store.FailureAggregate `json:"topFailures"`
		RecentExecutions []store.Execution        `json:"recentExecutions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if body.DataSources.Readers != 1 || body.DataSources.Writers != 1 || body.DataSources.Disabled != 1 {
		t.Fatalf("unexpected datasources: %+v", body.DataSources)
	}
	if body.Collections.Active != 2 || body.Collections.Paused != 1 || body.Collections.Retired != 1 {
		t.Fatalf("unexpected collections: %+v", body.Collections)
	}
	if body.Collections.ByStatus["Y"] != 1 || body.Collections.ByStatus["X"] != 1 {
		t.Fatalf("unexpected byStatus: %+v", body.Collections.ByStatus)
	}
	if body.Executions7d.Total != 2 || body.Executions7d.SuccessRate != 50 || body.Executions7d.TotalRows != 100 || len(body.Executions7d.Trend) != 7 {
		t.Fatalf("unexpected executions7d: %+v", body.Executions7d)
	}
	if len(body.TopFailures) != 1 || body.TopFailures[0].Fingerprint != "fp-net" || body.TopFailures[0].Count != 2 {
		t.Fatalf("unexpected topFailures: %+v", body.TopFailures)
	}
	if len(body.RecentExecutions) != 2 || len(body.RecentExecutions[0].JobSnapshot) != 0 {
		t.Fatalf("expected snapshots stripped from recentExecutions: %+v", body.RecentExecutions)
	}
}
