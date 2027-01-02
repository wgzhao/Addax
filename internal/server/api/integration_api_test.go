package api

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

func TestIntegrationCollectionStatusUnauthenticated(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "integration.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := scheduler.New(st, "", log.New(io.Discard, "", 0))
	defer sched.Close()

	// AuthEnabled: true verifies the integration endpoint is publicly accessible.
	srv := NewServer(st, sched, Options{
		AuthEnabled: true,
		JWTSecret:   "test-secret-01234567890123456789",
	})

	now := time.Now().UnixMilli()
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-1", Name: "src1", Kind: "reader", Plugin: "postgresqlreader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: now, UpdatedAt: now})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "dst-1", Name: "dst1", Kind: "writer", Plugin: "postgresqlwriter", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: now, UpdatedAt: now})

	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "col-orders", Name: "orders", SourceID: "src-1", SourceSchema: "public", SourceTable: "orders",
		TargetID: "dst-1", TargetSchema: "ods", TargetTable: "orders",
		CollectionStatus: store.CollectionStatusCollected, LastFinishedAt: now - 1000, CreatedAt: now, UpdatedAt: now,
	})
	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "col-paused", Name: "paused_tbl", SourceID: "src-1", SourceSchema: "public", SourceTable: "paused_tbl",
		TargetID: "dst-1", TargetSchema: "ods", TargetTable: "paused_tbl",
		Paused: true, CollectionStatus: store.CollectionStatusCollected, CreatedAt: now, UpdatedAt: now,
	})
	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "col-dup-1", Name: "dup1", SourceID: "src-1", SourceSchema: "s1", SourceTable: "dup",
		TargetID: "dst-1", TargetSchema: "ods1", TargetTable: "dup",
		CollectionStatus: store.CollectionStatusNotCollected, CreatedAt: now, UpdatedAt: now,
	})
	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "col-dup-2", Name: "dup2", SourceID: "src-1", SourceSchema: "s2", SourceTable: "dup",
		TargetID: "dst-1", TargetSchema: "ods2", TargetTable: "dup",
		CollectionStatus: store.CollectionStatusNotCollected, CreatedAt: now, UpdatedAt: now,
	})
	_ = st.CreateExecution(ctx, &store.Execution{
		ID: "exec-hist-ok", JobID: "col-orders", JobName: "orders", CollectionID: "col-orders",
		BizDate: "2026-12-20", Status: workerproto.StatusSucceeded, FinishedAt: now - 5000, CreatedAt: now - 6000,
	})

	// 1. POST default matchBy=target without token.
	rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/integration/collection-status", "", map[string]any{
		"tables": []string{"ods.orders", "ods.paused_tbl", "dup", "ods.missing"},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp integrationStatusResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp.AllReady {
		t.Fatalf("expected allReady=false")
	}
	if resp.Items[0].Status != integrationStatusCompleted || !resp.Items[0].Ready {
		t.Fatalf("expected ods.orders COMPLETED/ready, got %+v", resp.Items[0])
	}
	if resp.Items[1].Status != integrationStatusPaused || resp.Items[1].Ready {
		t.Fatalf("expected ods.paused_tbl PAUSED/not ready, got %+v", resp.Items[1])
	}
	if resp.Items[2].Status != integrationStatusAmbiguous || len(resp.Items[2].Candidates) != 2 {
		t.Fatalf("expected dup AMBIGUOUS with 2 candidates, got %+v", resp.Items[2])
	}
	if resp.Items[3].Status != integrationStatusNotFound {
		t.Fatalf("expected ods.missing NOT_FOUND, got %+v", resp.Items[3])
	}

	// 2. GET with explicit historical bizDate returns execution-backed status.
	getRec := doJSONReq(t, srv, http.MethodGet, "/api/v1/integration/collection-status?tables=ods.orders&bizDate=2026-12-20", "", nil)
	if getRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on GET, got %d: %s", getRec.Code, getRec.Body.String())
	}
	var histResp integrationStatusResponse
	if err := json.Unmarshal(getRec.Body.Bytes(), &histResp); err != nil {
		t.Fatalf("unmarshal GET: %v", err)
	}
	if !histResp.AllReady || histResp.BizDate != "2026-12-20" || histResp.Items[0].Status != integrationStatusCompleted {
		t.Fatalf("expected historical bizDate COMPLETED/allReady, got %+v", histResp)
	}

	// 3. Invalid bizDate returns 400.
	badRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/integration/collection-status", "", map[string]any{
		"tables":  []string{"ods.orders"},
		"bizDate": "20261220",
	})
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for bad bizDate, got %d", badRec.Code)
	}
}
