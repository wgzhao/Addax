package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/wgzhao/addax/internal/server/store"
)

func TestGlobalExecutionsPaginationFiltersAndSourceID(t *testing.T) {
	env := newDetailTestEnv(t)
	ctx := context.Background()

	col, err := env.st.GetCollection(ctx, env.colID)
	if err != nil {
		t.Fatalf("GetCollection: %v", err)
	}

	// Seed 5 executions: 2 failed with logs, 3 succeeded (1 with logs, 2 without).
	seed := []store.Execution{
		{ID: "gx-1", JobID: "j1", JobName: "t1", CollectionID: env.colID, Status: "succeeded", BizDate: "2027-01-01", LastLogSeq: 0, CreatedAt: 1000},
		{ID: "gx-2", JobID: "j1", JobName: "t1", CollectionID: env.colID, Status: "failed", BizDate: "2027-01-01", LastLogSeq: 12, CreatedAt: 2000},
		{ID: "gx-3", JobID: "j1", JobName: "t1", CollectionID: env.colID, Status: "succeeded", BizDate: "2027-01-02", LastLogSeq: 0, CreatedAt: 3000},
		{ID: "gx-4", JobID: "j1", JobName: "t1", CollectionID: env.colID, Status: "failed", BizDate: "2027-01-02", LastLogSeq: 7, CreatedAt: 3000},
		{ID: "gx-5", JobID: "j2", JobName: "t2", CollectionID: "", Status: "succeeded", BizDate: "2027-01-02", LastLogSeq: 5, CreatedAt: 4000},
	}
	for i := range seed {
		if err := env.st.CreateExecution(ctx, &seed[i]); err != nil {
			t.Fatalf("CreateExecution(%s): %v", seed[i].ID, err)
		}
	}

	// Unfiltered page 0 includes sourceId enrichment for collection-backed rows.
	rec := doJSON(t, env.srv, "GET", "/api/v1/executions?page=0&pageSize=3", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET executions page 0: %d %s", rec.Code, rec.Body.String())
	}
	var res struct {
		Executions []store.Execution `json:"executions"`
		Total      int64             `json:"total"`
		TotalPages int               `json:"totalPages"`
		Page       int               `json:"page"`
		PageSize   int               `json:"pageSize"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if res.Total != 5 || res.TotalPages != 2 || len(res.Executions) != 3 {
		t.Fatalf("unexpected envelope: %+v", res)
	}
	if res.Executions[0].ID != "gx-5" || res.Executions[0].SourceID != "" {
		t.Fatalf("expected gx-5 first without sourceId, got %+v", res.Executions[0])
	}
	if res.Executions[1].ID != "gx-4" || res.Executions[1].SourceID != col.SourceID {
		t.Fatalf("expected gx-4 with sourceId=%s, got %+v", col.SourceID, res.Executions[1])
	}

	// Single execution detail also enriches sourceId.
	rec = doJSON(t, env.srv, "GET", "/api/v1/executions/gx-2", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET execution gx-2: %d %s", rec.Code, rec.Body.String())
	}
	var detail store.Execution
	_ = json.Unmarshal(rec.Body.Bytes(), &detail)
	if detail.SourceID != col.SourceID {
		t.Fatalf("expected detail sourceId=%s, got %q", col.SourceID, detail.SourceID)
	}

	// Status + bizDate filter on global executions endpoint.
	rec = doJSON(t, env.srv, "GET", "/api/v1/executions?status=failed&bizDate=2027-01-01&page=0&pageSize=10", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET filtered executions: %d %s", rec.Code, rec.Body.String())
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &res)
	if res.Total != 1 || len(res.Executions) != 1 || res.Executions[0].ID != "gx-2" {
		t.Fatalf("unexpected filtered executions: %+v", res)
	}

	// hasLogs filter on collection executions endpoint skips runs with lastLogSeq == 0.
	rec = doJSON(t, env.srv, "GET", "/api/v1/collections/"+env.colID+"/executions?hasLogs=true&page=0&pageSize=10", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET hasLogs executions: %d %s", rec.Code, rec.Body.String())
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &res)
	if res.Total != 2 || len(res.Executions) != 2 || res.Executions[0].ID != "gx-4" || res.Executions[1].ID != "gx-2" {
		t.Fatalf("unexpected hasLogs executions: %+v", res)
	}

	// Invalid page params return 400.
	rec = doJSON(t, env.srv, "GET", "/api/v1/executions?page=-1", nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for negative page, got %d", rec.Code)
	}
}

func TestOtherListEndpointsPagination(t *testing.T) {
	env := newDetailTestEnv(t)
	ctx := context.Background()

	// Seed fillback batches.
	for i := 0; i < 4; i++ {
		b := &store.FillbackBatch{
			ID:            fmt.Sprintf("fb-%d", i),
			Submitter:     "admin",
			Dates:         []string{"2027-01-01"},
			CollectionIDs: []string{env.colID},
			TotalItems:    1,
			CreatedAt:     int64(1000 + i*10),
		}
		it := []store.FillbackItem{{
			ID:           fmt.Sprintf("fbi-%d", i),
			BatchID:      b.ID,
			CollectionID: env.colID,
			BizDate:      "2027-01-01",
			Status:       store.FillbackStatusPending,
			CreatedAt:    b.CreatedAt,
		}}
		if err := env.st.CreateFillbackBatch(ctx, b, it); err != nil {
			t.Fatalf("CreateFillbackBatch(%d): %v", i, err)
		}
	}
	rec := doJSON(t, env.srv, "GET", "/api/v1/fillbacks?page=1&pageSize=2", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET fillbacks page 1: %d %s", rec.Code, rec.Body.String())
	}
	var fbRes struct {
		Batches    []store.FillbackBatch `json:"batches"`
		Total      int64                 `json:"total"`
		TotalPages int                   `json:"totalPages"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &fbRes)
	if fbRes.Total != 4 || fbRes.TotalPages != 2 || len(fbRes.Batches) != 2 || fbRes.Batches[0].ID != "fb-1" {
		t.Fatalf("unexpected fillbacks page 1: %+v", fbRes)
	}

	// Seed schema changes.
	changes := make([]store.SchemaChange, 0, 3)
	for i := 0; i < 3; i++ {
		changes = append(changes, store.SchemaChange{
			ID:           fmt.Sprintf("sc-%d", i),
			CollectionID: env.colID,
			SourceTable:  "orders",
			ColumnName:   fmt.Sprintf("c%d", i),
			ChangeType:   "ADDED",
			DetectedAt:   int64(2000 + i*10),
		})
	}
	if err := env.st.InsertSchemaChanges(ctx, changes); err != nil {
		t.Fatalf("InsertSchemaChanges: %v", err)
	}
	rec = doJSON(t, env.srv, "GET", "/api/v1/schema-changes?page=0&pageSize=2", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET schema-changes page 0: %d %s", rec.Code, rec.Body.String())
	}
	var scRes struct {
		Changes    []store.SchemaChange `json:"changes"`
		Total      int64                `json:"total"`
		TotalPages int                  `json:"totalPages"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &scRes)
	if scRes.Total != 3 || scRes.TotalPages != 2 || len(scRes.Changes) != 2 || scRes.Changes[0].ID != "sc-2" {
		t.Fatalf("unexpected schema-changes page 0: %+v", scRes)
	}

	// Seed audit events.
	for i := 0; i < 3; i++ {
		if err := env.st.CreateAuditEvent(ctx, &store.AuditEvent{
			ID:        fmt.Sprintf("au-%d", i),
			Actor:     "admin",
			Action:    "test.action",
			Outcome:   store.AuditOutcomeSuccess,
			CreatedAt: int64(3000 + i*10),
		}); err != nil {
			t.Fatalf("CreateAuditEvent(%d): %v", i, err)
		}
	}
	rec = doJSON(t, env.srv, "GET", "/api/v1/audit-events?actor=admin&action=test.action&page=1&pageSize=2", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET audit-events page 1: %d %s", rec.Code, rec.Body.String())
	}
	var auRes struct {
		AuditEvents []store.AuditEvent `json:"auditEvents"`
		Total       int64              `json:"total"`
		TotalPages  int                `json:"totalPages"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &auRes)
	if auRes.Total != 3 || auRes.TotalPages != 2 || len(auRes.AuditEvents) != 1 || auRes.AuditEvents[0].ID != "au-0" {
		t.Fatalf("unexpected audit-events page 1: %+v", auRes)
	}

	// Seed alert events and deliveries.
	for i := 0; i < 3; i++ {
		if err := env.st.CreateAlertEvent(ctx, &store.AlertEvent{
			ID:          fmt.Sprintf("ae-%d", i),
			EventKey:    fmt.Sprintf("ek-%d", i),
			EventType:   "EXECUTION_FAILED",
			Severity:    store.AlertSeverityCritical,
			Status:      store.AlertStatusOpen,
			Title:       fmt.Sprintf("alert %d", i),
			Message:     "boom",
			FirstSeenAt: int64(4000 + i*10),
			LastSeenAt:  int64(4000 + i*10),
		}); err != nil {
			t.Fatalf("CreateAlertEvent(%d): %v", i, err)
		}
		if err := env.st.CreateAlertDelivery(ctx, &store.AlertDelivery{
			ID:          fmt.Sprintf("ad-%d", i),
			EventID:     fmt.Sprintf("ae-%d", i),
			ChannelID:   "ch-1",
			ChannelName: "ops",
			ChannelType: "WEBHOOK",
			Status:      store.DeliveryStatusFailed,
			Attempts:    1,
			MaxAttempts: 3,
			CreatedAt:   int64(5000 + i*10),
			UpdatedAt:   int64(5000 + i*10),
		}); err != nil {
			t.Fatalf("CreateAlertDelivery(%d): %v", i, err)
		}
	}
	rec = doJSON(t, env.srv, "GET", "/api/v1/alerts/events?page=0&pageSize=2", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET alert events page 0: %d %s", rec.Code, rec.Body.String())
	}
	var aeRes struct {
		Events     []store.AlertEvent `json:"events"`
		Total      int64              `json:"total"`
		TotalPages int                `json:"totalPages"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &aeRes)
	if aeRes.Total != 3 || aeRes.TotalPages != 2 || len(aeRes.Events) != 2 || aeRes.Events[0].ID != "ae-2" {
		t.Fatalf("unexpected alert events page 0: %+v", aeRes)
	}

	rec = doJSON(t, env.srv, "GET", "/api/v1/alerts/deliveries?page=1&pageSize=2", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET alert deliveries page 1: %d %s", rec.Code, rec.Body.String())
	}
	var adRes struct {
		Deliveries []store.AlertDelivery `json:"deliveries"`
		Total      int64                 `json:"total"`
		TotalPages int                   `json:"totalPages"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &adRes)
	if adRes.Total != 3 || adRes.TotalPages != 2 || len(adRes.Deliveries) != 1 || adRes.Deliveries[0].ID != "ad-0" {
		t.Fatalf("unexpected alert deliveries page 1: %+v", adRes)
	}

	// Invalid pageSize returns 400 across endpoints.
	for _, path := range []string{
		"/api/v1/fillbacks?pageSize=0",
		"/api/v1/schema-changes?pageSize=-1",
		"/api/v1/audit-events?page=abc",
		"/api/v1/alerts/events?pageSize=xyz",
		"/api/v1/alerts/deliveries?page=-2",
	} {
		rec = doJSON(t, env.srv, "GET", path, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for %s, got %d %s", path, rec.Code, rec.Body.String())
		}
	}
}
