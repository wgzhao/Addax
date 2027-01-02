// Package api exposes the HTTP REST API, SSE real-time log stream, Worker
// WebSocket endpoint, and embedded/external SPA frontend for addax-server.
package api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/spi"
	"github.com/wgzhao/addax/internal/workerproto"
)

// Options configures the HTTP API server handler.
type Options struct {
	Version              string
	WebDir               string
	EmbeddedFS           fs.FS
	AuthEnabled          bool
	JWTSecret            string
	JWTTTL               time.Duration
	SecretKey            string
	PreviousSecretKey    string
	TradeCalendarURL     string
	TradeCalendarTimeout time.Duration
	Logger               *log.Logger
}

// Server wires HTTP routes to the backing Store and Scheduler.
type Server struct {
	store               store.Store
	scheduler           *scheduler.Scheduler
	opts                Options
	logger              *log.Logger
	startedAt           time.Time
	mux                 *http.ServeMux
	jwt                 *JWTManager
	secrets             *SecretBox
	alerts              *AlertEngine
	tradeCalClient      *http.Client
	typeMapMu           sync.RWMutex
	hiveTypeMap         map[string]string
	hiveTypeMapLoadedAt time.Time
	revokedMu           sync.RWMutex
	revokedTokens       map[string]int64
	deniedAuditMu       sync.Mutex
	deniedAuditLast     map[string]int64
}

// NewServer builds an http.Handler serving the API, Worker WebSocket, and UI.
func NewServer(st store.Store, sched *scheduler.Scheduler, opts Options) *Server {
	logger := opts.Logger
	if logger == nil {
		logger = log.New(os.Stderr, "[addax-server] ", log.LstdFlags)
	}
	secrets := NewSecretBox(opts.SecretKey, opts.PreviousSecretKey)
	if st != nil && (strings.TrimSpace(opts.SecretKey) != "" || strings.TrimSpace(opts.PreviousSecretKey) != "") {
		st.SetSecretBox(secrets)
	}
	alerts := NewAlertEngine(st, secrets, nil)
	s := &Server{
		store:           st,
		scheduler:       sched,
		opts:            opts,
		logger:          logger,
		startedAt:       time.Now(),
		mux:             http.NewServeMux(),
		jwt:             NewJWTManager(opts.JWTSecret, opts.JWTTTL),
		secrets:         secrets,
		alerts:          alerts,
		tradeCalClient:  newTradeCalendarHTTPClient(opts.TradeCalendarTimeout),
		revokedTokens:   make(map[string]int64),
		deniedAuditLast: make(map[string]int64),
	}
	if st != nil {
		s.loadRevokedTokens(context.Background())
	}
	if sched != nil {
		sched.SetOutcomeHook(alerts.RecordExecutionOutcome)
		sched.SetDayCutRefreshFunc(s.refreshCollectionForDayCut)
		sched.SetDayCutOutcomeHook(s.handleDayCutOutcome)
		sched.SetDailySummaryHook(s.handleDailySummary)
		sched.SetCalendarAlertHook(s.handleCalendarExpiredAlert)
	}
	s.registerRoutes()
	return s
}

func (s *Server) logf(format string, args ...any) {
	if s != nil && s.logger != nil {
		s.logger.Printf(format, args...)
	}
}

// Alerts returns the control-plane alert engine.
func (s *Server) Alerts() *AlertEngine {
	return s.alerts
}

// StartBackground launches background server loops (such as alert delivery retries).
func (s *Server) StartBackground(ctx context.Context) {
	if s.alerts != nil {
		s.alerts.StartRetryLoop(ctx)
	}
}

type apiResponseRecorder struct {
	http.ResponseWriter
	status int
	errBuf bytes.Buffer
}

func (rr *apiResponseRecorder) WriteHeader(code int) {
	rr.status = code
	rr.ResponseWriter.WriteHeader(code)
}

func (rr *apiResponseRecorder) Write(b []byte) (int, error) {
	if rr.status == 0 {
		rr.status = http.StatusOK
	}
	if rr.status >= 400 && rr.errBuf.Len() < 512 {
		rem := 512 - rr.errBuf.Len()
		if len(b) > rem {
			rr.errBuf.Write(b[:rem])
		} else {
			rr.errBuf.Write(b)
		}
	}
	return rr.ResponseWriter.Write(b)
}

func (rr *apiResponseRecorder) Flush() {
	if f, ok := rr.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (rr *apiResponseRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := rr.ResponseWriter.(http.Hijacker); ok {
		return h.Hijack()
	}
	return nil, nil, errors.New("hijack not supported")
}

func (rr *apiResponseRecorder) Unwrap() http.ResponseWriter {
	return rr.ResponseWriter
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.URL.Path, "/api/") {
		s.serveWithAuth(w, r)
		return
	}
	start := time.Now()
	rec := &apiResponseRecorder{ResponseWriter: w, status: http.StatusOK}
	s.serveWithAuth(rec, r)
	dur := time.Since(start).Round(time.Millisecond)
	if rec.status >= 500 {
		s.logf("ERROR: %s %s -> %d (%s) %s", r.Method, r.URL.Path, rec.status, dur, strings.TrimSpace(rec.errBuf.String()))
	} else if rec.status >= 400 {
		s.logf("WARN: %s %s -> %d (%s) %s", r.Method, r.URL.Path, rec.status, dur, strings.TrimSpace(rec.errBuf.String()))
	} else if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodOptions {
		s.logf("INFO: %s %s -> %d (%s)", r.Method, r.URL.Path, rec.status, dur)
	}
}

func (s *Server) registerRoutes() {
	// Worker bidirectional WebSocket endpoint.
	s.mux.HandleFunc("GET /ws/worker", s.scheduler.HandleWorkerWS)

	// Health, dashboard summary, plugins, and worker pool.
	s.mux.HandleFunc("GET /api/v1/health", s.handleHealth)
	s.mux.HandleFunc("GET /api/v1/integration/collection-status", s.handleIntegrationCollectionStatusGet)
	s.mux.HandleFunc("POST /api/v1/integration/collection-status", s.handleIntegrationCollectionStatusPost)
	s.mux.HandleFunc("GET /api/v1/system/encryption-status", s.handleGetEncryptionStatus)
	s.mux.HandleFunc("GET /api/v1/dashboard/summary", s.handleDashboardSummary)
	s.mux.HandleFunc("GET /api/v1/dashboard/analytics", s.handleDashboardAnalytics)
	s.mux.HandleFunc("GET /api/v1/insights", s.handleGetInsights)
	s.mux.HandleFunc("GET /api/v1/insights/acks", s.handleListInsightAcks)
	s.mux.HandleFunc("POST /api/v1/insights/acks", s.handleCreateInsightAck)
	s.mux.HandleFunc("DELETE /api/v1/insights/acks/{collectionId}/{anomalyType}", s.handleDeleteInsightAck)
	s.mux.HandleFunc("GET /api/v1/plugins", s.handleListPlugins)
	s.mux.HandleFunc("GET /api/v1/workers", s.handleListWorkers)

	// Data sources (readers & target endpoints).
	s.mux.HandleFunc("GET /api/v1/datasources", s.handleListDataSources)
	s.mux.HandleFunc("POST /api/v1/datasources", s.handleCreateDataSource)
	s.mux.HandleFunc("GET /api/v1/datasources/{id}", s.handleGetDataSource)
	s.mux.HandleFunc("PUT /api/v1/datasources/{id}", s.handleUpdateDataSource)
	s.mux.HandleFunc("DELETE /api/v1/datasources/{id}", s.handleDeleteDataSource)
	s.mux.HandleFunc("POST /api/v1/datasources/{id}/enable", s.handleSetDataSourceEnabled(true))
	s.mux.HandleFunc("POST /api/v1/datasources/{id}/disable", s.handleSetDataSourceEnabled(false))
	s.mux.HandleFunc("POST /api/v1/datasources/{id}/collectable-tables", s.handleCollectableTables)
	s.mux.HandleFunc("GET /api/v1/datasources/{id}/recent-target-schemas", s.handleRecentTargetSchemas)

	// Collection definitions & route lifecycle.
	s.mux.HandleFunc("GET /api/v1/collections", s.handleListCollections)
	s.mux.HandleFunc("GET /api/v1/collections/options", s.handleListCollectionOptions)
	s.mux.HandleFunc("POST /api/v1/collections", s.handleCreateCollection)
	s.mux.HandleFunc("POST /api/v1/collections/batch-run", s.handleBatchRunCollections)
	s.mux.HandleFunc("POST /api/v1/collections/batch-status", s.handleBatchUpdateCollectionStatus)
	s.mux.HandleFunc("POST /api/v1/collections/batch-pause", s.handleBatchSetCollectionPaused)
	s.mux.HandleFunc("POST /api/v1/collections/batch-retire", s.handleBatchRetireCollections)
	s.mux.HandleFunc("POST /api/v1/collections/batch-restore", s.handleBatchRestoreCollections)
	s.mux.HandleFunc("POST /api/v1/collections/schema/refresh-batch", s.handleBatchRefreshSchema)
	s.mux.HandleFunc("POST /api/v1/collections/plans/preview", s.handlePreviewCollectionPlans)
	s.mux.HandleFunc("POST /api/v1/collections/plans/commit", s.handleCommitCollectionPlans)
	s.mux.HandleFunc("GET /api/v1/collections/{id}", s.handleGetCollection)
	s.mux.HandleFunc("PUT /api/v1/collections/{id}", s.handleUpdateCollection)
	s.mux.HandleFunc("POST /api/v1/collections/{id}/retire", s.handleRetireCollection)
	s.mux.HandleFunc("POST /api/v1/collections/{id}/restore", s.handleRestoreCollection)
	s.mux.HandleFunc("POST /api/v1/collections/{id}/pause", s.handleSetCollectionPaused(true))
	s.mux.HandleFunc("POST /api/v1/collections/{id}/resume", s.handleSetCollectionPaused(false))
	s.mux.HandleFunc("GET /api/v1/collections/{id}/job-preview", s.handlePreviewCollectionJob)
	s.mux.HandleFunc("GET /api/v1/collections/{id}/addax-job", s.handleGetCollectionAddaxJob)
	s.mux.HandleFunc("POST /api/v1/collections/{id}/run", s.handleRunCollection)
	s.mux.HandleFunc("GET /api/v1/collections/{id}/executions", s.handleListCollectionExecutions)
	s.mux.HandleFunc("GET /api/v1/collections/{id}/executions/{execId}/job", s.handleGetCollectionExecutionJob)
	s.mux.HandleFunc("GET /api/v1/collections/{id}/collected-dates", s.handleListCollectedDates)

	// Column mappings, partition bindings, target contract & DDL evolution (M2.2).
	s.mux.HandleFunc("GET /api/v1/collections/{id}/column-mappings", s.handleListColumnMappings)
	s.mux.HandleFunc("PUT /api/v1/collections/{id}/column-mappings", s.handleSaveColumnMappings)
	s.mux.HandleFunc("POST /api/v1/collections/{id}/columns", s.handleAddCollectionColumn)
	s.mux.HandleFunc("GET /api/v1/collections/{id}/partition-bindings", s.handleListPartitionBindings)
	s.mux.HandleFunc("PUT /api/v1/collections/{id}/partition-bindings", s.handleSavePartitionBindings)
	s.mux.HandleFunc("POST /api/v1/collections/{id}/schema/refresh", s.handleRefreshCollectionSchema)
	s.mux.HandleFunc("POST /api/v1/collections/{id}/contract/check", s.handleCheckTargetContract)
	s.mux.HandleFunc("POST /api/v1/collections/{id}/schema-plan/preview", s.handlePreviewSchemaPlan)
	s.mux.HandleFunc("POST /api/v1/collections/{id}/schema-plan/apply", s.handleApplySchemaPlan)
	s.mux.HandleFunc("GET /api/v1/schema-changes", s.handleListSchemaChanges)

	// Fillback (backfill) batches.
	s.mux.HandleFunc("POST /api/v1/fillbacks", s.handleSubmitFillback)
	s.mux.HandleFunc("GET /api/v1/fillbacks", s.handleListFillbacks)
	s.mux.HandleFunc("GET /api/v1/fillbacks/{id}", s.handleGetFillback)
	s.mux.HandleFunc("POST /api/v1/fillbacks/{id}/cancel", s.handleCancelFillback)

	// Control-plane metadata introspection (local or remote worker proxy).
	s.mux.HandleFunc("POST /api/v1/inspect/{action}", s.handleInspect)

	// Jobs & job generator.
	s.mux.HandleFunc("POST /api/v1/jobs/generate", s.handleGenerateJob)
	s.mux.HandleFunc("GET /api/v1/jobs", s.handleListJobs)
	s.mux.HandleFunc("POST /api/v1/jobs", s.handleCreateJob)
	s.mux.HandleFunc("GET /api/v1/jobs/{id}", s.handleGetJob)
	s.mux.HandleFunc("PUT /api/v1/jobs/{id}", s.handleUpdateJob)
	s.mux.HandleFunc("DELETE /api/v1/jobs/{id}", s.handleDeleteJob)
	s.mux.HandleFunc("POST /api/v1/jobs/{id}/run", s.handleRunJob)

	// Executions, control, historical logs, and SSE live streaming.
	s.mux.HandleFunc("GET /api/v1/executions", s.handleListExecutions)
	s.mux.HandleFunc("GET /api/v1/executions/{id}", s.handleGetExecution)
	s.mux.HandleFunc("GET /api/v1/executions/{id}/job", s.handleGetExecutionJob)
	s.mux.HandleFunc("POST /api/v1/executions/{id}/cancel", s.handleCancelExecution)
	s.mux.HandleFunc("POST /api/v1/executions/{id}/rerun", s.handleRerunExecution)
	s.mux.HandleFunc("GET /api/v1/executions/{id}/logs", s.handleListExecutionLogs)
	s.mux.HandleFunc("GET /api/v1/executions/{id}/stream", s.handleStreamExecution)
	s.mux.HandleFunc("POST /api/v1/logs/cleanup", s.handleCleanupExecutionLogs)

	// M3: Failure facts & Error Center.
	s.mux.HandleFunc("GET /api/v1/failures", s.handleListFailures)
	s.mux.HandleFunc("GET /api/v1/failures/aggregate", s.handleAggregateFailures)
	s.mux.HandleFunc("POST /api/v1/failures/cleanup", s.handleCleanupFailures)
	s.mux.HandleFunc("GET /api/v1/failures/{id}", s.handleGetFailure)

	// M3: Multi-channel alerting, rules, silences, events & deliveries.
	s.mux.HandleFunc("GET /api/v1/alerts/channels", s.handleListAlertChannels)
	s.mux.HandleFunc("POST /api/v1/alerts/channels", s.handleCreateAlertChannel)
	s.mux.HandleFunc("GET /api/v1/alerts/channels/{id}", s.handleGetAlertChannel)
	s.mux.HandleFunc("PUT /api/v1/alerts/channels/{id}", s.handleUpdateAlertChannel)
	s.mux.HandleFunc("DELETE /api/v1/alerts/channels/{id}", s.handleDeleteAlertChannel)
	s.mux.HandleFunc("POST /api/v1/alerts/channels/{id}/test", s.handleTestAlertChannel)
	s.mux.HandleFunc("POST /api/v1/alerts/channels/{id}/enable", s.handleSetAlertChannelEnabled(true))
	s.mux.HandleFunc("POST /api/v1/alerts/channels/{id}/disable", s.handleSetAlertChannelEnabled(false))
	s.mux.HandleFunc("GET /api/v1/alerts/rules", s.handleListAlertRules)
	s.mux.HandleFunc("POST /api/v1/alerts/rules", s.handleCreateAlertRule)
	s.mux.HandleFunc("PUT /api/v1/alerts/rules/{id}", s.handleUpdateAlertRule)
	s.mux.HandleFunc("DELETE /api/v1/alerts/rules/{id}", s.handleDeleteAlertRule)
	s.mux.HandleFunc("GET /api/v1/alerts/silences", s.handleListAlertSilences)
	s.mux.HandleFunc("POST /api/v1/alerts/silences", s.handleCreateAlertSilence)
	s.mux.HandleFunc("DELETE /api/v1/alerts/silences/{id}", s.handleDeleteAlertSilence)
	s.mux.HandleFunc("GET /api/v1/alerts/events", s.handleListAlertEvents)
	s.mux.HandleFunc("POST /api/v1/alerts/events/{id}/resolve", s.handleResolveAlertEvent)
	s.mux.HandleFunc("GET /api/v1/alerts/deliveries", s.handleListAlertDeliveries)
	s.mux.HandleFunc("POST /api/v1/alerts/deliveries/{id}/retry", s.handleRetryAlertDelivery)

	// M3: Authentication, RBAC users, source-level OPERATE grants & audit trail.
	s.mux.HandleFunc("POST /api/v1/auth/login", s.handleLogin)
	s.mux.HandleFunc("POST /api/v1/auth/logout", s.handleLogout)
	s.mux.HandleFunc("GET /api/v1/auth/me", s.handleAuthMe)
	s.mux.HandleFunc("POST /api/v1/auth/change-password", s.handleChangePassword)
	s.mux.HandleFunc("PUT /api/v1/auth/profile", s.handleUpdateProfile)
	s.mux.HandleFunc("GET /api/v1/users", s.handleListUsers)
	s.mux.HandleFunc("POST /api/v1/users", s.handleCreateUser)
	s.mux.HandleFunc("GET /api/v1/users/{id}", s.handleGetUser)
	s.mux.HandleFunc("PUT /api/v1/users/{id}", s.handleUpdateUser)
	s.mux.HandleFunc("DELETE /api/v1/users/{id}", s.handleDeleteUser)
	s.mux.HandleFunc("POST /api/v1/users/{id}/reset-password", s.handleResetUserPassword)
	s.mux.HandleFunc("GET /api/v1/users/{id}/grants", s.handleListUserGrants)
	s.mux.HandleFunc("PUT /api/v1/users/{id}/grants", s.handleReplaceUserGrants)
	s.mux.HandleFunc("GET /api/v1/audit-events", s.handleListAuditEvents)

	// System settings, dictionaries, calendars, and day-cut refresh.
	s.mux.HandleFunc("GET /api/v1/settings", s.handleGetSettings)
	s.mux.HandleFunc("PUT /api/v1/settings", s.handleUpdateSettings)
	s.mux.HandleFunc("GET /api/v1/dicts", s.handleListDicts)
	s.mux.HandleFunc("GET /api/v1/dicts/{code}/items", s.handleListDictItems)
	s.mux.HandleFunc("PUT /api/v1/dicts/{code}/items/{key}", s.handleUpsertDictItem)
	s.mux.HandleFunc("DELETE /api/v1/dicts/{code}/items/{key}", s.handleDeleteDictItem)
	s.mux.HandleFunc("GET /api/v1/type-mappings", s.handleListTypeMappings)
	s.mux.HandleFunc("POST /api/v1/type-mappings", s.handleCreateTypeMapping)
	s.mux.HandleFunc("PUT /api/v1/type-mappings/{sourceType}", s.handleUpdateTypeMapping)
	s.mux.HandleFunc("DELETE /api/v1/type-mappings/{sourceType}", s.handleDeleteTypeMapping)
	s.mux.HandleFunc("GET /api/v1/calendars/{calendar}/dates", s.handleListCalendarDates)
	s.mux.HandleFunc("POST /api/v1/calendars/{calendar}/generate", s.handleGenerateCalendar)
	s.mux.HandleFunc("POST /api/v1/calendars/{calendar}/refresh-trade/{year}", s.handleRefreshTradeCalendar)
	s.mux.HandleFunc("POST /api/v1/calendars/{calendar}/dates", s.handleAddCalendarDate)
	s.mux.HandleFunc("DELETE /api/v1/calendars/{calendar}/dates/{date}", s.handleDeleteCalendarDate)
	s.mux.HandleFunc("GET /api/v1/day-cut/status", s.handleDayCutStatus)
	s.mux.HandleFunc("GET /api/v1/day-cut/runs", s.handleListDayCutRuns)
	s.mux.HandleFunc("POST /api/v1/day-cut/run", s.handleTriggerDayCut)

	// Static frontend (external --web-dir overrides go:embed static assets).
	s.mux.Handle("/", s.buildStaticHandler())
}

func (s *Server) handleGetEncryptionStatus(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	status, err := s.store.GetEncryptionStatus(r.Context())
	if err != nil {
		s.logf("ERROR: get encryption status failed: %v", err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	workers := s.scheduler.ListWorkers()
	writeJSON(w, http.StatusOK, map[string]any{
		"status":        "ok",
		"version":       s.opts.Version,
		"uptimeSec":     int64(time.Since(s.startedAt).Seconds()),
		"workerCount":   len(workers),
		"timestampUnix": time.Now().Unix(),
	})
}

func (s *Server) handleListPlugins(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"plugins": spi.ListDescriptors(),
	})
}

func (s *Server) handleListWorkers(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"workers": s.scheduler.ListWorkers(),
	})
}

// --- DataSources ---

func maskDataSource(ds store.DataSource) store.DataSource {
	ds.Config = MaskConfigJSON(ds.Config)
	return ds
}

func (s *Server) handleListDataSources(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListDataSources(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	masked := make([]store.DataSource, len(items))
	for i, it := range items {
		masked[i] = maskDataSource(it)
	}
	writeJSON(w, http.StatusOK, map[string]any{"datasources": masked})
}

func (s *Server) handleGetDataSource(w http.ResponseWriter, r *http.Request) {
	ds, err := s.store.GetDataSource(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "datasource not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, maskDataSource(*ds))
}

func (s *Server) handleCreateDataSource(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	var body struct {
		store.DataSource
		Enabled *bool `json:"enabled"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	req := body.DataSource
	req.Enabled = true
	if body.Enabled != nil {
		req.Enabled = *body.Enabled
	}
	req.Name = strings.TrimSpace(req.Name)
	req.Plugin = strings.ToLower(strings.TrimSpace(req.Plugin))
	req.ScheduleCron = strings.TrimSpace(req.ScheduleCron)
	req.Calendar = strings.TrimSpace(req.Calendar)
	if req.Name == "" || req.Plugin == "" {
		writeError(w, http.StatusBadRequest, "name and plugin are required")
		return
	}
	if req.ScheduleCron != "" {
		if _, err := scheduler.ParseSchedule(req.ScheduleCron); err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid scheduleCron: %v", err))
			return
		}
	}
	if req.Kind == "" {
		if desc, ok := spi.GetDescriptor(req.Plugin); ok {
			req.Kind = desc.Kind
		} else if strings.HasSuffix(req.Plugin, "writer") {
			req.Kind = "writer"
		} else {
			req.Kind = "reader"
		}
	}
	if req.Kind == "writer" {
		if strings.TrimSpace(req.TargetFamily) == "" {
			req.TargetFamily = inferTargetFamily(req.Plugin)
		}
	} else {
		req.IsDefault = false
	}
	if len(req.Config) == 0 {
		req.Config = json.RawMessage(`{}`)
	}
	if !json.Valid(req.Config) {
		writeError(w, http.StatusBadRequest, "config must be valid JSON")
		return
	}
	now := time.Now().UnixMilli()
	req.ID = "ds-" + randomHex(6)
	req.CreatedAt = now
	req.UpdatedAt = now
	if err := s.store.CreateDataSource(r.Context(), &req); err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	s.recordAudit(r, "datasource.create", "datasource", req.ID, req.ID, store.AuditOutcomeSuccess, map[string]any{"name": req.Name, "plugin": req.Plugin})
	writeJSON(w, http.StatusCreated, maskDataSource(req))
}

func (s *Server) handleUpdateDataSource(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	id := r.PathValue("id")
	existing, err := s.store.GetDataSource(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "datasource not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	var body struct {
		store.DataSource
		Enabled   *bool `json:"enabled"`
		IsDefault *bool `json:"isDefault"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	req := body.DataSource
	req.ID = id
	req.CreatedAt = existing.CreatedAt
	req.UpdatedAt = time.Now().UnixMilli()
	req.Enabled = existing.Enabled
	if body.Enabled != nil {
		req.Enabled = *body.Enabled
	}
	req.IsDefault = existing.IsDefault
	if body.IsDefault != nil {
		req.IsDefault = *body.IsDefault
	}
	if strings.TrimSpace(req.Name) == "" {
		req.Name = existing.Name
	}
	if strings.TrimSpace(req.Plugin) == "" {
		req.Plugin = existing.Plugin
	} else {
		req.Plugin = strings.ToLower(strings.TrimSpace(req.Plugin))
	}
	if strings.TrimSpace(req.Kind) == "" {
		req.Kind = existing.Kind
	}
	if req.Kind != "writer" {
		req.IsDefault = false
	}
	if strings.TrimSpace(req.TargetFamily) == "" {
		req.TargetFamily = existing.TargetFamily
	}
	req.ScheduleCron = strings.TrimSpace(req.ScheduleCron)
	if req.ScheduleCron != "" {
		if _, err := scheduler.ParseSchedule(req.ScheduleCron); err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid scheduleCron: %v", err))
			return
		}
	}
	if req.WorkerLabels == nil {
		req.WorkerLabels = existing.WorkerLabels
	}
	if len(req.Config) == 0 {
		req.Config = existing.Config
	} else {
		if !json.Valid(req.Config) {
			writeError(w, http.StatusBadRequest, "config must be valid JSON")
			return
		}
		// Preserve stored secrets whenever the client echoes back "******".
		req.Config = MergeMaskedConfig(existing.Config, req.Config)
	}
	if err := s.store.UpdateDataSource(r.Context(), &req); err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	s.recordAudit(r, "datasource.update", "datasource", req.ID, req.ID, store.AuditOutcomeSuccess, map[string]any{"name": req.Name})
	writeJSON(w, http.StatusOK, maskDataSource(req))
}

func inferTargetFamily(plugin string) string {
	p := strings.ToLower(strings.TrimSpace(plugin))
	if strings.Contains(p, "hdfs") || strings.Contains(p, "hive") {
		return store.TargetFamilyHDFS
	}
	return store.TargetFamilyRDBMS
}

func (s *Server) handleDeleteDataSource(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	id := r.PathValue("id")
	err := s.store.DeleteDataSource(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "datasource not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "datasource.delete", "datasource", id, id, store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

// --- Inspect ---

func (s *Server) handleInspect(w http.ResponseWriter, r *http.Request) {
	action := strings.ToLower(strings.TrimSpace(r.PathValue("action")))
	var body struct {
		DataSourceID string            `json:"datasourceId"`
		Plugin       string            `json:"plugin"`
		Param        json.RawMessage   `json:"param"`
		Schema       string            `json:"schema"`
		Table        string            `json:"table"`
		Statements   []string          `json:"statements"`
		WorkerLabels map[string]string `json:"workerLabels"`
		TimeoutSec   int               `json:"timeoutSec"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	pluginName := body.Plugin
	param := body.Param
	labels := body.WorkerLabels
	targetFamily := ""
	dsName := body.DataSourceID

	if strings.TrimSpace(body.DataSourceID) != "" {
		ds, err := s.store.GetDataSource(r.Context(), body.DataSourceID)
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "datasource not found")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		dsName = ds.Name
		targetFamily = ds.TargetFamily
		if pluginName == "" {
			pluginName = ds.Plugin
		}
		if len(param) == 0 {
			param = ds.Config
		} else {
			// Restore stored secrets when testing an edited datasource whose
			// form still holds masked "******" placeholders.
			param = MergeMaskedConfig(ds.Config, param)
		}
		if len(labels) == 0 {
			labels = ds.WorkerLabels
		}
	}

	// Route Hive/HDFS SQL-backed inspection actions (schemas, tables, describe,
	// exec-ddl, max-value) through hivereader (hive-go) when HiveServer2 URL is set.
	if action == "schemas" || action == "tables" || action == "describe" || action == "exec-ddl" || action == "max-value" {
		resolvedPlugin, resolvedParam, err := s.resolveTargetInspect(&store.DataSource{
			Name:         dsName,
			Plugin:       pluginName,
			TargetFamily: targetFamily,
			Config:       param,
		}, action)
		if err != nil {
			s.logf("WARN: inspect resolve failed: action=%s plugin=%s ds=%s err=%v", action, pluginName, dsName, err)
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		pluginName = resolvedPlugin
		param = resolvedParam
	}

	res := s.scheduler.Inspect(r.Context(), workerproto.InspectRequestPayload{
		Action:     action,
		Plugin:     pluginName,
		Param:      param,
		Schema:     body.Schema,
		Table:      body.Table,
		Statements: body.Statements,
		TimeoutSec: body.TimeoutSec,
	}, labels)

	if !res.OK {
		s.logf("WARN: inspect failed: action=%s plugin=%s ds=%s schema=%s table=%s err=%s",
			action, pluginName, dsName, body.Schema, body.Table, res.Error)
		writeError(w, http.StatusBadRequest, res.Error)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(res.Data)
}

// --- Jobs ---

func (s *Server) handleGenerateJob(w http.ResponseWriter, r *http.Request) {
	var req generateJobRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	readerDS, err := s.store.GetDataSource(r.Context(), req.ReaderSourceID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "reader datasource not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	var writerDS *store.DataSource
	if strings.TrimSpace(req.WriterSourceID) != "" {
		writerDS, err = s.store.GetDataSource(r.Context(), req.WriterSourceID)
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "writer datasource not found")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}

	cfg, err := buildGeneratedJobConfig(readerDS, writerDS, req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	name := strings.TrimSpace(req.Name)
	if name == "" {
		tbl := strings.TrimSpace(req.Table)
		if tbl == "" {
			tbl = "job"
		}
		name = fmt.Sprintf("%s_%s", readerDS.Name, tbl)
	}
	writerPlugin := "streamwriter"
	if writerDS != nil {
		writerPlugin = writerDS.Plugin
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"name":           name,
		"readerSourceId": readerDS.ID,
		"writerSourceId": req.WriterSourceID,
		"readerPlugin":   readerDS.Plugin,
		"writerPlugin":   writerPlugin,
		"workerLabels":   readerDS.WorkerLabels,
		"config":         cfg,
	})
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListJobs(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": items})
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	job, err := s.store.GetJob(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	var req store.Job
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "name is required")
		return
	}
	if len(req.Config) == 0 || !json.Valid(req.Config) {
		writeError(w, http.StatusBadRequest, "config must be valid JSON")
		return
	}
	fillPluginsFromJobConfig(&req)
	now := time.Now().UnixMilli()
	req.ID = "job-" + randomHex(6)
	req.CreatedAt = now
	req.UpdatedAt = now
	if err := s.store.CreateJob(r.Context(), &req); err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, req)
}

func (s *Server) handleUpdateJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	existing, err := s.store.GetJob(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	var req store.Job
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.ID = id
	req.CreatedAt = existing.CreatedAt
	req.UpdatedAt = time.Now().UnixMilli()
	if strings.TrimSpace(req.Name) == "" {
		req.Name = existing.Name
	}
	if len(req.Config) == 0 {
		req.Config = existing.Config
	}
	if !json.Valid(req.Config) {
		writeError(w, http.StatusBadRequest, "config must be valid JSON")
		return
	}
	fillPluginsFromJobConfig(&req)
	if err := s.store.UpdateJob(r.Context(), &req); err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, req)
}

func (s *Server) handleDeleteJob(w http.ResponseWriter, r *http.Request) {
	err := s.store.DeleteJob(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

func (s *Server) handleRunJob(w http.ResponseWriter, r *http.Request) {
	job, err := s.store.GetJob(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	var body struct {
		Vars map[string]string `json:"vars"`
	}
	if r.Body != nil && r.ContentLength > 0 {
		_ = decodeJSON(r, &body)
	}

	ex, err := s.scheduler.TriggerJob(r.Context(), job, body.Vars)
	if err != nil {
		if strings.Contains(err.Error(), "job snapshot is unavailable") {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, ex)
}

// --- Executions & SSE ---

func (s *Server) handleListExecutions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	colID := strings.TrimSpace(q.Get("collectionId"))
	jobID := strings.TrimSpace(q.Get("jobId"))
	paged, page, pageSize, err := s.parsePageParams(r, "executions.list", defaultListPageSize, maxListPageSize)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !paged {
		limit, _ := strconv.Atoi(q.Get("limit"))
		var items []store.Execution
		if colID != "" {
			items, err = s.store.ListExecutionsByCollection(r.Context(), colID, limit)
		} else {
			items, err = s.store.ListExecutions(r.Context(), jobID, limit)
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		s.enrichExecutionsSourceID(r.Context(), items)
		writeJSON(w, http.StatusOK, map[string]any{"executions": items})
		return
	}

	rawHasLogs := strings.TrimSpace(q.Get("hasLogs"))
	filter := store.ExecutionFilter{
		CollectionID: colID,
		JobID:        jobID,
		Status:       strings.TrimSpace(q.Get("status")),
		BizDate:      strings.TrimSpace(q.Get("bizDate")),
		HasLogs:      strings.EqualFold(rawHasLogs, "true") || rawHasLogs == "1",
	}
	items, total, err := s.store.ListExecutionsPage(r.Context(), filter, page, pageSize)
	if err != nil {
		s.logf("ERROR: executions.list paged failed (page=%d pageSize=%d): %v", page, pageSize, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.enrichExecutionsSourceID(r.Context(), items)
	writeJSON(w, http.StatusOK, map[string]any{
		"executions": items,
		"page":       page,
		"pageSize":   pageSize,
		"total":      total,
		"totalPages": calcTotalPages(total, pageSize),
	})
}

func (s *Server) handleGetExecution(w http.ResponseWriter, r *http.Request) {
	ex, err := s.store.GetExecution(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "execution not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if ex.CollectionID != "" && ex.SourceID == "" {
		if sourceMap, err := s.store.GetCollectionSourceIDs(r.Context(), []string{ex.CollectionID}); err == nil {
			ex.SourceID = sourceMap[ex.CollectionID]
		}
	}
	writeJSON(w, http.StatusOK, ex)
}

func (s *Server) executionSourceID(ctx context.Context, ex *store.Execution) string {
	if ex == nil {
		return ""
	}
	if ex.CollectionID != "" {
		if col, err := s.store.GetCollection(ctx, ex.CollectionID); err == nil {
			return col.SourceID
		}
	}
	if ex.JobID != "" {
		if job, err := s.store.GetJob(ctx, ex.JobID); err == nil {
			return job.ReaderSourceID
		}
	}
	return ""
}

func (s *Server) requireExecutionOperate(w http.ResponseWriter, r *http.Request, ex *store.Execution) bool {
	if !s.opts.AuthEnabled {
		return true
	}
	if srcID := s.executionSourceID(r.Context(), ex); srcID != "" {
		return s.requireSourceOperate(w, r, srcID)
	}
	return s.requireAdmin(w, r)
}

func (s *Server) handleCancelExecution(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	existing, err := s.store.GetExecution(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "execution not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !s.requireExecutionOperate(w, r, existing) {
		return
	}
	ex, err := s.scheduler.CancelExecution(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "execution not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "execution.cancel", "execution", id, s.executionSourceID(r.Context(), ex), store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, ex)
}

func (s *Server) handleRerunExecution(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	existing, err := s.store.GetExecution(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "execution not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !s.requireExecutionOperate(w, r, existing) {
		return
	}
	ex, err := s.scheduler.RerunExecution(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "execution not found")
		return
	}
	if err != nil {
		if strings.Contains(err.Error(), "job snapshot is unavailable") {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	s.recordAudit(r, "execution.rerun", "execution", ex.ID, s.executionSourceID(r.Context(), ex), store.AuditOutcomeSuccess, map[string]any{"parentExecutionId": id})
	writeJSON(w, http.StatusAccepted, ex)
}

const errNoJobSnapshot = "该次执行没有保存任务快照"

func (s *Server) actorName(r *http.Request) string {
	if p := principalFromContext(r.Context()); p != nil {
		return p.Username
	}
	if !s.opts.AuthEnabled {
		return "system"
	}
	return "anonymous"
}

// handleGetCollectionExecutionJob returns the redacted job JSON for a single
// execution scoped to a collection. Table OPERATE permission is checked before
// looking up execId so callers cannot probe executions across collections.
func (s *Server) handleGetCollectionExecutionJob(w http.ResponseWriter, r *http.Request) {
	colID := r.PathValue("id")
	execID := r.PathValue("execId")
	col, err := s.store.GetCollection(r.Context(), colID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	}
	if err != nil {
		s.logf("ERROR: execution.job_snapshot.load_collection_failed: collection=%s err=%v", colID, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !s.requireSourceOperate(w, r, col.SourceID) {
		return
	}
	ex, err := s.store.GetExecution(r.Context(), execID)
	if errors.Is(err, store.ErrNotFound) || (err == nil && ex.CollectionID != col.ID) {
		s.logf("WARN: execution.job_snapshot.not_found: actor=%s collection=%s execution=%s", s.actorName(r), col.ID, execID)
		writeError(w, http.StatusNotFound, errNoJobSnapshot)
		return
	}
	if err != nil {
		s.logf("ERROR: execution.job_snapshot.load_failed: collection=%s execution=%s err=%v", col.ID, execID, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.writeExecutionJobSnapshot(w, r, ex)
}

// handleGetExecutionJob returns the redacted job JSON for an execution gated by
// source-level OPERATE permission (or admin for standalone jobs without a source).
func (s *Server) handleGetExecutionJob(w http.ResponseWriter, r *http.Request) {
	execID := r.PathValue("id")
	ex, err := s.store.GetExecution(r.Context(), execID)
	if errors.Is(err, store.ErrNotFound) {
		s.logf("WARN: execution.job_snapshot.not_found: actor=%s execution=%s", s.actorName(r), execID)
		writeError(w, http.StatusNotFound, errNoJobSnapshot)
		return
	}
	if err != nil {
		s.logf("ERROR: execution.job_snapshot.load_failed: execution=%s err=%v", execID, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !s.requireExecutionOperate(w, r, ex) {
		return
	}
	s.writeExecutionJobSnapshot(w, r, ex)
}

func (s *Server) writeExecutionJobSnapshot(w http.ResponseWriter, r *http.Request, ex *store.Execution) {
	if !scheduler.HasJobSnapshot(ex.JobSnapshot) {
		s.logf("INFO: execution.job_snapshot.empty: actor=%s collection=%s execution=%s", s.actorName(r), ex.CollectionID, ex.ID)
		writeError(w, http.StatusNotFound, errNoJobSnapshot)
		return
	}
	wasUnredacted := scheduler.HasUnredactedSecrets(ex.JobSnapshot)
	redacted, err := scheduler.RedactJobJSON(ex.JobSnapshot)
	if err != nil {
		s.logf("ERROR: execution.job_snapshot.redact_failed: collection=%s execution=%s err=%v", ex.CollectionID, ex.ID, err)
		writeError(w, http.StatusInternalServerError, "failed to redact execution job snapshot")
		return
	}
	if wasUnredacted {
		s.logf("WARN: execution.job_snapshot.legacy_unredacted: collection=%s execution=%s (redacted on read)", ex.CollectionID, ex.ID)
	}
	digest := strings.TrimSpace(ex.JobDigest)
	if digest == "" || wasUnredacted {
		digest = scheduler.JobSnapshotDigest(redacted)
	}
	s.recordAudit(r, "execution.job_snapshot.view", "execution", ex.ID, s.executionSourceID(r.Context(), ex), store.AuditOutcomeSuccess, map[string]any{
		"collectionId": ex.CollectionID,
		"jobDigest":    digest,
	})
	s.logf("INFO: execution.job_snapshot.view: actor=%s collection=%s execution=%s digest=%s",
		s.actorName(r), ex.CollectionID, ex.ID, scheduler.ShortDigest(digest))
	writeJSON(w, http.StatusOK, map[string]any{
		"executionId":  ex.ID,
		"collectionId": ex.CollectionID,
		"jobId":        ex.JobID,
		"bizDate":      ex.BizDate,
		"jobDigest":    digest,
		"jobSnapshot":  redacted,
	})
}

func (s *Server) handleListExecutionLogs(w http.ResponseWriter, r *http.Request) {
	execID := r.PathValue("id")
	if s.opts.AuthEnabled {
		ex, err := s.store.GetExecution(r.Context(), execID)
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "execution not found")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if !s.requireExecutionOperate(w, r, ex) {
			return
		}
	}
	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("afterSeq"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	logs, err := s.store.ListLogs(r.Context(), execID, afterSeq, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"logs": logs})
}

func (s *Server) handleStreamExecution(w http.ResponseWriter, r *http.Request) {
	execID := r.PathValue("id")
	ex, err := s.store.GetExecution(r.Context(), execID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "execution not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !s.requireExecutionOperate(w, r, ex) {
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	// Subscribe BEFORE loading historical logs so no chunks are dropped between
	// history query and live tail.
	subCh, unsub := s.scheduler.Subscribe(execID)
	defer unsub()

	sendSSE := func(eventName string, v any) bool {
		b, err := json.Marshal(v)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventName, b); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}

	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("afterSeq"), 10, 64)
	lastSentSeq := afterSeq

	// For non-terminal executions, emit initial status first so the UI header
	// updates immediately. For terminal executions, replay persisted logs BEFORE
	// sending the terminal status so clients closing on terminal status never
	// drop historical logs.
	if !workerproto.IsTerminalStatus(ex.Status) {
		if !sendSSE("status", ex) {
			return
		}
	}

	history, err := s.store.ListLogs(r.Context(), execID, afterSeq, 5000)
	if err == nil {
		for _, entry := range history {
			if !sendSSE("log", entry) {
				return
			}
			if entry.Seq > lastSentSeq {
				lastSentSeq = entry.Seq
			}
		}
	}

	if workerproto.IsTerminalStatus(ex.Status) {
		_ = sendSSE("status", ex)
		return
	}

	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-keepalive.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case ev := <-subCh:
			switch ev.Type {
			case "log":
				if ev.Log != nil && ev.Log.Seq > lastSentSeq {
					if !sendSSE("log", ev.Log) {
						return
					}
					lastSentSeq = ev.Log.Seq
				}
			case "status":
				if ev.Execution != nil {
					if !sendSSE("status", ev.Execution) {
						return
					}
					if workerproto.IsTerminalStatus(ev.Execution.Status) {
						return
					}
				}
			}
		}
	}
}

// --- Static UI hosting ---

func (s *Server) buildStaticHandler() http.Handler {
	var root fs.FS
	if dir := strings.TrimSpace(s.opts.WebDir); dir != "" {
		root = os.DirFS(dir)
	} else if s.opts.EmbeddedFS != nil {
		if sub, err := fs.Sub(s.opts.EmbeddedFS, "static"); err == nil {
			root = sub
		} else {
			root = s.opts.EmbeddedFS
		}
	}
	if root == nil {
		return http.NotFoundHandler()
	}

	fileServer := http.FileServer(http.FS(root))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") || strings.HasPrefix(r.URL.Path, "/ws/") {
			http.NotFound(w, r)
			return
		}
		cleanPath := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
		if cleanPath == "" || cleanPath == "." {
			cleanPath = "index.html"
		}
		if f, err := root.Open(cleanPath); err == nil {
			_ = f.Close()
			fileServer.ServeHTTP(w, r)
			return
		}
		// SPA fallback: serve index.html for client-side routes.
		if data, err := fs.ReadFile(root, "index.html"); err == nil {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
			return
		}
		http.NotFound(w, r)
	})
}

// --- Helpers ---

func fillPluginsFromJobConfig(job *store.Job) {
	var parsed struct {
		Job struct {
			Content []struct {
				Reader struct {
					Name string `json:"name"`
				} `json:"reader"`
				Writer struct {
					Name string `json:"name"`
				} `json:"writer"`
			} `json:"content"`
		} `json:"job"`
	}
	if err := json.Unmarshal(job.Config, &parsed); err == nil && len(parsed.Job.Content) > 0 {
		if job.ReaderPlugin == "" {
			job.ReaderPlugin = parsed.Job.Content[0].Reader.Name
		}
		if job.WriterPlugin == "" {
			job.WriterPlugin = parsed.Job.Content[0].Writer.Name
		}
	}
}

func decodeJSON(r *http.Request, dst any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 8<<20))
	return dec.Decode(dst)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"error": msg})
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}
