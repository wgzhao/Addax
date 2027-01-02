package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	// Register all built-in plugins for control-plane introspection and schema catalog.
	_ "github.com/wgzhao/addax/internal/plugins/builtin"

	"github.com/wgzhao/addax/internal/server/api"
	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/worker"
	"github.com/wgzhao/addax/internal/workerproto"
	"github.com/wgzhao/addax/web"
)

// Build metadata injected via -ldflags.
var (
	version   = "next-dev"
	commit    = "unknown"
	buildDate = "unknown"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "migrate-from-admin" {
		os.Exit(runMigrateFromAdmin(os.Args[2:]))
	}
	if len(os.Args) > 1 && os.Args[1] == "rotate-secrets" {
		os.Exit(runRotateSecrets(os.Args[2:]))
	}
	os.Exit(runServer())
}

func runRotateSecrets(args []string) int {
	fs := flag.NewFlagSet("rotate-secrets", flag.ContinueOnError)
	var (
		envFile           = fs.String("env-file", "", "path to static KEY=VALUE server env file (auto-discovers conf/server.env if omitted)")
		dataDir           = fs.String("data-dir", "./data", "directory for SQLite database and server state (fallback: ADDAX_DATA_DIR)")
		dsn               = fs.String("dsn", "", "database DSN: SQLite file path or postgres://... URL (overrides --data-dir; fallback: ADDAX_DSN)")
		secretKey         = fs.String("secret-key", "", "new active AES-256-GCM key (fallback: ADDAX_SECRET_KEY)")
		previousSecretKey = fs.String("previous-secret-key", "", "previous AES-256-GCM key used to decrypt existing enc:v2 values (fallback: ADDAX_SECRET_KEY_PREVIOUS)")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}

	logger := log.New(os.Stderr, "[rotate-secrets] ", log.LstdFlags)
	env, err := loadEnvSource(*envFile, logger)
	if err != nil {
		logger.Printf("ERROR: %v", err)
		return 1
	}

	activeKey := env.resolveString(fs, "ADDAX_SECRET_KEY", "secret-key", *secretKey)
	prevKey := env.resolveString(fs, "ADDAX_SECRET_KEY_PREVIOUS", "previous-secret-key", *previousSecretKey)
	if activeKey == "" {
		logger.Printf("ERROR: --secret-key or ADDAX_SECRET_KEY is required")
		return 1
	}

	effectiveDataDir := env.resolveString(fs, "ADDAX_DATA_DIR", "data-dir", *dataDir)
	dbPath := env.resolveString(fs, "ADDAX_DSN", "dsn", *dsn)
	if dbPath == "" {
		dbPath = filepath.Join(effectiveDataDir, "addax-server.db")
	}
	st, err := store.Open(dbPath)
	if err != nil {
		logger.Printf("ERROR: open store (%s): %v", redactDSN(dbPath), err)
		return 1
	}
	defer st.Close()

	box := store.NewSecretBox(activeKey, prevKey)
	st.SetSecretBox(box)

	report, err := st.ReencryptDataSources(context.Background())
	if err != nil {
		logger.Printf("ERROR: rotate secrets: %v", err)
		return 1
	}
	fmt.Printf("Rotation complete (activeKeyFp=%s): total=%d updated=%d fieldsReencrypted=%d skipped=%d\n",
		report.ActiveKeyFingerprint, report.TotalDataSources, report.UpdatedDataSources,
		report.FieldsReencrypted, report.SkippedDataSources)
	return 0
}

func runMigrateFromAdmin(args []string) int {
	fs := flag.NewFlagSet("migrate-from-admin", flag.ContinueOnError)
	var (
		envFile           = fs.String("env-file", "", "path to static KEY=VALUE server env file (auto-discovers conf/server.env if omitted)")
		sourcePG          = fs.String("source-pg", "", "source addax-admin PostgreSQL DSN (fallback: DB_HOST/DB_PORT/DB_NAME/DB_USERNAME/DB_PASSWORD or PG* env)")
		targetDSN         = fs.String("target-dsn", "./data/addax-server.db", "target addax-server DSN: SQLite path or postgres://... URL (fallback: ADDAX_DSN or ADDAX_DATA_DIR/addax-server.db)")
		secretKey         = fs.String("secret-key", "", "addax-admin ADDAX_SECRET_KEY for enc:v2 decryption (fallback: env ADDAX_SECRET_KEY)")
		previousSecretKey = fs.String("previous-secret-key", "", "addax-admin ADDAX_SECRET_KEY_PREVIOUS for key rotation (fallback: env ADDAX_SECRET_KEY_PREVIOUS)")
		alertSecretKey    = fs.String("alert-secret-key", "", "legacy ALERT_SECRET_KEY for v1 alert channels (fallback: env ALERT_SECRET_KEY)")
		jwtSecret         = fs.String("jwt-secret", "", "legacy JWT_SECRET fallback for v1 alert channels (fallback: env JWT_SECRET)")
		batchSize         = fs.Int("batch-size", 1000, "rows per streaming batch for large tables (logs, statistics, audit, etc.)")
		dryRun            = fs.Bool("dry-run", false, "inspect source tables and row counts without writing to target")
		skipBackups       = fs.Bool("skip-backups", true, "skip *_bak_* snapshot tables and flyway_schema_history")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}

	logger := log.New(os.Stderr, "[migrate-from-admin] ", log.LstdFlags)
	env, err := loadEnvSource(*envFile, logger)
	if err != nil {
		logger.Printf("ERROR: %v", err)
		return 1
	}

	effectiveSourcePG := strings.TrimSpace(*sourcePG)
	if effectiveSourcePG == "" {
		effectiveSourcePG = env.buildAdminSourcePGDSN()
	}
	effectiveTargetDSN := env.resolveString(fs, "ADDAX_DSN", "target-dsn", *targetDSN)
	if !flagSetWasPassed(fs, "target-dsn") && env.get("ADDAX_DSN") == "" {
		if dataDir := env.get("ADDAX_DATA_DIR"); dataDir != "" {
			effectiveTargetDSN = filepath.Join(dataDir, "addax-server.db")
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	report, err := store.MigrateFromAdmin(ctx, store.AdminMigrateOptions{
		SourcePG:          effectiveSourcePG,
		TargetDSN:         effectiveTargetDSN,
		SecretKey:         env.resolveString(fs, "ADDAX_SECRET_KEY", "secret-key", *secretKey),
		PreviousSecretKey: env.resolveString(fs, "ADDAX_SECRET_KEY_PREVIOUS", "previous-secret-key", *previousSecretKey),
		AlertSecretKey:    env.resolveString(fs, "ALERT_SECRET_KEY", "alert-secret-key", *alertSecretKey),
		JWTSecret:         env.resolveString(fs, "JWT_SECRET", "jwt-secret", *jwtSecret),
		BatchSize:         *batchSize,
		DryRun:            *dryRun,
		SkipBackups:       *skipBackups,
		Logger:            logger,
	})
	if err != nil {
		logger.Printf("ERROR: %v", err)
		return 1
	}

	if report.DryRun {
		fmt.Printf("DRY-RUN complete (%d ms, activeKeyFp=%s). Source tables (%d):\n",
			report.DurationMs, report.ActiveKeyFP, len(report.SourceTables))
		for tbl, cnt := range report.SourceTables {
			fmt.Printf("  %-32s %d rows\n", tbl, cnt)
		}
		return 0
	}

	fmt.Printf("Migration complete in %d ms -> %s\n", report.DurationMs, redactDSN(effectiveTargetDSN))
	fmt.Printf("  Native tables: reader_datasources=%d writer_datasources=%d collections=%d column_mappings=%d partition_bindings=%d schema_changes=%d executions=%d execution_logs=%d sys_dicts=%d sys_items=%d\n",
		report.ReaderDataSources, report.WriterDataSources, report.Collections, report.ColumnMappings,
		report.PartitionBindings, report.SchemaChanges, report.Executions, report.ExecutionLogs,
		report.SysDicts, report.SysItems)
	fmt.Printf("  Preserved legacy_* tables: %d\n", len(report.LegacyTables))
	fmt.Printf("  Credentials: decrypted=%d undecrypted=%d (activeKeyFp=%s)\n",
		report.DecryptedSecrets, report.UndecryptedSecrets, report.ActiveKeyFP)
	for _, w := range report.Warnings {
		fmt.Printf("  WARN: %s\n", w)
	}
	return 0
}

func runServer() int {
	fs := flag.CommandLine
	var (
		showVersion          = fs.Bool("version", false, "print version information and exit")
		showVersionSh        = fs.Bool("v", false, "shorthand for --version")
		envFile              = fs.String("env-file", "", "path to static KEY=VALUE server env file (auto-discovers conf/server.env if omitted)")
		listenAddr           = fs.String("listen", ":8080", "HTTP listen address (e.g. :8080 or 127.0.0.1:8080; fallback: ADDAX_LISTEN)")
		dataDir              = fs.String("data-dir", "./data", "directory for SQLite database and server state (fallback: ADDAX_DATA_DIR)")
		dsn                  = fs.String("dsn", "", "database DSN: SQLite file path or postgres://... URL (overrides --data-dir; fallback: ADDAX_DSN)")
		workerToken          = fs.String("worker-token", "", "shared bearer token required for worker registration (fallback: ADDAX_WORKER_TOKEN)")
		localWorker          = fs.Bool("local-worker", true, "start built-in local worker inside addax-server (fallback: ADDAX_LOCAL_WORKER)")
		localWorkerID        = fs.String("local-worker-id", "local", "worker ID for built-in local worker (fallback: ADDAX_LOCAL_WORKER_ID)")
		localWorkerSlots     = fs.Int("local-worker-slots", 20, "max concurrent executions for built-in local worker (fallback: ADDAX_LOCAL_WORKER_SLOTS)")
		localWorkerLabels    = fs.String("local-worker-labels", "local=true,zone=default", "comma-separated labels for built-in local worker (fallback: ADDAX_LOCAL_WORKER_LABELS)")
		addaxBin             = fs.String("addax-bin", "", "path to addax binary used by built-in local worker (auto-discovered if omitted; fallback: ADDAX_BIN)")
		webDir               = fs.String("web-dir", "", "optional external directory serving frontend static files (overrides embedded UI; fallback: ADDAX_WEB_DIR)")
		authEnabled          = fs.Bool("auth", false, "enable JWT authentication and RBAC enforcement (fallback: ADDAX_AUTH_ENABLED=true)")
		jwtSecret            = fs.String("jwt-secret", "", "HS256 JWT signing secret (fallback: ADDAX_JWT_SECRET)")
		secretKey            = fs.String("secret-key", "", "AES-256-GCM key for datasource and alert channel secrets (fallback: ADDAX_SECRET_KEY)")
		prevSecretKey        = fs.String("previous-secret-key", "", "previous AES-256-GCM key for rotation (fallback: ADDAX_SECRET_KEY_PREVIOUS)")
		adminUser            = fs.String("admin-user", "admin", "initial admin username when --auth is enabled and users table is empty (fallback: ADDAX_ADMIN_USER)")
		adminPassword        = fs.String("admin-password", "", "initial admin password when --auth is enabled and users table is empty (fallback: ADDAX_ADMIN_PASSWORD, default admin123)")
		snapshotRetention    = fs.Int("snapshot-retention-count", scheduler.DefaultSnapshotRetentionCount, "number of most recent execution job snapshots kept per collection/job (fallback: ADDAX_SNAPSHOT_RETENTION_COUNT; <1 disables purge)")
		logRetentionDays     = fs.Int("log-retention-days", scheduler.DefaultLogRetentionDays, "number of days to retain raw execution logs (fallback: ADDAX_LOG_RETENTION_DAYS; <1 disables purge)")
		failureRetention     = fs.Int("failure-retention-days", scheduler.DefaultFailureRetentionDays, "number of days to retain failure facts (fallback: ADDAX_FAILURE_RETENTION_DAYS; <1 disables purge; min 30)")
		tradeCalendarURL     = fs.String("trade-calendar-url", "", "external trading calendar endpoint URL (fallback: ADDAX_TRADE_CALENDAR_URL)")
		tradeCalendarTimeout = fs.Int("trade-calendar-timeout-ms", int(api.DefaultTradeCalendarTimeout/time.Millisecond), "timeout in ms for external trading calendar sync (fallback: ADDAX_TRADE_CALENDAR_TIMEOUT_MS)")
	)
	flag.Parse()

	if *showVersion || *showVersionSh {
		fmt.Printf("Addax Server %s (commit=%s, built=%s, go=%s, %s/%s)\n",
			version, commit, buildDate, runtime.Version(), runtime.GOOS, runtime.GOARCH)
		return 0
	}

	logger := log.New(os.Stderr, "[addax-server] ", log.LstdFlags)

	env, err := loadEnvSource(*envFile, logger)
	if err != nil {
		logger.Printf("ERROR: %v", err)
		return 1
	}

	effectiveListen := env.resolveString(fs, "ADDAX_LISTEN", "listen", *listenAddr)
	effectiveDataDir := env.resolveString(fs, "ADDAX_DATA_DIR", "data-dir", *dataDir)
	dbPath := env.resolveString(fs, "ADDAX_DSN", "dsn", *dsn)
	if dbPath == "" {
		dbPath = filepath.Join(effectiveDataDir, "addax-server.db")
	}
	st, err := store.Open(dbPath)
	if err != nil {
		logger.Printf("ERROR: open store (%s): %v", redactDSN(dbPath), err)
		return 1
	}
	defer st.Close()

	effectiveToken := env.resolveString(fs, "ADDAX_WORKER_TOKEN", "worker-token", *workerToken)

	sched := scheduler.New(st, effectiveToken, logger)
	defer sched.Close()

	effectiveRetention := env.resolveInt(fs, "ADDAX_SNAPSHOT_RETENTION_COUNT", "snapshot-retention-count", *snapshotRetention, logger)
	sched.SetSnapshotRetentionCount(effectiveRetention)
	if effectiveRetention < 1 {
		logger.Printf("WARN: execution snapshot retention is %d; automatic snapshot purge is disabled", effectiveRetention)
	} else if effectiveRetention != scheduler.DefaultSnapshotRetentionCount {
		logger.Printf("INFO: execution snapshot retention set to %d per collection/job", effectiveRetention)
	}

	effectiveLogRetention := env.resolveInt(fs, "ADDAX_LOG_RETENTION_DAYS", "log-retention-days", *logRetentionDays, logger)
	sched.SetLogRetentionDays(effectiveLogRetention)
	if effectiveLogRetention < 1 {
		logger.Printf("WARN: execution log retention is %d; automatic log purge is disabled", effectiveLogRetention)
	} else if effectiveLogRetention != scheduler.DefaultLogRetentionDays {
		logger.Printf("INFO: execution log retention set to %d days", effectiveLogRetention)
	}

	effectiveFailureRetention := env.resolveInt(fs, "ADDAX_FAILURE_RETENTION_DAYS", "failure-retention-days", *failureRetention, logger)
	sched.SetFailureRetentionDays(effectiveFailureRetention)
	if effectiveFailureRetention < 1 {
		logger.Printf("WARN: failure fact retention is %d; automatic failure purge is disabled", effectiveFailureRetention)
	} else if effectiveFailureRetention < scheduler.MinFailureRetentionDays {
		logger.Printf("WARN: failure fact retention %d is below minimum %d days; automatic purge will clamp to %d days",
			effectiveFailureRetention, scheduler.MinFailureRetentionDays, scheduler.MinFailureRetentionDays)
	} else if effectiveFailureRetention != scheduler.DefaultFailureRetentionDays {
		logger.Printf("INFO: failure fact retention set to %d days", effectiveFailureRetention)
	}

	effectiveAuth := env.resolveBool(fs, "ADDAX_AUTH_ENABLED", "auth", *authEnabled, logger)
	effectiveJWT := env.resolveString(fs, "ADDAX_JWT_SECRET", "jwt-secret", *jwtSecret)
	effectiveSecret := env.resolveString(fs, "ADDAX_SECRET_KEY", "secret-key", *secretKey)
	effectivePrevSecret := env.resolveString(fs, "ADDAX_SECRET_KEY_PREVIOUS", "previous-secret-key", *prevSecretKey)

	secretBox := store.NewSecretBox(effectiveSecret, effectivePrevSecret)
	st.SetSecretBox(secretBox)
	if secretBox.Enabled() {
		logger.Printf("INFO: datasource credential encryption enabled (activeKeyFp=%s)", secretBox.ActiveKeyFingerprint())
	} else {
		logger.Printf("INFO: datasource credential encryption disabled (passthrough mode; set ADDAX_SECRET_KEY to enable)")
	}

	if effectiveAuth {
		bootUser := firstNonEmpty(env.resolveString(fs, "ADDAX_ADMIN_USER", "admin-user", *adminUser), "admin")
		bootPass := env.resolveString(fs, "ADDAX_ADMIN_PASSWORD", "admin-password", *adminPassword)
		usedDefaultPass := false
		if bootPass == "" {
			bootPass = "admin123"
			usedDefaultPass = true
		}
		created, err := api.BootstrapAdmin(context.Background(), st, bootUser, bootPass)
		if err != nil {
			logger.Printf("ERROR: bootstrap admin account: %v", err)
			return 1
		}
		if created {
			if usedDefaultPass {
				logger.Printf("WARN: bootstrapped default admin user %q with default password; mustChangePassword=true, change it on first login", bootUser)
			} else {
				logger.Printf("INFO: bootstrapped initial admin user %q", bootUser)
			}
		} else if !usedDefaultPass {
			logger.Printf("WARN: users table is already initialized; ignoring provided --admin-password / ADDAX_ADMIN_PASSWORD for %q", bootUser)
		}
	}

	effectiveTradeCalURL := env.resolveString(fs, "ADDAX_TRADE_CALENDAR_URL", "trade-calendar-url", *tradeCalendarURL)
	effectiveTradeCalTimeoutMs := env.resolveInt(fs, "ADDAX_TRADE_CALENDAR_TIMEOUT_MS", "trade-calendar-timeout-ms", *tradeCalendarTimeout, logger)
	if effectiveTradeCalTimeoutMs <= 0 {
		effectiveTradeCalTimeoutMs = int(api.DefaultTradeCalendarTimeout / time.Millisecond)
	}
	if effectiveTradeCalURL != "" {
		logger.Printf("INFO: external trade calendar URL configured: %s (timeout=%dms)", effectiveTradeCalURL, effectiveTradeCalTimeoutMs)
	}

	effectiveWebDir := env.resolveString(fs, "ADDAX_WEB_DIR", "web-dir", *webDir)
	effectiveLocalWorker := env.resolveBool(fs, "ADDAX_LOCAL_WORKER", "local-worker", *localWorker, logger)
	effectiveLocalWorkerID := env.resolveString(fs, "ADDAX_LOCAL_WORKER_ID", "local-worker-id", *localWorkerID)
	effectiveLocalWorkerSlots := env.resolveInt(fs, "ADDAX_LOCAL_WORKER_SLOTS", "local-worker-slots", *localWorkerSlots, logger)
	effectiveLocalWorkerLabels := env.resolveString(fs, "ADDAX_LOCAL_WORKER_LABELS", "local-worker-labels", *localWorkerLabels)
	effectiveAddaxBin := env.resolveString(fs, "ADDAX_BIN", "addax-bin", *addaxBin)

	handler := api.NewServer(st, sched, api.Options{
		Version:              version,
		WebDir:               effectiveWebDir,
		EmbeddedFS:           web.StaticFS,
		AuthEnabled:          effectiveAuth,
		JWTSecret:            effectiveJWT,
		SecretKey:            effectiveSecret,
		PreviousSecretKey:    effectivePrevSecret,
		TradeCalendarURL:     effectiveTradeCalURL,
		TradeCalendarTimeout: time.Duration(effectiveTradeCalTimeoutMs) * time.Millisecond,
		Logger:               logger,
	})

	ln, err := net.Listen("tcp", effectiveListen)
	if err != nil {
		logger.Printf("ERROR: listen %s: %v", effectiveListen, err)
		return 1
	}

	httpSrv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 15 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	sched.StartCron(ctx)
	handler.StartBackground(ctx)

	if effectiveLocalWorker {
		resolvedBin := resolveAddaxBinary(effectiveAddaxBin)
		if resolvedBin == "" {
			logger.Printf("WARN: addax binary not found next to addax-server or in PATH; local worker can run metadata inspection but job execution requires --addax-bin or a remote `addax worker`")
		} else {
			logger.Printf("local worker enabled: id=%s slots=%d addaxBin=%s", effectiveLocalWorkerID, effectiveLocalWorkerSlots, resolvedBin)
		}

		localURL := buildLocalWSURL(ln.Addr())
		agent, err := worker.NewAgent(worker.Config{
			ServerURL: localURL,
			Token:     effectiveToken,
			WorkerID:  effectiveLocalWorkerID,
			Labels:    workerproto.ParseLabels(effectiveLocalWorkerLabels),
			MaxSlots:  effectiveLocalWorkerSlots,
			AddaxBin:  resolvedBin,
			WorkDir:   filepath.Join(effectiveDataDir, "local-worker"),
			Version:   version,
			Logger:    log.New(os.Stderr, "[local-worker] ", log.LstdFlags),
		})
		if err != nil {
			logger.Printf("WARN: failed to initialize local worker: %v", err)
		} else {
			go func() {
				_ = agent.Run(ctx)
			}()
		}
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Printf("listening on %s (db=%s)", ln.Addr().String(), redactDSN(dbPath))
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Printf("shutting down addax-server (remote worker jobs remain unaffected)...")
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
		return 0
	case err := <-errCh:
		if err != nil {
			logger.Printf("ERROR: http server: %v", err)
			return 1
		}
		return 0
	}
}

func resolveAddaxBinary(explicit string) string {
	if explicit != "" {
		return explicit
	}
	binName := "addax"
	if runtime.GOOS == "windows" {
		binName = "addax.exe"
	}
	if exe, err := os.Executable(); err == nil {
		sibling := filepath.Join(filepath.Dir(exe), binName)
		if st, err := os.Stat(sibling); err == nil && !st.IsDir() {
			return sibling
		}
	}
	if found, err := exec.LookPath(binName); err == nil {
		return found
	}
	return ""
}

func buildLocalWSURL(addr net.Addr) string {
	tcpAddr, ok := addr.(*net.TCPAddr)
	if !ok {
		return "ws://" + addr.String() + "/ws/worker"
	}
	host := "127.0.0.1"
	if tcpAddr.IP != nil && !tcpAddr.IP.IsUnspecified() {
		host = tcpAddr.IP.String()
	}
	return fmt.Sprintf("ws://%s/ws/worker", net.JoinHostPort(host, fmt.Sprintf("%d", tcpAddr.Port)))
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
