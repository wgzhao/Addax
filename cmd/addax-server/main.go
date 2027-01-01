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
	"strconv"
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
		dataDir           = fs.String("data-dir", "./data", "directory for SQLite database and server state")
		dsn               = fs.String("dsn", "", "database DSN: SQLite file path or postgres://... URL (overrides --data-dir)")
		secretKey         = fs.String("secret-key", "", "new active AES-256-GCM key (fallback: ADDAX_SECRET_KEY)")
		previousSecretKey = fs.String("previous-secret-key", "", "previous AES-256-GCM key used to decrypt existing enc:v2 values (fallback: ADDAX_SECRET_KEY_PREVIOUS)")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}

	logger := log.New(os.Stderr, "[rotate-secrets] ", log.LstdFlags)
	activeKey := firstNonEmpty(*secretKey, os.Getenv("ADDAX_SECRET_KEY"))
	prevKey := firstNonEmpty(*previousSecretKey, os.Getenv("ADDAX_SECRET_KEY_PREVIOUS"))
	if activeKey == "" {
		logger.Printf("ERROR: --secret-key or ADDAX_SECRET_KEY is required")
		return 1
	}

	dbPath := strings.TrimSpace(*dsn)
	if dbPath == "" {
		dbPath = filepath.Join(*dataDir, "addax-server.db")
	}
	st, err := store.Open(dbPath)
	if err != nil {
		logger.Printf("ERROR: open store: %v", err)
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
		sourcePG          = fs.String("source-pg", "", "source addax-admin PostgreSQL DSN (fallback: DB_HOST/DB_PORT/DB_NAME/DB_USERNAME/DB_PASSWORD or PG* env)")
		targetDSN         = fs.String("target-dsn", "./data/addax-server.db", "target addax-server DSN (SQLite path or postgres://... URL)")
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
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	report, err := store.MigrateFromAdmin(ctx, store.AdminMigrateOptions{
		SourcePG:          *sourcePG,
		TargetDSN:         *targetDSN,
		SecretKey:         *secretKey,
		PreviousSecretKey: *previousSecretKey,
		AlertSecretKey:    *alertSecretKey,
		JWTSecret:         *jwtSecret,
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

	fmt.Printf("Migration complete in %d ms -> %s\n", report.DurationMs, *targetDSN)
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
	var (
		showVersion          = flag.Bool("version", false, "print version information and exit")
		showVersionSh        = flag.Bool("v", false, "shorthand for --version")
		listenAddr           = flag.String("listen", ":8080", "HTTP listen address (e.g. :8080 or 127.0.0.1:8080)")
		dataDir              = flag.String("data-dir", "./data", "directory for SQLite database and server state")
		dsn                  = flag.String("dsn", "", "database DSN: SQLite file path or postgres://... URL (overrides --data-dir)")
		workerToken          = flag.String("worker-token", "", "shared bearer token required for worker registration (fallback: ADDAX_WORKER_TOKEN)")
		localWorker          = flag.Bool("local-worker", true, "start built-in local worker inside addax-server")
		localWorkerID        = flag.String("local-worker-id", "local", "worker ID for built-in local worker")
		localWorkerSlots     = flag.Int("local-worker-slots", 20, "max concurrent executions for built-in local worker")
		localWorkerLabels    = flag.String("local-worker-labels", "local=true,zone=default", "comma-separated labels for built-in local worker")
		addaxBin             = flag.String("addax-bin", "", "path to addax binary used by built-in local worker (auto-discovered if omitted)")
		webDir               = flag.String("web-dir", "", "optional external directory serving frontend static files (overrides embedded UI)")
		authEnabled          = flag.Bool("auth", false, "enable JWT authentication and RBAC enforcement (fallback: ADDAX_AUTH_ENABLED=true)")
		jwtSecret            = flag.String("jwt-secret", "", "HS256 JWT signing secret (fallback: ADDAX_JWT_SECRET)")
		secretKey            = flag.String("secret-key", "", "AES-256-GCM key for alert channel secrets (fallback: ADDAX_SECRET_KEY)")
		prevSecretKey        = flag.String("previous-secret-key", "", "previous AES-256-GCM key for rotation (fallback: ADDAX_SECRET_KEY_PREVIOUS)")
		adminUser            = flag.String("admin-user", "admin", "initial admin username when --auth is enabled and users table is empty (fallback: ADDAX_ADMIN_USER)")
		adminPassword        = flag.String("admin-password", "", "initial admin password when --auth is enabled and users table is empty (fallback: ADDAX_ADMIN_PASSWORD, default admin123)")
		snapshotRetention    = flag.Int("snapshot-retention-count", scheduler.DefaultSnapshotRetentionCount, "number of most recent execution job snapshots kept per collection/job (fallback: ADDAX_SNAPSHOT_RETENTION_COUNT; <1 disables purge)")
		logRetentionDays     = flag.Int("log-retention-days", scheduler.DefaultLogRetentionDays, "number of days to retain raw execution logs (fallback: ADDAX_LOG_RETENTION_DAYS; <1 disables purge)")
		failureRetention     = flag.Int("failure-retention-days", scheduler.DefaultFailureRetentionDays, "number of days to retain failure facts (fallback: ADDAX_FAILURE_RETENTION_DAYS; <1 disables purge; min 30)")
		tradeCalendarURL     = flag.String("trade-calendar-url", "", "external trading calendar endpoint URL (fallback: ADDAX_TRADE_CALENDAR_URL)")
		tradeCalendarTimeout = flag.Int("trade-calendar-timeout-ms", int(api.DefaultTradeCalendarTimeout/time.Millisecond), "timeout in ms for external trading calendar sync (fallback: ADDAX_TRADE_CALENDAR_TIMEOUT_MS)")
	)
	flag.Parse()

	if *showVersion || *showVersionSh {
		fmt.Printf("Addax Server %s (commit=%s, built=%s, go=%s, %s/%s)\n",
			version, commit, buildDate, runtime.Version(), runtime.GOOS, runtime.GOARCH)
		return 0
	}

	logger := log.New(os.Stderr, "[addax-server] ", log.LstdFlags)

	dbPath := strings.TrimSpace(*dsn)
	if dbPath == "" {
		dbPath = filepath.Join(*dataDir, "addax-server.db")
	}
	st, err := store.Open(dbPath)
	if err != nil {
		logger.Printf("ERROR: open store: %v", err)
		return 1
	}
	defer st.Close()

	effectiveToken := strings.TrimSpace(*workerToken)
	if effectiveToken == "" {
		effectiveToken = strings.TrimSpace(os.Getenv("ADDAX_WORKER_TOKEN"))
	}

	sched := scheduler.New(st, effectiveToken, logger)
	defer sched.Close()

	effectiveRetention := *snapshotRetention
	if rawRet := strings.TrimSpace(os.Getenv("ADDAX_SNAPSHOT_RETENTION_COUNT")); rawRet != "" && !flagWasSet("snapshot-retention-count") {
		if parsed, err := strconv.Atoi(rawRet); err == nil {
			effectiveRetention = parsed
		} else {
			logger.Printf("WARN: invalid ADDAX_SNAPSHOT_RETENTION_COUNT=%q, using default %d", rawRet, effectiveRetention)
		}
	}
	sched.SetSnapshotRetentionCount(effectiveRetention)
	if effectiveRetention < 1 {
		logger.Printf("WARN: execution snapshot retention is %d; automatic snapshot purge is disabled", effectiveRetention)
	} else if effectiveRetention != scheduler.DefaultSnapshotRetentionCount {
		logger.Printf("INFO: execution snapshot retention set to %d per collection/job", effectiveRetention)
	}

	effectiveLogRetention := resolveIntSetting("ADDAX_LOG_RETENTION_DAYS", "log-retention-days", *logRetentionDays, logger)
	sched.SetLogRetentionDays(effectiveLogRetention)
	if effectiveLogRetention < 1 {
		logger.Printf("WARN: execution log retention is %d; automatic log purge is disabled", effectiveLogRetention)
	} else if effectiveLogRetention != scheduler.DefaultLogRetentionDays {
		logger.Printf("INFO: execution log retention set to %d days", effectiveLogRetention)
	}

	effectiveFailureRetention := resolveIntSetting("ADDAX_FAILURE_RETENTION_DAYS", "failure-retention-days", *failureRetention, logger)
	sched.SetFailureRetentionDays(effectiveFailureRetention)
	if effectiveFailureRetention < 1 {
		logger.Printf("WARN: failure fact retention is %d; automatic failure purge is disabled", effectiveFailureRetention)
	} else if effectiveFailureRetention < scheduler.MinFailureRetentionDays {
		logger.Printf("WARN: failure fact retention %d is below minimum %d days; automatic purge will clamp to %d days",
			effectiveFailureRetention, scheduler.MinFailureRetentionDays, scheduler.MinFailureRetentionDays)
	} else if effectiveFailureRetention != scheduler.DefaultFailureRetentionDays {
		logger.Printf("INFO: failure fact retention set to %d days", effectiveFailureRetention)
	}

	effectiveAuth := *authEnabled || strings.EqualFold(strings.TrimSpace(os.Getenv("ADDAX_AUTH_ENABLED")), "true")
	effectiveJWT := firstNonEmpty(*jwtSecret, os.Getenv("ADDAX_JWT_SECRET"))
	effectiveSecret := firstNonEmpty(*secretKey, os.Getenv("ADDAX_SECRET_KEY"))
	effectivePrevSecret := firstNonEmpty(*prevSecretKey, os.Getenv("ADDAX_SECRET_KEY_PREVIOUS"))

	secretBox := store.NewSecretBox(effectiveSecret, effectivePrevSecret)
	st.SetSecretBox(secretBox)
	if secretBox.Enabled() {
		logger.Printf("INFO: datasource credential encryption enabled (activeKeyFp=%s)", secretBox.ActiveKeyFingerprint())
	} else {
		logger.Printf("INFO: datasource credential encryption disabled (passthrough mode; set ADDAX_SECRET_KEY to enable)")
	}

	if effectiveAuth {
		bootUser := firstNonEmpty(*adminUser, os.Getenv("ADDAX_ADMIN_USER"), "admin")
		bootPass := firstNonEmpty(*adminPassword, os.Getenv("ADDAX_ADMIN_PASSWORD"))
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

	effectiveTradeCalURL := firstNonEmpty(*tradeCalendarURL, os.Getenv("ADDAX_TRADE_CALENDAR_URL"))
	effectiveTradeCalTimeoutMs := resolveIntSetting("ADDAX_TRADE_CALENDAR_TIMEOUT_MS", "trade-calendar-timeout-ms", *tradeCalendarTimeout, logger)
	if effectiveTradeCalTimeoutMs <= 0 {
		effectiveTradeCalTimeoutMs = int(api.DefaultTradeCalendarTimeout / time.Millisecond)
	}
	if effectiveTradeCalURL != "" {
		logger.Printf("INFO: external trade calendar URL configured: %s (timeout=%dms)", effectiveTradeCalURL, effectiveTradeCalTimeoutMs)
	}

	handler := api.NewServer(st, sched, api.Options{
		Version:              version,
		WebDir:               strings.TrimSpace(*webDir),
		EmbeddedFS:           web.StaticFS,
		AuthEnabled:          effectiveAuth,
		JWTSecret:            effectiveJWT,
		SecretKey:            effectiveSecret,
		PreviousSecretKey:    effectivePrevSecret,
		TradeCalendarURL:     effectiveTradeCalURL,
		TradeCalendarTimeout: time.Duration(effectiveTradeCalTimeoutMs) * time.Millisecond,
		Logger:               logger,
	})

	ln, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		logger.Printf("ERROR: listen %s: %v", *listenAddr, err)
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

	if *localWorker {
		resolvedBin := resolveAddaxBinary(strings.TrimSpace(*addaxBin))
		if resolvedBin == "" {
			logger.Printf("WARN: addax binary not found next to addax-server or in PATH; local worker can run metadata inspection but job execution requires --addax-bin or a remote `addax worker`")
		} else {
			logger.Printf("local worker enabled: id=%s slots=%d addaxBin=%s", *localWorkerID, *localWorkerSlots, resolvedBin)
		}

		localURL := buildLocalWSURL(ln.Addr())
		agent, err := worker.NewAgent(worker.Config{
			ServerURL: localURL,
			Token:     effectiveToken,
			WorkerID:  strings.TrimSpace(*localWorkerID),
			Labels:    workerproto.ParseLabels(*localWorkerLabels),
			MaxSlots:  *localWorkerSlots,
			AddaxBin:  resolvedBin,
			WorkDir:   filepath.Join(*dataDir, "local-worker"),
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
		logger.Printf("listening on %s (db=%s)", ln.Addr().String(), dbPath)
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

func flagWasSet(name string) bool {
	found := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == name {
			found = true
		}
	})
	return found
}

func resolveIntSetting(envKey, flagName string, defaultVal int, logger *log.Logger) int {
	if raw := strings.TrimSpace(os.Getenv(envKey)); raw != "" && !flagWasSet(flagName) {
		if parsed, err := strconv.Atoi(raw); err == nil {
			return parsed
		} else {
			logger.Printf("WARN: invalid %s=%q, using default %d", envKey, raw, defaultVal)
		}
	}
	return defaultVal
}
