package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

// AdminMigrateOptions configures the one-time full migration from a Java
// addax-admin PostgreSQL database into an addax-server Store (SQLite or PG).
type AdminMigrateOptions struct {
	SourcePG          string
	TargetDSN         string
	SecretKey         string
	PreviousSecretKey string
	AlertSecretKey    string
	JWTSecret         string
	BatchSize         int
	DryRun            bool
	SkipBackups       bool // default true: skip *_bak_* tables unless false
	Logger            *log.Logger
}

// AdminMigrateReport summarizes all native and legacy tables migrated from
// addax-admin.
type AdminMigrateReport struct {
	DryRun             bool             `json:"dryRun"`
	SourceTables       map[string]int64 `json:"sourceTables"`
	ReaderDataSources  int64            `json:"readerDataSources"`
	WriterDataSources  int64            `json:"writerDataSources"`
	Collections        int64            `json:"collections"`
	ColumnMappings     int64            `json:"columnMappings"`
	PartitionBindings  int64            `json:"partitionBindings"`
	SchemaChanges      int64            `json:"schemaChanges"`
	Executions         int64            `json:"executions"`
	ExecutionLogs      int64            `json:"executionLogs"`
	SysDicts           int64            `json:"sysDicts"`
	SysItems           int64            `json:"sysItems"`
	LegacyTables       map[string]int64 `json:"legacyTables"`
	DecryptedSecrets   int              `json:"decryptedSecrets"`
	UndecryptedSecrets int              `json:"undecryptedSecrets"`
	ActiveKeyFP        string           `json:"activeKeyFp,omitempty"`
	Warnings           []string         `json:"warnings,omitempty"`
	DurationMs         int64            `json:"durationMs"`
}

// BuildAdminSourcePGDSN resolves a PostgreSQL DSN from an explicit value or
// standard DB_HOST/DB_PORT/DB_NAME/DB_USERNAME/DB_PASSWORD / PG* environment
// variables, safely URL-encoding passwords containing special characters.
func BuildAdminSourcePGDSN(explicit string) (string, error) {
	s := strings.TrimSpace(explicit)
	if s != "" {
		return s, nil
	}
	host := firstNonEmpty(os.Getenv("DB_HOST"), os.Getenv("PGHOST"))
	port := firstNonEmpty(os.Getenv("DB_PORT"), os.Getenv("PGPORT"), "5432")
	dbName := firstNonEmpty(os.Getenv("DB_NAME"), os.Getenv("PGDATABASE"))
	user := firstNonEmpty(os.Getenv("DB_USERNAME"), os.Getenv("PGUSER"))
	pass := firstNonEmpty(os.Getenv("DB_PASSWORD"), os.Getenv("PGPASSWORD"))
	if host == "" || dbName == "" || user == "" {
		return "", fmt.Errorf("source PostgreSQL DSN is required (--source-pg or DB_HOST/DB_NAME/DB_USERNAME/DB_PASSWORD)")
	}
	u := &url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(user, pass),
		Host:     host + ":" + port,
		Path:     "/" + dbName,
		RawQuery: "sslmode=disable",
	}
	return u.String(), nil
}

// MigrateFromAdmin connects read-only to an addax-admin PostgreSQL database and
// migrates ALL tables (both native addax-server domain tables and full-fidelity
// legacy_<table> preservation tables, streamed in batches) into TargetDSN.
func MigrateFromAdmin(ctx context.Context, opts AdminMigrateOptions) (*AdminMigrateReport, error) {
	srcDSN, err := BuildAdminSourcePGDSN(opts.SourcePG)
	if err != nil {
		return nil, err
	}
	srcDB, err := sql.Open("pgx", srcDSN)
	if err != nil {
		return nil, fmt.Errorf("open source postgres: %w", err)
	}
	defer srcDB.Close()
	if err := srcDB.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("ping source postgres: %w", err)
	}

	var targetStore *sqlStore
	if !opts.DryRun {
		if strings.TrimSpace(opts.TargetDSN) == "" {
			return nil, fmt.Errorf("target DSN is required")
		}
		st, err := Open(opts.TargetDSN)
		if err != nil {
			return nil, fmt.Errorf("open target store: %w", err)
		}
		defer st.Close()
		switch s := st.(type) {
		case *SQLiteStore:
			targetStore = s.sqlStore
		case *PostgresStore:
			targetStore = s.sqlStore
		case *sqlStore:
			targetStore = s
		default:
			return nil, fmt.Errorf("unexpected store implementation %T", st)
		}
	}

	return migrateFromAdminDB(ctx, srcDB, "postgres", targetStore, opts)
}

func migrateFromAdminDB(
	ctx context.Context,
	srcDB *sql.DB,
	srcDialect string,
	dst *sqlStore,
	opts AdminMigrateOptions,
) (*AdminMigrateReport, error) {
	started := time.Now()
	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}
	logger := opts.Logger
	if logger == nil {
		logger = log.New(os.Stderr, "[migrate-from-admin] ", log.LstdFlags)
	}

	cipher := NewAdminSecretCipher(
		firstNonEmpty(opts.SecretKey, os.Getenv("ADDAX_SECRET_KEY")),
		firstNonEmpty(opts.PreviousSecretKey, os.Getenv("ADDAX_SECRET_KEY_PREVIOUS")),
		firstNonEmpty(opts.AlertSecretKey, os.Getenv("ALERT_SECRET_KEY")),
		firstNonEmpty(opts.JWTSecret, os.Getenv("JWT_SECRET")),
	)

	report := &AdminMigrateReport{
		DryRun:       opts.DryRun,
		SourceTables: make(map[string]int64),
		LegacyTables: make(map[string]int64),
		ActiveKeyFP:  cipher.ActiveKeyFingerprint(),
	}

	tables, err := discoverSourceTables(ctx, srcDB, srcDialect)
	if err != nil {
		return nil, fmt.Errorf("discover source tables: %w", err)
	}

	hasTable := make(map[string]bool, len(tables))
	for _, tbl := range tables {
		if opts.SkipBackups && isBackupTableName(tbl) {
			continue
		}
		var cnt int64
		if err := srcDB.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s`, quoteMigIdent(tbl))).Scan(&cnt); err != nil {
			report.Warnings = append(report.Warnings, fmt.Sprintf("count %s: %v", tbl, err))
			continue
		}
		report.SourceTables[tbl] = cnt
		hasTable[tbl] = true
	}

	if opts.DryRun {
		report.DurationMs = time.Since(started).Milliseconds()
		return report, nil
	}

	nowMs := time.Now().UnixMilli()

	dst.SetSecretBox(NewSecretBox(opts.SecretKey, opts.PreviousSecretKey))

	// --- Layer A: Native addax-server domain tables ---

	if hasTable["etl_source"] {
		n, err := migrateSources(ctx, srcDB, dst, cipher, report, nowMs)
		if err != nil {
			return report, fmt.Errorf("migrate etl_source: %w", err)
		}
		report.ReaderDataSources = n
		logger.Printf("migrated etl_source -> datasources (reader): %d", n)
	}

	if hasTable["etl_target"] {
		n, err := migrateTargets(ctx, srcDB, dst, cipher, report, nowMs)
		if err != nil {
			return report, fmt.Errorf("migrate etl_target: %w", err)
		}
		report.WriterDataSources = n
		logger.Printf("migrated etl_target -> datasources (writer): %d", n)
	}

	tidToCol := make(map[int64]string)
	tidToName := make(map[int64]string)
	if hasTable["etl_table"] {
		nCol, nPart, err := migrateTablesAndPartitions(ctx, srcDB, dst, tidToCol, tidToName, nowMs)
		if err != nil {
			return report, fmt.Errorf("migrate etl_table: %w", err)
		}
		report.Collections = nCol
		report.PartitionBindings = nPart
		logger.Printf("migrated etl_table -> collections=%d, partition_bindings=%d", nCol, nPart)
	}

	if hasTable["etl_column_mapping"] || hasTable["etl_column"] {
		n, err := migrateColumnMappings(ctx, srcDB, dst, hasTable["etl_column_mapping"], hasTable["etl_column"], tidToCol, nowMs)
		if err != nil {
			return report, fmt.Errorf("migrate column_mappings: %w", err)
		}
		report.ColumnMappings = n
		logger.Printf("migrated column_mappings: %d", n)
	}

	if hasTable["schema_change_log"] {
		n, err := migrateSchemaChanges(ctx, srcDB, dst, tidToCol, nowMs)
		if err != nil {
			return report, fmt.Errorf("migrate schema_change_log: %w", err)
		}
		report.SchemaChanges = n
		logger.Printf("migrated schema_change_log -> schema_changes: %d", n)
	}

	if hasTable["etl_execution"] || hasTable["etl_statistic"] {
		n, err := migrateExecutions(ctx, srcDB, dst, hasTable["etl_execution"], hasTable["etl_statistic"], tidToCol, tidToName, batchSize, nowMs)
		if err != nil {
			return report, fmt.Errorf("migrate executions: %w", err)
		}
		report.Executions = n
		logger.Printf("migrated etl_execution/etl_statistic -> executions: %d", n)
	}

	if hasTable["addax_log"] {
		nLogs, nStubs, err := migrateAddaxLogs(ctx, srcDB, dst, tidToCol, tidToName, batchSize, nowMs)
		if err != nil {
			return report, fmt.Errorf("migrate addax_log: %w", err)
		}
		report.ExecutionLogs = nLogs
		report.Executions += nStubs
		logger.Printf("migrated addax_log -> execution_logs=%d (historical stubs=%d)", nLogs, nStubs)
	}

	if hasTable["sys_dict"] {
		n, err := migrateSysDicts(ctx, srcDB, dst, nowMs)
		if err != nil {
			return report, fmt.Errorf("migrate sys_dict: %w", err)
		}
		report.SysDicts = n
		logger.Printf("migrated sys_dict -> sys_dicts: %d", n)
	}

	if hasTable["sys_item"] {
		n, err := migrateSysItems(ctx, srcDB, dst, nowMs)
		if err != nil {
			return report, fmt.Errorf("migrate sys_item: %w", err)
		}
		report.SysItems = n
		logger.Printf("migrated sys_item -> sys_items: %d", n)
	}

	// --- Layer B: Full-fidelity batched copy of ALL remaining tables ---
	// Tables fully captured in native domain tables with 1:1 fidelity do not
	// need duplication; every other table (including etl_statistic, etl_jour,
	// etl_failure, etl_job, etl_reconcile, alert_*, audit_event, users,
	// authorities, risk_log, etc.) is copied in full to legacy_<table_name> so
	// zero rows or columns are left behind.
	nativeOnly := map[string]bool{
		"etl_source":         true,
		"etl_target":         true,
		"etl_table":          true,
		"etl_column":         true,
		"etl_column_mapping": true,
		"schema_change_log":  true,
		"etl_execution":      true,
		"addax_log":          true,
		"sys_dict":           true,
		"sys_item":           true,
	}

	var legacyNames []string
	for tbl := range hasTable {
		if nativeOnly[tbl] {
			continue
		}
		legacyNames = append(legacyNames, tbl)
	}
	sort.Strings(legacyNames)

	for _, tbl := range legacyNames {
		n, err := copyTableToLegacy(ctx, srcDB, srcDialect, dst, tbl, cipher, report, batchSize)
		if err != nil {
			return report, fmt.Errorf("copy legacy table %s: %w", tbl, err)
		}
		report.LegacyTables[tbl] = n
		logger.Printf("migrated %s -> legacy_%s: %d rows", tbl, tbl, n)
	}

	report.DurationMs = time.Since(started).Milliseconds()
	return report, nil
}

// --- Native Table Migrators ---

func migrateSysDicts(ctx context.Context, srcDB *sql.DB, dst *sqlStore, nowMs int64) (int64, error) {
	rows, err := srcDB.QueryContext(ctx, `SELECT * FROM sys_dict ORDER BY code`)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	var count int64
	for rows.Next() {
		m, err := scanRowMap(rows)
		if err != nil {
			return count, err
		}
		d := &SysDict{
			Code:      int(asInt64(m["code"])),
			Name:      asString(m["name"]),
			Remark:    asString(m["remark"]),
			UpdatedAt: nowMs,
		}
		if err := dst.UpsertSysDict(ctx, d); err != nil {
			return count, err
		}
		count++
	}
	return count, rows.Err()
}

func migrateSysItems(ctx context.Context, srcDB *sql.DB, dst *sqlStore, nowMs int64) (int64, error) {
	rows, err := srcDB.QueryContext(ctx, `SELECT * FROM sys_item ORDER BY dict_code, item_key`)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	var count int64
	var typeMapItems []SysItem
	for rows.Next() {
		m, err := scanRowMap(rows)
		if err != nil {
			return count, err
		}
		itemKey := strings.TrimSpace(asString(m["item_key"]))
		if itemKey == "" {
			continue
		}
		it := SysItem{
			DictCode:  int(asInt64(m["dict_code"])),
			ItemKey:   itemKey,
			ItemValue: asString(m["item_value"]),
			Remark:    asString(m["remark"]),
			UpdatedAt: nowMs,
		}
		if it.DictCode == DictCodeHiveTypeMap {
			typeMapItems = append(typeMapItems, it)
			continue
		}
		if err := dst.UpsertSysItem(ctx, &it); err != nil {
			return count, err
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return count, err
	}
	// Replace dict 2011 atomically when the source carries its own mapping set so
	// mappings deliberately deleted in addax-admin are not resurrected by defaults.
	if len(typeMapItems) > 0 {
		if err := dst.replaceSysItemsForDict(ctx, DictCodeHiveTypeMap, typeMapItems); err != nil {
			return count, err
		}
		count += int64(len(typeMapItems))
	}
	return count, nil
}

func migrateSources(ctx context.Context, srcDB *sql.DB, dst *sqlStore, cipher *AdminSecretCipher, report *AdminMigrateReport, nowMs int64) (int64, error) {
	rows, err := srcDB.QueryContext(ctx, `SELECT * FROM etl_source ORDER BY id`)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	var count int64
	for rows.Next() {
		m, err := scanRowMap(rows)
		if err != nil {
			return count, err
		}
		id := asInt64(m["id"])
		dsID := fmt.Sprintf("ds-src-%d", id)
		plugin := mapAdminReaderPlugin(asString(m["db_type"]))

		cfg := map[string]any{}
		if cc := strings.TrimSpace(asString(m["connect_config"])); cc != "" {
			if decBytes, n, err := cipher.DecryptJSON([]byte(cc)); err == nil {
				report.DecryptedSecrets += n
				_ = json.Unmarshal(decBytes, &cfg)
			} else {
				report.UndecryptedSecrets++
				report.Warnings = append(report.Warnings, fmt.Sprintf("etl_source %d connect_config: %v", id, err))
				_ = json.Unmarshal([]byte(cc), &cfg)
			}
		}

		rawPass := asString(m["pass"])
		if rawPass != "" {
			plain, dec, err := cipher.Decrypt(rawPass)
			if err != nil {
				report.UndecryptedSecrets++
				report.Warnings = append(report.Warnings, fmt.Sprintf("etl_source %d (%s) pass: %v", id, asString(m["name"]), err))
				plain = rawPass
			} else if dec {
				report.DecryptedSecrets++
			}
			rawPass = plain
		}

		jdbcURL := strings.TrimSpace(asString(m["url"]))
		user := asString(m["username"])
		if isAdminRDBMSReader(plugin) {
			if jdbcURL != "" {
				cfg["connection"] = []map[string]any{{"jdbcUrl": []string{jdbcURL}}}
			}
			if user != "" {
				cfg["username"] = user
			}
			if rawPass != "" {
				cfg["password"] = rawPass
			}
		} else {
			if user != "" && cfg["username"] == nil {
				cfg["username"] = user
			}
			if rawPass != "" && cfg["password"] == nil {
				cfg["password"] = rawPass
			}
			if jdbcURL != "" && cfg["url"] == nil {
				cfg["url"] = jdbcURL
			}
		}

		cfgBytes, _ := json.Marshal(cfg)
		ds := &DataSource{
			ID:             dsID,
			Name:           asString(m["name"]),
			Plugin:         plugin,
			Kind:           "reader",
			Config:         json.RawMessage(cfgBytes),
			Description:    asString(m["remark"]),
			Enabled:        asBool(m["enabled"], true),
			ScheduleCron:   formatAdminHHMM(asString(m["start_at"])),
			Calendar:       strings.TrimSpace(asString(m["calendar"])),
			MaxConcurrency: int(asInt64(m["max_concurrency"])),
			CreatedAt:      nowMs,
			UpdatedAt:      nowMs,
		}
		if err := upsertDataSource(ctx, dst, ds); err != nil {
			return count, err
		}
		count++
	}
	return count, rows.Err()
}

func migrateTargets(ctx context.Context, srcDB *sql.DB, dst *sqlStore, cipher *AdminSecretCipher, report *AdminMigrateReport, nowMs int64) (int64, error) {
	rows, err := srcDB.QueryContext(ctx, `SELECT * FROM etl_target ORDER BY id`)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	var count int64
	for rows.Next() {
		m, err := scanRowMap(rows)
		if err != nil {
			return count, err
		}
		id := asInt64(m["id"])
		dsID := fmt.Sprintf("ds-tgt-%d", id)
		plugin, family := mapAdminWriterPluginAndFamily(asString(m["target_type"]))

		cfg := map[string]any{}
		if cc := strings.TrimSpace(asString(m["connect_config"])); cc != "" {
			if decBytes, n, err := cipher.DecryptJSON([]byte(cc)); err == nil {
				report.DecryptedSecrets += n
				_ = json.Unmarshal(decBytes, &cfg)
			} else {
				report.UndecryptedSecrets++
				report.Warnings = append(report.Warnings, fmt.Sprintf("etl_target %d (%s) connect_config: %v", id, asString(m["name"]), err))
				_ = json.Unmarshal([]byte(cc), &cfg)
			}
		}
		if family == TargetFamilyRDBMS {
			if u, ok := cfg["url"].(string); ok && strings.TrimSpace(u) != "" && cfg["connection"] == nil {
				cfg["connection"] = []map[string]any{{"jdbcUrl": u}}
			}
		}
		cfgBytes, _ := json.Marshal(cfg)
		ds := &DataSource{
			ID:           dsID,
			Name:         asString(m["name"]),
			Plugin:       plugin,
			Kind:         "writer",
			Config:       json.RawMessage(cfgBytes),
			Description:  asString(m["remark"]),
			Enabled:      asBool(m["enabled"], true),
			IsDefault:    asBool(m["is_default"], false),
			TargetFamily: family,
			CreatedAt:    nowMs,
			UpdatedAt:    nowMs,
		}
		if err := upsertDataSource(ctx, dst, ds); err != nil {
			return count, err
		}
		count++
	}
	return count, rows.Err()
}

func migrateTablesAndPartitions(
	ctx context.Context,
	srcDB *sql.DB,
	dst *sqlStore,
	tidToCol map[int64]string,
	tidToName map[int64]string,
	nowMs int64,
) (int64, int64, error) {
	rows, err := srcDB.QueryContext(ctx, `SELECT * FROM etl_table ORDER BY id`)
	if err != nil {
		return 0, 0, err
	}
	defer rows.Close()

	var colCount, partCount int64
	for rows.Next() {
		m, err := scanRowMap(rows)
		if err != nil {
			return colCount, partCount, err
		}
		tid := asInt64(m["id"])
		colID := fmt.Sprintf("col-tbl-%d", tid)
		srcSchema := strings.TrimSpace(asString(m["source_db"]))
		srcTable := strings.TrimSpace(asString(m["source_table"]))
		name := srcTable
		if srcSchema != "" {
			name = srcSchema + "." + srcTable
		}
		tidToCol[tid] = colID
		tidToName[tid] = name

		targetID := ""
		if t := asInt64(m["target_id"]); t > 0 {
			targetID = fmt.Sprintf("ds-tgt-%d", t)
		}
		status := strings.ToUpper(strings.TrimSpace(asString(m["status"])))
		paused := status == "X" || status == "P" || status == "PAUSED"
		colStatus := CollectionStatusNotCollected
		if !paused {
			switch status {
			case CollectionStatusNotCollected, CollectionStatusWaiting, CollectionStatusRunning,
				CollectionStatusCollected, CollectionStatusFailed, CollectionStatusWaitSchema:
				colStatus = status
			}
		}
		maxRetries := DefaultMaxRetries
		retryCount := maxRetries
		if rawRetry, exists := m["retry_cnt"]; exists && rawRetry != nil {
			if rc := int(asInt64(rawRetry)); rc >= 0 {
				retryCount = rc
				if rc > maxRetries {
					maxRetries = rc
				}
			}
		}
		schemaMode := strings.ToUpper(strings.TrimSpace(asString(m["schema_management_mode"])))
		if schemaMode != SchemaModeManaged && schemaMode != SchemaModeExternal {
			schemaMode = SchemaModeManaged
		}

		targetOpts := rawJSONOrDefault(asString(m["target_options"]), "{}")
		col := &Collection{
			ID:                      colID,
			Name:                    name,
			Description:             asString(m["tbl_comment"]),
			SourceID:                fmt.Sprintf("ds-src-%d", asInt64(m["sid"])),
			SourceSchema:            srcSchema,
			SourceTable:             srcTable,
			TargetID:                targetID,
			TargetSchema:            strings.TrimSpace(asString(m["target_db"])),
			TargetTable:             strings.TrimSpace(asString(m["target_table"])),
			Paused:                  paused,
			RetiredAt:               parseAdminTimeMs(m["retired_at"]),
			RetiredBy:               asString(m["retired_by"]),
			WriteMode:               firstNonEmpty(strings.TrimSpace(asString(m["write_mode"])), "overwrite"),
			SchemaMode:              schemaMode,
			TargetSchemaFingerprint: asString(m["target_schema_fingerprint"]),
			SplitPK:                 asString(m["split_pk"]),
			Filter:                  asString(m["filter"]),
			Parallelism:             0,
			ScheduleCron:            formatAdminHHMM(asString(m["start_at"])),
			TimeoutSec:              int(asInt64(m["max_runtime"])),
			TargetOptions:           targetOpts,
			ReaderOverrides:         rawJSONOrDefault(asString(m["reader_plugin_config"]), "{}"),
			WriterOverrides:         rawJSONOrDefault(asString(m["writer_plugin_config"]), "{}"),
			CollectionStatus:        colStatus,
			RetryCount:              retryCount,
			MaxRetries:              maxRetries,
			CreatedAt:               firstPositiveInt64(parseAdminTimeMs(m["created_at"]), nowMs),
			UpdatedAt:               firstPositiveInt64(parseAdminTimeMs(m["updated_at"]), nowMs),
		}
		if err := upsertCollection(ctx, dst, col); err != nil {
			return colCount, partCount, err
		}
		colCount++

		bindings := extractAdminPartitionBindings(colID, targetOpts, nowMs)
		if len(bindings) > 0 {
			if err := dst.ReplacePartitionBindings(ctx, colID, bindings); err != nil {
				return colCount, partCount, err
			}
			partCount += int64(len(bindings))
		}
	}
	return colCount, partCount, rows.Err()
}

func migrateColumnMappings(
	ctx context.Context,
	srcDB *sql.DB,
	dst *sqlStore,
	hasMapping bool,
	hasColumn bool,
	tidToCol map[int64]string,
	nowMs int64,
) (int64, error) {
	type colKey struct {
		tid  int64
		name string
	}
	colMeta := make(map[colKey]map[string]any)
	colByTID := make(map[int64][]map[string]any)

	if hasColumn {
		rows, err := srcDB.QueryContext(ctx, `SELECT * FROM etl_column ORDER BY tid, column_id`)
		if err != nil {
			return 0, err
		}
		for rows.Next() {
			m, err := scanRowMap(rows)
			if err != nil {
				rows.Close()
				return 0, err
			}
			tid := asInt64(m["tid"])
			cname := strings.ToLower(strings.TrimSpace(asString(m["column_name"])))
			colMeta[colKey{tid: tid, name: cname}] = m
			colByTID[tid] = append(colByTID[tid], m)
		}
		rows.Close()
	}

	byColID := make(map[string][]ColumnMapping)
	if hasMapping {
		rows, err := srcDB.QueryContext(ctx, `SELECT * FROM etl_column_mapping ORDER BY tid, ordinal_no, id`)
		if err != nil {
			return 0, err
		}
		for rows.Next() {
			m, err := scanRowMap(rows)
			if err != nil {
				rows.Close()
				return 0, err
			}
			tid := asInt64(m["tid"])
			colID, ok := tidToCol[tid]
			if !ok {
				continue
			}
			srcCol := strings.TrimSpace(asString(m["source_column_name"]))
			dstCol := strings.TrimSpace(asString(m["target_column_name"]))
			if dstCol == "" {
				dstCol = srcCol
			}
			meta := colMeta[colKey{tid: tid, name: strings.ToLower(srcCol)}]
			byColID[colID] = append(byColID[colID], ColumnMapping{
				CollectionID: colID,
				OrdinalNo:    int(firstPositiveInt64(asInt64(m["ordinal_no"]), int64(len(byColID[colID])+1))),
				SourceColumn: srcCol,
				TargetColumn: dstCol,
				SourceType:   asString(meta["source_type"]),
				TargetType:   firstNonEmpty(asString(meta["target_type_full"]), asString(meta["target_type"])),
				Nullable:     true,
				Length:       asInt64(meta["data_length"]),
				Precision:    asInt64(meta["data_precision"]),
				Scale:        asInt64(meta["data_scale"]),
				Comment:      asString(meta["col_comment"]),
				SourceActive: true,
				UpdatedAt:    firstPositiveInt64(parseAdminTimeMs(m["updated_at"]), nowMs),
			})
		}
		rows.Close()
	}

	// Fallback: if a collection had etl_column rows but no etl_column_mapping rows.
	for tid, colID := range tidToCol {
		if len(byColID[colID]) > 0 {
			continue
		}
		for idx, meta := range colByTID[tid] {
			cname := strings.TrimSpace(asString(meta["column_name"]))
			if cname == "" {
				continue
			}
			byColID[colID] = append(byColID[colID], ColumnMapping{
				CollectionID: colID,
				OrdinalNo:    idx + 1,
				SourceColumn: cname,
				TargetColumn: cname,
				SourceType:   asString(meta["source_type"]),
				TargetType:   firstNonEmpty(asString(meta["target_type_full"]), asString(meta["target_type"])),
				Nullable:     true,
				Length:       asInt64(meta["data_length"]),
				Precision:    asInt64(meta["data_precision"]),
				Scale:        asInt64(meta["data_scale"]),
				Comment:      asString(meta["col_comment"]),
				SourceActive: true,
				UpdatedAt:    firstPositiveInt64(parseAdminTimeMs(meta["update_at"]), nowMs),
			})
		}
	}

	var total int64
	for colID, mappings := range byColID {
		if err := dst.ReplaceColumnMappings(ctx, colID, mappings); err != nil {
			return total, err
		}
		total += int64(len(mappings))
	}
	return total, nil
}

func migrateSchemaChanges(ctx context.Context, srcDB *sql.DB, dst *sqlStore, tidToCol map[int64]string, nowMs int64) (int64, error) {
	rows, err := srcDB.QueryContext(ctx, `SELECT * FROM schema_change_log ORDER BY id`)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	tx, err := dst.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	stmtSQL := dst.rebind(`
		INSERT INTO schema_changes (
			id, collection_id, source_schema, source_table, column_name,
			change_type, old_source_type, new_source_type, old_comment, new_comment, detected_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET
			change_type = excluded.change_type,
			old_source_type = excluded.old_source_type,
			new_source_type = excluded.new_source_type,
			old_comment = excluded.old_comment,
			new_comment = excluded.new_comment,
			detected_at = excluded.detected_at
	`)

	var count int64
	for rows.Next() {
		m, err := scanRowMap(rows)
		if err != nil {
			return count, err
		}
		id := asInt64(m["id"])
		tid := asInt64(m["tid"])
		colID := tidToCol[tid]
		if colID == "" {
			colID = fmt.Sprintf("col-tbl-%d", tid)
		}
		if _, err := tx.ExecContext(ctx, stmtSQL,
			fmt.Sprintf("sc-adm-%d", id), colID,
			asString(m["source_db"]), asString(m["source_table"]), asString(m["column_name"]),
			mapAdminChangeType(asString(m["change_type"])),
			asString(m["old_source_type"]), asString(m["new_source_type"]),
			asString(m["old_col_comment"]), asString(m["new_col_comment"]),
			firstPositiveInt64(parseAdminTimeMs(m["change_at"]), nowMs),
		); err != nil {
			return count, err
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return count, err
	}
	return count, tx.Commit()
}

func migrateExecutions(
	ctx context.Context,
	srcDB *sql.DB,
	dst *sqlStore,
	hasExecution bool,
	hasStatistic bool,
	tidToCol map[int64]string,
	tidToName map[int64]string,
	batchSize int,
	nowMs int64,
) (int64, error) {
	// Index etl_statistic metrics by execution_id when available.
	type statMetrics struct {
		totalRows  int64
		failedRows int64
		totalBytes int64
		rowsPerSec float64
		mbPerSec   float64
	}
	statByExec := make(map[int64]statMetrics)
	if hasStatistic {
		srows, err := srcDB.QueryContext(ctx, `SELECT execution_id, total_recs, total_errors, total_bytes, rec_speed, byte_speed FROM etl_statistic WHERE execution_id IS NOT NULL`)
		if err == nil {
			for srows.Next() {
				var eid sql.NullInt64
				var recs, errs, bytes sql.NullInt64
				var rspeed, bspeed sql.NullFloat64
				if err := srows.Scan(&eid, &recs, &errs, &bytes, &rspeed, &bspeed); err == nil && eid.Valid {
					statByExec[eid.Int64] = statMetrics{
						totalRows:  recs.Int64,
						failedRows: errs.Int64,
						totalBytes: bytes.Int64,
						rowsPerSec: rspeed.Float64,
						mbPerSec:   bspeed.Float64 / (1024.0 * 1024.0),
					}
				}
			}
			srows.Close()
		}
	}

	var total int64

	// 1. Stream etl_execution -> executions
	if hasExecution {
		rows, err := srcDB.QueryContext(ctx, `SELECT * FROM etl_execution ORDER BY id`)
		if err != nil {
			return 0, err
		}
		var batch []Execution
		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			if err := upsertExecutionBatch(ctx, dst, batch); err != nil {
				return err
			}
			total += int64(len(batch))
			batch = batch[:0]
			return nil
		}
		for rows.Next() {
			m, err := scanRowMap(rows)
			if err != nil {
				rows.Close()
				return total, err
			}
			eid := asInt64(m["id"])
			tid := asInt64(m["tid"])
			colID := tidToCol[tid]
			if colID == "" && tid > 0 {
				colID = fmt.Sprintf("col-tbl-%d", tid)
			}
			jobName := tidToName[tid]
			if jobName == "" {
				s, t := asString(m["source_db"]), asString(m["source_table"])
				if s != "" {
					jobName = s + "." + t
				} else {
					jobName = t
				}
			}
			st := statByExec[eid]
			startedAt := parseAdminTimeMs(m["started_at"])
			finishedAt := parseAdminTimeMs(m["finished_at"])
			createdAt := firstPositiveInt64(startedAt, nowMs)
			batch = append(batch, Execution{
				ID:                 fmt.Sprintf("exec-adm-%d", eid),
				JobID:              colID,
				JobName:            jobName,
				CollectionID:       colID,
				TriggerType:        TriggerSchedule,
				BizDate:            normalizeAdminBizDate(asString(m["biz_date"])),
				Status:             mapAdminExecStatus(asString(m["status"])),
				JobDigest:          asString(m["job_digest"]),
				JobSnapshot:        rawJSONOrEmpty(asString(m["job_snapshot"])),
				DefinitionSnapshot: rawJSONOrEmpty(asString(m["config_snapshot"])),
				ErrorMessage:       asString(m["error_message"]),
				TotalRows:          st.totalRows,
				FailedRows:         st.failedRows,
				TotalBytes:         st.totalBytes,
				RowsPerSec:         st.rowsPerSec,
				MBPerSec:           st.mbPerSec,
				CreatedAt:          createdAt,
				StartedAt:          startedAt,
				FinishedAt:         finishedAt,
			})
			if len(batch) >= batchSize {
				if err := flush(); err != nil {
					rows.Close()
					return total, err
				}
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return total, err
		}
		if err := flush(); err != nil {
			return total, err
		}
	}

	// 2. Stream standalone etl_statistic rows (without execution_id) -> executions
	if hasStatistic {
		rows, err := srcDB.QueryContext(ctx, `SELECT * FROM etl_statistic WHERE execution_id IS NULL ORDER BY id`)
		if err != nil {
			return total, err
		}
		var batch []Execution
		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			if err := upsertExecutionBatch(ctx, dst, batch); err != nil {
				return err
			}
			total += int64(len(batch))
			batch = batch[:0]
			return nil
		}
		for rows.Next() {
			m, err := scanRowMap(rows)
			if err != nil {
				rows.Close()
				return total, err
			}
			sid := asInt64(m["id"])
			tid := asInt64(m["tid"])
			colID := tidToCol[tid]
			if colID == "" && tid > 0 {
				colID = fmt.Sprintf("col-tbl-%d", tid)
			}
			jobName := tidToName[tid]
			if jobName == "" {
				jobName = colID
			}
			startedAt := parseAdminTimeMs(m["start_at"])
			finishedAt := parseAdminTimeMs(m["end_at"])
			batch = append(batch, Execution{
				ID:           fmt.Sprintf("exec-stat-%d", sid),
				JobID:        colID,
				JobName:      jobName,
				CollectionID: colID,
				TriggerType:  TriggerSchedule,
				BizDate:      normalizeAdminBizDate(asString(m["biz_date"])),
				Status:       "succeeded",
				TotalRows:    asInt64(m["total_recs"]),
				FailedRows:   asInt64(m["total_errors"]),
				TotalBytes:   asInt64(m["total_bytes"]),
				RowsPerSec:   asFloat64(m["rec_speed"]),
				MBPerSec:     asFloat64(m["byte_speed"]) / (1024.0 * 1024.0),
				CreatedAt:    firstPositiveInt64(startedAt, nowMs),
				StartedAt:    startedAt,
				FinishedAt:   finishedAt,
			})
			if len(batch) >= batchSize {
				if err := flush(); err != nil {
					rows.Close()
					return total, err
				}
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return total, err
		}
		if err := flush(); err != nil {
			return total, err
		}
	}

	return total, nil
}

func migrateAddaxLogs(
	ctx context.Context,
	srcDB *sql.DB,
	dst *sqlStore,
	tidToCol map[int64]string,
	tidToName map[int64]string,
	batchSize int,
	nowMs int64,
) (int64, int64, error) {
	rows, err := srcDB.QueryContext(ctx, `SELECT id, tid, run_at, run_date, log, execution_id FROM addax_log ORDER BY id`)
	if err != nil {
		return 0, 0, err
	}
	defer rows.Close()

	var (
		logCount  int64
		stubCount int64
		logBatch  []LogEntry
		stubBatch []Execution
		seqByExec = make(map[string]int64)
	)

	flush := func() error {
		if len(stubBatch) > 0 {
			if err := upsertExecutionBatch(ctx, dst, stubBatch); err != nil {
				return err
			}
			stubCount += int64(len(stubBatch))
			stubBatch = stubBatch[:0]
		}
		if len(logBatch) > 0 {
			if err := upsertLogBatch(ctx, dst, logBatch); err != nil {
				return err
			}
			logCount += int64(len(logBatch))
			logBatch = logBatch[:0]
		}
		return nil
	}

	for rows.Next() {
		var (
			id, tid, execID sql.NullInt64
			runAt, runDate  any
			logBody         sql.NullString
		)
		if err := rows.Scan(&id, &tid, &runAt, &runDate, &logBody, &execID); err != nil {
			return logCount, stubCount, err
		}
		tsMs := firstPositiveInt64(parseAdminTimeMs(runAt), nowMs)
		var targetExecID string
		if execID.Valid && execID.Int64 > 0 {
			targetExecID = fmt.Sprintf("exec-adm-%d", execID.Int64)
		} else {
			targetExecID = fmt.Sprintf("exec-log-%d", id.Int64)
			colID := tidToCol[tid.Int64]
			if colID == "" && tid.Valid && tid.Int64 > 0 {
				colID = fmt.Sprintf("col-tbl-%d", tid.Int64)
			}
			jobName := tidToName[tid.Int64]
			if jobName == "" {
				jobName = colID
			}
			stubBatch = append(stubBatch, Execution{
				ID:           targetExecID,
				JobID:        colID,
				JobName:      jobName,
				CollectionID: colID,
				TriggerType:  TriggerSchedule,
				BizDate:      normalizeAdminBizDate(asString(runDate)),
				Status:       "succeeded",
				LastLogSeq:   1,
				CreatedAt:    tsMs,
				StartedAt:    tsMs,
				FinishedAt:   tsMs,
			})
		}

		seqByExec[targetExecID]++
		logBatch = append(logBatch, LogEntry{
			ExecutionID: targetExecID,
			Seq:         seqByExec[targetExecID],
			Stream:      "stdout",
			Data:        logBody.String,
			Timestamp:   tsMs,
		})

		if len(logBatch) >= batchSize {
			if err := flush(); err != nil {
				return logCount, stubCount, err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return logCount, stubCount, err
	}
	if err := flush(); err != nil {
		return logCount, stubCount, err
	}
	return logCount, stubCount, nil
}

// --- Full-Fidelity Legacy Table Copy ---

func copyTableToLegacy(
	ctx context.Context,
	srcDB *sql.DB,
	srcDialect string,
	dst *sqlStore,
	srcTable string,
	cipher *AdminSecretCipher,
	report *AdminMigrateReport,
	batchSize int,
) (int64, error) {
	cols, err := discoverTableColumns(ctx, srcDB, srcDialect, srcTable)
	if err != nil || len(cols) == 0 {
		return 0, err
	}

	legacyTable := "legacy_" + srcTable
	colDefs := make([]string, len(cols))
	colNames := make([]string, len(cols))
	placeholders := make([]string, len(cols))
	for i, c := range cols {
		colNames[i] = quoteMigIdent(c)
		colDefs[i] = quoteMigIdent(c) + " TEXT"
		placeholders[i] = "?"
	}

	createSQL := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (%s)`, quoteMigIdent(legacyTable), strings.Join(colDefs, ", "))
	if _, err := dst.db.ExecContext(ctx, createSQL); err != nil {
		return 0, fmt.Errorf("create %s: %w", legacyTable, err)
	}
	if _, err := dst.db.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s`, quoteMigIdent(legacyTable))); err != nil {
		return 0, fmt.Errorf("clear %s: %w", legacyTable, err)
	}

	selectSQL := fmt.Sprintf(`SELECT %s FROM %s`, strings.Join(colNames, ", "), quoteMigIdent(srcTable))
	rows, err := srcDB.QueryContext(ctx, selectSQL)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	insertSQL := dst.rebind(fmt.Sprintf(
		`INSERT INTO %s (%s) VALUES (%s)`,
		quoteMigIdent(legacyTable),
		strings.Join(colNames, ", "),
		strings.Join(placeholders, ", "),
	))

	var (
		total     int64
		batchVals [][]any
	)
	flush := func() error {
		if len(batchVals) == 0 {
			return nil
		}
		tx, err := dst.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		stmt, err := tx.PrepareContext(ctx, insertSQL)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
		for _, vals := range batchVals {
			if _, err := stmt.ExecContext(ctx, vals...); err != nil {
				_ = stmt.Close()
				_ = tx.Rollback()
				return err
			}
		}
		_ = stmt.Close()
		if err := tx.Commit(); err != nil {
			return err
		}
		total += int64(len(batchVals))
		batchVals = batchVals[:0]
		return nil
	}

	rawVals := make([]any, len(cols))
	scanPtrs := make([]any, len(cols))
	for i := range rawVals {
		scanPtrs[i] = &rawVals[i]
	}

	for rows.Next() {
		if err := rows.Scan(scanPtrs...); err != nil {
			return total, err
		}
		rowOut := make([]any, len(cols))
		for i, v := range rawVals {
			if v == nil {
				rowOut[i] = nil
				continue
			}
			s := formatAnyToText(v)
			if srcTable == "alert_channel" && cols[i] == "config_ciphertext" && s != "" {
				plain, dec, derr := cipher.DecryptAlertConfig(s)
				if derr != nil {
					report.UndecryptedSecrets++
					report.Warnings = append(report.Warnings, fmt.Sprintf("alert_channel config_ciphertext: %v", derr))
				} else if dec {
					report.DecryptedSecrets++
					s = plain
				}
			}
			rowOut[i] = s
		}
		batchVals = append(batchVals, rowOut)
		if len(batchVals) >= batchSize {
			if err := flush(); err != nil {
				return total, err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return total, err
	}
	if err := flush(); err != nil {
		return total, err
	}
	return total, nil
}

// --- Upsert Helpers ---

func upsertDataSource(ctx context.Context, dst *sqlStore, ds *DataSource) error {
	isDefault := ds.Kind == "writer" && ds.IsDefault
	cfgJSON, err := dst.encryptConfig(ds.Config)
	if err != nil {
		return fmt.Errorf("encrypt datasource %s: %w", ds.Name, err)
	}
	_, err = dst.exec(ctx, `
		INSERT INTO datasources (
			id, name, plugin, kind, config_json, worker_labels_json, description,
			enabled, is_default, target_family, schedule_cron, calendar, max_concurrency,
			created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET
			name = excluded.name,
			plugin = excluded.plugin,
			kind = excluded.kind,
			config_json = excluded.config_json,
			description = excluded.description,
			enabled = excluded.enabled,
			is_default = excluded.is_default,
			target_family = excluded.target_family,
			schedule_cron = excluded.schedule_cron,
			calendar = excluded.calendar,
			max_concurrency = excluded.max_concurrency,
			updated_at = excluded.updated_at
	`, ds.ID, ds.Name, ds.Plugin, ds.Kind, cfgJSON, migLabelsStr(ds.WorkerLabels),
		ds.Description, boolToInt(ds.Enabled), boolToInt(isDefault), ds.TargetFamily, ds.ScheduleCron, ds.Calendar, ds.MaxConcurrency,
		ds.CreatedAt, ds.UpdatedAt)
	return err
}

func upsertCollection(ctx context.Context, dst *sqlStore, col *Collection) error {
	colStatus := strings.ToUpper(strings.TrimSpace(col.CollectionStatus))
	if colStatus == "" {
		colStatus = CollectionStatusNotCollected
	}
	maxRetries := col.MaxRetries
	if maxRetries <= 0 {
		maxRetries = DefaultMaxRetries
	}
	retryCount := col.RetryCount
	if retryCount < 0 {
		retryCount = 0
	}
	_, err := dst.exec(ctx, `
		INSERT INTO collections (
			id, name, description, source_id, source_schema, source_table,
			target_id, target_schema, target_table, paused, retired_at, retired_by,
			write_mode, schema_mode, target_schema_fingerprint, split_pk, filter, parallelism,
			schedule_cron, calendar, timeout_sec,
			target_options_json, reader_overrides_json, writer_overrides_json, worker_labels_json,
			last_status, last_exec_id, last_biz_date, last_run_at,
			collection_status, retry_count, max_retries,
			created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', '', '', 0, ?, ?, ?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET
			name = excluded.name,
			description = excluded.description,
			source_id = excluded.source_id,
			source_schema = excluded.source_schema,
			source_table = excluded.source_table,
			target_id = excluded.target_id,
			target_schema = excluded.target_schema,
			target_table = excluded.target_table,
			paused = excluded.paused,
			retired_at = excluded.retired_at,
			retired_by = excluded.retired_by,
			write_mode = excluded.write_mode,
			schema_mode = excluded.schema_mode,
			target_schema_fingerprint = excluded.target_schema_fingerprint,
			split_pk = excluded.split_pk,
			filter = excluded.filter,
			schedule_cron = excluded.schedule_cron,
			timeout_sec = excluded.timeout_sec,
			target_options_json = excluded.target_options_json,
			reader_overrides_json = excluded.reader_overrides_json,
			writer_overrides_json = excluded.writer_overrides_json,
			collection_status = excluded.collection_status,
			retry_count = excluded.retry_count,
			max_retries = excluded.max_retries,
			updated_at = excluded.updated_at
	`, col.ID, col.Name, col.Description, col.SourceID, col.SourceSchema, col.SourceTable,
		col.TargetID, col.TargetSchema, col.TargetTable, boolToInt(col.Paused), col.RetiredAt, col.RetiredBy,
		col.WriteMode, col.SchemaMode, col.TargetSchemaFingerprint, col.SplitPK, col.Filter, col.Parallelism,
		col.ScheduleCron, col.Calendar, col.TimeoutSec,
		migJSONStr(col.TargetOptions, "{}"), migJSONStr(col.ReaderOverrides, "{}"),
		migJSONStr(col.WriterOverrides, "{}"), migLabelsStr(col.WorkerLabels),
		colStatus, retryCount, maxRetries,
		col.CreatedAt, col.UpdatedAt)
	return err
}

func upsertExecutionBatch(ctx context.Context, dst *sqlStore, batch []Execution) error {
	tx, err := dst.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	stmtSQL := dst.rebind(`
		INSERT INTO executions (
			id, job_id, job_name, collection_id, trigger_type, biz_date, fillback_batch_id,
			status, worker_id, job_digest, job_snapshot_json, definition_snapshot_json,
			exit_code, error_message, total_rows, failed_rows, total_bytes,
			splits_done, splits_total, rows_per_sec, mb_per_sec, last_log_seq,
			created_at, started_at, finished_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET
			status = excluded.status,
			error_message = excluded.error_message,
			total_rows = excluded.total_rows,
			failed_rows = excluded.failed_rows,
			total_bytes = excluded.total_bytes,
			rows_per_sec = excluded.rows_per_sec,
			mb_per_sec = excluded.mb_per_sec,
			finished_at = excluded.finished_at
	`)
	stmt, err := tx.PrepareContext(ctx, stmtSQL)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, e := range batch {
		if _, err := stmt.ExecContext(ctx,
			e.ID, e.JobID, e.JobName, e.CollectionID, e.TriggerType, e.BizDate, e.FillbackBatchID,
			e.Status, e.WorkerID, e.JobDigest, string(e.JobSnapshot), string(e.DefinitionSnapshot),
			e.ExitCode, e.ErrorMessage, e.TotalRows, e.FailedRows, e.TotalBytes,
			e.SplitsDone, e.SplitsTotal, e.RowsPerSec, e.MBPerSec, e.LastLogSeq,
			e.CreatedAt, e.StartedAt, e.FinishedAt,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func upsertLogBatch(ctx context.Context, dst *sqlStore, batch []LogEntry) error {
	tx, err := dst.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	stmtSQL := dst.rebind(`
		INSERT INTO execution_logs (execution_id, seq, stream, data, timestamp)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (execution_id, seq) DO UPDATE SET
			data = excluded.data,
			timestamp = excluded.timestamp
	`)
	stmt, err := tx.PrepareContext(ctx, stmtSQL)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, l := range batch {
		if _, err := stmt.ExecContext(ctx, l.ExecutionID, l.Seq, l.Stream, l.Data, l.Timestamp); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// --- Discovery & Mapping Helpers ---

func discoverSourceTables(ctx context.Context, db *sql.DB, dialect string) ([]string, error) {
	var q string
	if dialect == "sqlite" {
		q = `SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name`
	} else {
		q = `SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_type = 'BASE TABLE' ORDER BY table_name`
	}
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out = append(out, name)
	}
	return out, rows.Err()
}

func discoverTableColumns(ctx context.Context, db *sql.DB, dialect, table string) ([]string, error) {
	if dialect == "sqlite" {
		rows, err := db.QueryContext(ctx, fmt.Sprintf(`PRAGMA table_info(%s)`, quoteMigIdent(table)))
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var cols []string
		for rows.Next() {
			var cid int
			var name, ctype string
			var notnull, pk int
			var dflt sql.NullString
			if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
				return nil, err
			}
			cols = append(cols, name)
		}
		return cols, rows.Err()
	}
	rows, err := db.QueryContext(ctx, `
		SELECT column_name
		FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = $1
		ORDER BY ordinal_position
	`, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		cols = append(cols, name)
	}
	return cols, rows.Err()
}

func scanRowMap(rows *sql.Rows) (map[string]any, error) {
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil, err
	}
	out := make(map[string]any, len(cols))
	for i, c := range cols {
		out[strings.ToLower(c)] = vals[i]
	}
	return out, nil
}

func extractAdminPartitionBindings(colID string, targetOpts json.RawMessage, nowMs int64) []PartitionBinding {
	if len(targetOpts) == 0 {
		return nil
	}
	var parsed struct {
		HDFS struct {
			PartName          string `json:"partName"`
			PartFormat        string `json:"partFormat"`
			PartitionBindings []struct {
				OrdinalNo     int    `json:"ordinalNo"`
				PartitionName string `json:"partitionName"`
				Name          string `json:"name"`
				PartitionType string `json:"partitionType"`
				ValueType     string `json:"valueType"`
				ConstantValue string `json:"constantValue"`
				DateFormat    string `json:"dateFormat"`
			} `json:"partitionBindings"`
		} `json:"hdfs"`
	}
	if err := json.Unmarshal(targetOpts, &parsed); err != nil {
		return nil
	}
	var out []PartitionBinding
	if len(parsed.HDFS.PartitionBindings) > 0 {
		for idx, pb := range parsed.HDFS.PartitionBindings {
			name := strings.TrimSpace(firstNonEmpty(pb.PartitionName, pb.Name))
			if name == "" {
				continue
			}
			ord := pb.OrdinalNo
			if ord <= 0 {
				ord = idx + 1
			}
			out = append(out, PartitionBinding{
				CollectionID:  colID,
				OrdinalNo:     ord,
				PartitionName: name,
				PartitionType: firstNonEmpty(strings.TrimSpace(pb.PartitionType), "string"),
				ValueType:     strings.ToUpper(firstNonEmpty(strings.TrimSpace(pb.ValueType), PartitionValueBizDate)),
				ConstantValue: pb.ConstantValue,
				DateFormat:    firstNonEmpty(strings.TrimSpace(pb.DateFormat), "yyyyMMdd"),
				UpdatedAt:     nowMs,
			})
		}
		return out
	}
	if pn := strings.TrimSpace(parsed.HDFS.PartName); pn != "" {
		out = append(out, PartitionBinding{
			CollectionID:  colID,
			OrdinalNo:     1,
			PartitionName: pn,
			PartitionType: "string",
			ValueType:     PartitionValueBizDate,
			DateFormat:    firstNonEmpty(strings.TrimSpace(parsed.HDFS.PartFormat), "yyyyMMdd"),
			UpdatedAt:     nowMs,
		})
	}
	return out
}

func isBackupTableName(name string) bool {
	l := strings.ToLower(name)
	return strings.Contains(l, "_bak_") || strings.HasSuffix(l, "_bak") || l == "flyway_schema_history"
}

func quoteMigIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

func mapAdminReaderPlugin(dbType string) string {
	switch strings.ToLower(strings.TrimSpace(dbType)) {
	case "mysql", "doris", "starrocks":
		return "mysqlreader"
	case "postgresql", "postgres", "greenplum":
		return "postgresqlreader"
	case "oracle":
		return "oraclereader"
	case "sqlserver", "mssql":
		return "sqlserverreader"
	case "mongodb", "mongo":
		return "mongodbreader"
	case "elasticsearch", "es":
		return "elasticsearchreader"
	case "clickhouse":
		return "clickhousereader"
	case "sqlite":
		return "sqlitereader"
	default:
		if s := strings.ToLower(strings.TrimSpace(dbType)); s != "" {
			return s + "reader"
		}
		return "rdbmsreader"
	}
}

func isAdminRDBMSReader(plugin string) bool {
	switch plugin {
	case "mysqlreader", "postgresqlreader", "oraclereader", "sqlserverreader", "clickhousereader", "sqlitereader":
		return true
	default:
		return false
	}
}

func mapAdminWriterPluginAndFamily(targetType string) (string, string) {
	switch strings.ToUpper(strings.TrimSpace(targetType)) {
	case "HDFS", "HIVE":
		return "hdfswriter", TargetFamilyHDFS
	case "MYSQL":
		return "mysqlwriter", TargetFamilyRDBMS
	case "DORIS", "STARROCKS":
		return "doriswriter", TargetFamilyRDBMS
	case "POSTGRES", "POSTGRESQL":
		return "postgresqlwriter", TargetFamilyRDBMS
	case "CLICKHOUSE":
		return "clickhousewriter", TargetFamilyRDBMS
	case "ORACLE":
		return "oraclewriter", TargetFamilyRDBMS
	default:
		t := strings.ToLower(strings.TrimSpace(targetType))
		if t == "" {
			return "rdbmswriter", TargetFamilyRDBMS
		}
		return t + "writer", TargetFamilyRDBMS
	}
}

func mapAdminChangeType(ct string) string {
	u := strings.ToUpper(strings.TrimSpace(ct))
	switch {
	case u == "ADD" || u == "ADDED":
		return SchemaChangeAdded
	case u == "DROP" || u == "DELETE" || u == "REMOVE" || u == "REMOVED":
		return SchemaChangeRemoved
	case strings.Contains(u, "COMMENT"):
		return SchemaChangeCommentChanged
	default:
		return SchemaChangeTypeChanged
	}
}

func mapAdminExecStatus(st string) string {
	switch strings.ToUpper(strings.TrimSpace(st)) {
	case "S", "Y", "SUCCESS", "SUCCEEDED":
		return "succeeded"
	case "E", "F", "FAIL", "FAILED", "ERROR":
		return "failed"
	case "R", "RUNNING":
		return "running"
	case "C", "CANCEL", "CANCELLED":
		return "cancelled"
	case "W", "PENDING", "QUEUED":
		return "queued"
	default:
		return "succeeded"
	}
}

func normalizeAdminBizDate(s string) string {
	s = strings.TrimSpace(s)
	if len(s) == 8 && !strings.Contains(s, "-") {
		return s[0:4] + "-" + s[4:6] + "-" + s[6:8]
	}
	if len(s) >= 10 {
		return s[:10]
	}
	return s
}

func formatAdminHHMM(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 5 && s[2] == ':' {
		return s[:5]
	}
	return s
}

func parseAdminTimeMs(v any) int64 {
	if v == nil {
		return 0
	}
	switch t := v.(type) {
	case time.Time:
		if t.IsZero() {
			return 0
		}
		return t.UnixMilli()
	case int64:
		return t
	default:
		s := strings.TrimSpace(asString(v))
		if s == "" {
			return 0
		}
		for _, layout := range []string{
			time.RFC3339Nano,
			time.RFC3339,
			"2006-01-02 15:04:05.999999999-07:00",
			"2006-01-02 15:04:05.999999",
			"2006-01-02 15:04:05",
			"2006-01-02",
		} {
			if parsed, err := time.Parse(layout, s); err == nil {
				return parsed.UnixMilli()
			}
		}
		return 0
	}
}

func formatAnyToText(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case []byte:
		return string(x)
	case time.Time:
		return x.Format(time.RFC3339Nano)
	default:
		return fmt.Sprint(x)
	}
}

func asString(v any) string {
	if v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case time.Time:
		return x.Format(time.RFC3339Nano)
	default:
		return fmt.Sprint(x)
	}
}

func asInt64(v any) int64 {
	if v == nil {
		return 0
	}
	switch x := v.(type) {
	case int64:
		return x
	case int32:
		return int64(x)
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case []byte:
		n, _ := strconv.ParseInt(strings.TrimSpace(string(x)), 10, 64)
		return n
	case string:
		n, _ := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		return n
	default:
		return 0
	}
}

func asFloat64(v any) float64 {
	if v == nil {
		return 0
	}
	switch x := v.(type) {
	case float64:
		return x
	case float32:
		return float64(x)
	case int64:
		return float64(x)
	case []byte:
		f, _ := strconv.ParseFloat(strings.TrimSpace(string(x)), 64)
		return f
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f
	default:
		return 0
	}
}

func asBool(v any, defaultVal bool) bool {
	if v == nil {
		return defaultVal
	}
	switch x := v.(type) {
	case bool:
		return x
	case int64:
		return x != 0
	case int:
		return x != 0
	default:
		s := strings.ToLower(strings.TrimSpace(asString(v)))
		if s == "" {
			return defaultVal
		}
		return s == "true" || s == "1" || s == "t" || s == "yes"
	}
}

func rawJSONOrDefault(s, fallback string) json.RawMessage {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || !json.Valid([]byte(trimmed)) {
		return json.RawMessage(fallback)
	}
	return json.RawMessage(trimmed)
}

func rawJSONOrEmpty(s string) json.RawMessage {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || !json.Valid([]byte(trimmed)) {
		return nil
	}
	return json.RawMessage(trimmed)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func firstPositiveInt64(vals ...int64) int64 {
	for _, v := range vals {
		if v > 0 {
			return v
		}
	}
	return 0
}

func migJSONStr(raw json.RawMessage, fallback string) string {
	s := strings.TrimSpace(string(raw))
	if s == "" {
		return fallback
	}
	return s
}

func migLabelsStr(labels map[string]string) string {
	if len(labels) == 0 {
		return "{}"
	}
	b, err := json.Marshal(labels)
	if err != nil {
		return "{}"
	}
	return string(b)
}
