package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Built-in Addax job and plugin templates aligned with addax-admin DictService.
// Keys under dict 5000 are top-level job templates; keys under dict 5001 are
// reader/writer module templates.
const (
	DefaultRdbms2HdfsJobTemplate = `{
  "job": {
    "setting": {
      "speed": {
        "byte": -1,
        "channel": 1
      }
    },
    "content": {
      "reader": ${reader},
      "writer": ${writer}
    }
  }
}`
	DefaultRdbms2RdbmsJobTemplate = `{
  "job": {
    "setting": {
      "speed": {
        "byte": -1,
        "channel": 1
      }
    },
    "content": {
      "reader": ${reader},
      "writer": ${writer}
    }
  }
}`
	DefaultRdbmsReaderTemplate = `{
  "name": "${name}",
  "parameter": {
    "username": "${username}",
    "password": "${password}",
    "column": [${column}],
    "where": "${where}",
    "autoPk": "${autoPk}",
    "splitPk": "${splitPk}",
    "connection": {
      "jdbcUrl": [ "${jdbcUrl}" ],
      "table": [ "${table}" ]
    },
    "fetchSize": ${fetchSize}
  }
}`
	DefaultHdfsWriterTemplate = `{
  "name": "hdfswriter",
  "parameter": {
    "defaultFS": "hdfs://default",
    "fileType": "${fileType}",
    "compress": "${compress}",
    "path": "${path}",
    "fileName": "addax",
    "writeMode": "overwrite",
    "column": ${column},
    "createPath": true,
    "haveKerberos": false,
    "hdfsSitePath": "/etc/hadoop/conf/hdfs-site.xml",
    "hadoopConfig": {}
  }
}`
	DefaultRdbmsWriterTemplate = `{
  "name": "${name}",
  "parameter": {
    "username": "${username}",
    "password": "${password}",
    "column": [${column}],
    "writeMode": "${writeMode}",
    "batchSize": 1024,
    "preSql": [],
    "postSql": [],
    "connection": {
      "table": [ "${table}" ],
      "jdbcUrl": "${jdbcUrl}"
    }
  }
}`
	DefaultDorisWriterTemplate = `{
  "name": "doriswriter",
  "parameter": {
    "username": "${username}",
    "password": "${password}",
    "column": [${column}],
    "batchSize": ${batchSize},
    "flushInterval": ${flushInterval},
    "flushQueueLength": ${flushQueueLength},
    "loadUrl": [${loadUrl}],
    "connection": {
      "jdbcUrl": "${jdbcUrl}",
      "database": "${targetDb}",
      "table": [ "${targetTable}" ]
    },
    "loadProps": ${loadProps},
    "preSql": [],
    "postSql": []
  }
}`
)

func (s *sqlStore) migrateDict() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS sys_dicts (
			code INTEGER PRIMARY KEY,
			name TEXT NOT NULL,
			remark TEXT NOT NULL DEFAULT '',
			updated_at BIGINT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS sys_items (
			dict_code INTEGER NOT NULL,
			item_key TEXT NOT NULL,
			item_value TEXT NOT NULL DEFAULT '',
			remark TEXT NOT NULL DEFAULT '',
			updated_at BIGINT NOT NULL,
			PRIMARY KEY (dict_code, item_key)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_sys_items_dict_code ON sys_items(dict_code, item_key);`,
		`CREATE TABLE IF NOT EXISTS day_cut_runs (
			id TEXT PRIMARY KEY,
			biz_date TEXT NOT NULL,
			trigger_type TEXT NOT NULL,
			status TEXT NOT NULL,
			stage TEXT NOT NULL DEFAULT '',
			tables_total INTEGER NOT NULL DEFAULT 0,
			tables_refreshed INTEGER NOT NULL DEFAULT 0,
			tables_changed INTEGER NOT NULL DEFAULT 0,
			tables_skipped INTEGER NOT NULL DEFAULT 0,
			tables_failed INTEGER NOT NULL DEFAULT 0,
			contract_errors INTEGER NOT NULL DEFAULT 0,
			error_message TEXT NOT NULL DEFAULT '',
			details_json TEXT NOT NULL DEFAULT '[]',
			started_at BIGINT NOT NULL,
			finished_at BIGINT NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_day_cut_runs_biz_date ON day_cut_runs(biz_date, started_at DESC);`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("migrate dict schema: %w", err)
		}
	}

	// Automatically backfill from legacy_sys_dict / legacy_sys_item when opening
	// a database produced by an earlier migrate-from-admin run.
	if err := s.backfillLegacyDicts(); err != nil {
		return fmt.Errorf("backfill legacy dicts: %w", err)
	}
	return s.seedDefaultDicts()
}

func (s *sqlStore) hasTable(table string) (bool, error) {
	if s.dialect == dialectPostgres {
		var count int
		err := s.db.QueryRow(
			`SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = $1`,
			table,
		).Scan(&count)
		return count > 0, err
	}
	var count int
	err := s.db.QueryRow(
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?`,
		table,
	).Scan(&count)
	return count > 0, err
}

func (s *sqlStore) backfillLegacyDicts() error {
	now := time.Now().UnixMilli()
	ctx := context.Background()

	if ok, err := s.hasTable("legacy_sys_dict"); err == nil && ok {
		rows, err := s.db.Query(`SELECT code, name, remark FROM legacy_sys_dict`)
		if err != nil {
			return err
		}
		var dicts []SysDict
		for rows.Next() {
			var codeStr, name, remark sql.NullString
			if err := rows.Scan(&codeStr, &name, &remark); err != nil {
				_ = rows.Close()
				return err
			}
			code, err := strconv.Atoi(strings.TrimSpace(codeStr.String))
			if err != nil {
				continue
			}
			dicts = append(dicts, SysDict{
				Code:      code,
				Name:      name.String,
				Remark:    remark.String,
				UpdatedAt: now,
			})
		}
		_ = rows.Close()
		for i := range dicts {
			if _, err := s.insertSysDictIfAbsent(ctx, &dicts[i]); err != nil {
				return err
			}
		}
	}

	if ok, err := s.hasTable("legacy_sys_item"); err == nil && ok {
		rows, err := s.db.Query(`SELECT dict_code, item_key, item_value, remark FROM legacy_sys_item`)
		if err != nil {
			return err
		}
		var items []SysItem
		for rows.Next() {
			var dictCodeStr, key, val, remark sql.NullString
			if err := rows.Scan(&dictCodeStr, &key, &val, &remark); err != nil {
				_ = rows.Close()
				return err
			}
			code, err := strconv.Atoi(strings.TrimSpace(dictCodeStr.String))
			if err != nil || strings.TrimSpace(key.String) == "" {
				continue
			}
			items = append(items, SysItem{
				DictCode:  code,
				ItemKey:   key.String,
				ItemValue: val.String,
				Remark:    remark.String,
				UpdatedAt: now,
			})
		}
		_ = rows.Close()
		for i := range items {
			if _, err := s.InsertSysItemIfAbsent(ctx, &items[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *sqlStore) seedDefaultDicts() error {
	now := time.Now().UnixMilli()
	ctx := context.Background()

	defaultDicts := []SysDict{
		{Code: DictCodeSystemConfig, Name: "系统配置项开关", Remark: "系统常用配置项开关", UpdatedAt: now},
		{Code: DictCodeTradeDay, Name: "交易日表", Remark: "交易日历日期集合（yyyyMMdd）", UpdatedAt: now},
		{Code: DictCodeWorkDay, Name: "工作日历", Remark: "工作日（含调休）日期集合（yyyyMMdd）", UpdatedAt: now},
		{Code: DictCodeHiveTypeMap, Name: "ODS采集类型映射", Remark: "源表字段类型映射至目标端", UpdatedAt: now},
		{Code: DictCodeJobTemplate, Name: "JOB模板", Remark: "JSON 主模板，与 5001 关联", UpdatedAt: now},
		{Code: DictCodePluginMod, Name: "JOB模板子模块", Remark: "实际读写数据库的 JSON 模块", UpdatedAt: now},
	}
	seedTypeMappings := false
	for i := range defaultDicts {
		inserted, err := s.insertSysDictIfAbsent(ctx, &defaultDicts[i])
		if err != nil {
			return err
		}
		if defaultDicts[i].Code == DictCodeHiveTypeMap && inserted {
			seedTypeMappings = true
		}
	}

	defaultItems := []SysItem{
		{DictCode: DictCodeSystemConfig, ItemKey: SettingSwitchTime, ItemValue: DefaultSwitchTime, Remark: "切日时间（HH:mm）", UpdatedAt: now},
		{DictCode: DictCodeSystemConfig, ItemKey: SettingTimezone, ItemValue: DefaultTimezone, Remark: "调度与业务日期时区（IANA）", UpdatedAt: now},
		{DictCode: DictCodeSystemConfig, ItemKey: SettingSchemaRefreshTimeout, ItemValue: strconv.Itoa(DefaultSchemaRefreshTimeout), Remark: "切日表结构刷新超时秒数", UpdatedAt: now},
		{DictCode: DictCodeSystemConfig, ItemKey: SettingNodeWeights, ItemValue: "{}", Remark: "节点并发权重（主机名到权重的 JSON 对象）", UpdatedAt: now},
		{DictCode: DictCodeJobTemplate, ItemKey: "R2H", ItemValue: DefaultRdbms2HdfsJobTemplate, Remark: "关系型数据库到 HDFS 的模板", UpdatedAt: now},
		{DictCode: DictCodeJobTemplate, ItemKey: "R2R", ItemValue: DefaultRdbms2RdbmsJobTemplate, Remark: "关系型数据库到关系型数据库的模板", UpdatedAt: now},
		{DictCode: DictCodePluginMod, ItemKey: "rR", ItemValue: DefaultRdbmsReaderTemplate, Remark: "通用关系型数据库读取模板", UpdatedAt: now},
		{DictCode: DictCodePluginMod, ItemKey: "wH", ItemValue: DefaultHdfsWriterTemplate, Remark: "HDFS 写入模板", UpdatedAt: now},
		{DictCode: DictCodePluginMod, ItemKey: "wR", ItemValue: DefaultRdbmsWriterTemplate, Remark: "通用关系型数据库写入模板", UpdatedAt: now},
		{DictCode: DictCodePluginMod, ItemKey: "wD", ItemValue: DefaultDorisWriterTemplate, Remark: "Doris Stream Load 写入模板", UpdatedAt: now},
	}
	for i := range defaultItems {
		if _, err := s.InsertSysItemIfAbsent(ctx, &defaultItems[i]); err != nil {
			return err
		}
	}

	// Seed default HDFS/Hive type mappings (dict 2011, aligned with addax-admin
	// V0002) only when creating the 2011 dictionary header for the first time,
	// so user deletions are never resurrected on subsequent restarts.
	if seedTypeMappings {
		for _, tm := range defaultHiveTypeMappings(now) {
			item := tm
			if _, err := s.InsertSysItemIfAbsent(ctx, &item); err != nil {
				return err
			}
		}
	}
	return nil
}

func defaultHiveTypeMappings(now int64) []SysItem {
	rows := []struct{ src, dst, remark string }{
		{"bigint", "bigint", "数值型"},
		{"bigint unsigned", "decimal(20,0)", "无符号整数（Hive/ORC BIGINT为有符号64位）"},
		{"bit", "boolean", "sqlserver的布尔型，jdbc连接时返回的true/false"},
		{"blob", "string", "字符类型"},
		{"char", "string", "字符类型"},
		{"character", "string", "字符类型"},
		{"clob", "string", "字符类型"},
		{"date", "string", "日期时间型"},
		{"datetime", "string", "日期时间型"},
		{"decimal", "decimal", "数值型"},
		{"double", "double", "数值型"},
		{"float", "float", "数值型"},
		{"image", "binary", "二进制类型"},
		{"int", "bigint", "数值型"},
		{"int unsigned", "int", "无符号整型"},
		{"integer", "bigint", "数值型"},
		{"long", "string", "字符类型"},
		{"longtext", "string", "字符类型"},
		{"mediumint unsigned", "int", "无符号整型"},
		{"money", "decimal(19,4)", "sqlserver的金额类型"},
		{"nchar", "string", "字符类型"},
		{"ntext", "string", "字符类型"},
		{"number", "decimal", "数值型"},
		{"numeric", "decimal", "数值型"},
		{"nvarchar", "string", "字符类型"},
		{"nvarchar2", "string", "字符类型"},
		{"raw", "string", "字符类型"},
		{"rowid", "string", "字符类型"},
		{"smalldatetime", "string", "日期时间型"},
		{"smallint", "int", "mysql的SMALLINT"},
		{"smallint unsigned", "int", "无符号整型"},
		{"string", "string", "字符类型"},
		{"text", "string", "字符类型"},
		{"time", "string", "字符类型"},
		{"timestamp", "string", "日期时间型"},
		{"tinyint", "int", "mysql的TINYINT"},
		{"tinyint unsigned", "int", "无符号整型"},
		{"varchar", "string", "字符类型"},
		{"varchar2", "string", "字符类型"},
	}
	out := make([]SysItem, len(rows))
	for i, r := range rows {
		out[i] = SysItem{
			DictCode:  DictCodeHiveTypeMap,
			ItemKey:   r.src,
			ItemValue: r.dst,
			Remark:    r.remark,
			UpdatedAt: now,
		}
	}
	return out
}

func (s *sqlStore) insertSysDictIfAbsent(ctx context.Context, dict *SysDict) (bool, error) {
	var q string
	if s.dialect == dialectPostgres {
		q = `INSERT INTO sys_dicts (code, name, remark, updated_at)
			 VALUES ($1, $2, $3, $4) ON CONFLICT (code) DO NOTHING`
	} else {
		q = `INSERT OR IGNORE INTO sys_dicts (code, name, remark, updated_at)
			 VALUES (?, ?, ?, ?)`
	}
	res, err := s.db.ExecContext(ctx, q, dict.Code, dict.Name, dict.Remark, dict.UpdatedAt)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (s *sqlStore) ListSysDicts(ctx context.Context) ([]SysDict, error) {
	rows, err := s.db.QueryContext(ctx, s.rebind(
		`SELECT code, name, remark, updated_at FROM sys_dicts ORDER BY code ASC`,
	))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]SysDict, 0)
	for rows.Next() {
		var d SysDict
		if err := rows.Scan(&d.Code, &d.Name, &d.Remark, &d.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *sqlStore) UpsertSysDict(ctx context.Context, dict *SysDict) error {
	if dict.UpdatedAt == 0 {
		dict.UpdatedAt = time.Now().UnixMilli()
	}
	_, err := s.db.ExecContext(ctx, s.rebind(
		`INSERT INTO sys_dicts (code, name, remark, updated_at)
		 VALUES (?, ?, ?, ?)
		 ON CONFLICT (code) DO UPDATE SET
		   name = excluded.name,
		   remark = excluded.remark,
		   updated_at = excluded.updated_at`,
	), dict.Code, dict.Name, dict.Remark, dict.UpdatedAt)
	return err
}

func (s *sqlStore) replaceSysItemsForDict(ctx context.Context, dictCode int, items []SysItem) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, s.rebind(`DELETE FROM sys_items WHERE dict_code = ?`), dictCode); err != nil {
		return err
	}
	insertSQL := s.rebind(`
		INSERT INTO sys_items (dict_code, item_key, item_value, remark, updated_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (dict_code, item_key) DO UPDATE SET
		  item_value = excluded.item_value,
		  remark = excluded.remark,
		  updated_at = excluded.updated_at
	`)
	for i := range items {
		it := &items[i]
		ts := it.UpdatedAt
		if ts == 0 {
			ts = time.Now().UnixMilli()
		}
		if _, err := tx.ExecContext(ctx, insertSQL, dictCode, it.ItemKey, it.ItemValue, it.Remark, ts); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *sqlStore) ListSysItems(ctx context.Context, dictCode int) ([]SysItem, error) {
	rows, err := s.db.QueryContext(ctx, s.rebind(
		`SELECT dict_code, item_key, item_value, remark, updated_at
		 FROM sys_items WHERE dict_code = ? ORDER BY item_key ASC`,
	), dictCode)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]SysItem, 0)
	for rows.Next() {
		var it SysItem
		if err := rows.Scan(&it.DictCode, &it.ItemKey, &it.ItemValue, &it.Remark, &it.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

func (s *sqlStore) GetSysItem(ctx context.Context, dictCode int, itemKey string) (*SysItem, error) {
	var it SysItem
	err := s.db.QueryRowContext(ctx, s.rebind(
		`SELECT dict_code, item_key, item_value, remark, updated_at
		 FROM sys_items WHERE dict_code = ? AND item_key = ?`,
	), dictCode, itemKey).Scan(&it.DictCode, &it.ItemKey, &it.ItemValue, &it.Remark, &it.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &it, nil
}

func (s *sqlStore) UpsertSysItem(ctx context.Context, item *SysItem) error {
	if item.UpdatedAt == 0 {
		item.UpdatedAt = time.Now().UnixMilli()
	}
	_, err := s.db.ExecContext(ctx, s.rebind(
		`INSERT INTO sys_items (dict_code, item_key, item_value, remark, updated_at)
		 VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT (dict_code, item_key) DO UPDATE SET
		   item_value = excluded.item_value,
		   remark = excluded.remark,
		   updated_at = excluded.updated_at`,
	), item.DictCode, item.ItemKey, item.ItemValue, item.Remark, item.UpdatedAt)
	return err
}

func (s *sqlStore) InsertSysItemIfAbsent(ctx context.Context, item *SysItem) (bool, error) {
	if item.UpdatedAt == 0 {
		item.UpdatedAt = time.Now().UnixMilli()
	}
	var q string
	if s.dialect == dialectPostgres {
		q = `INSERT INTO sys_items (dict_code, item_key, item_value, remark, updated_at)
			 VALUES ($1, $2, $3, $4, $5) ON CONFLICT (dict_code, item_key) DO NOTHING`
	} else {
		q = `INSERT OR IGNORE INTO sys_items (dict_code, item_key, item_value, remark, updated_at)
			 VALUES (?, ?, ?, ?, ?)`
	}
	res, err := s.db.ExecContext(ctx, q, item.DictCode, item.ItemKey, item.ItemValue, item.Remark, item.UpdatedAt)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (s *sqlStore) DeleteSysItem(ctx context.Context, dictCode int, itemKey string) error {
	_, err := s.db.ExecContext(ctx, s.rebind(
		`DELETE FROM sys_items WHERE dict_code = ? AND item_key = ?`,
	), dictCode, itemKey)
	return err
}

func (s *sqlStore) FindLastCalendarDateOnOrBefore(ctx context.Context, dictCode int, dateCompact string) (string, error) {
	var val string
	err := s.db.QueryRowContext(ctx, s.rebind(
		`SELECT item_key FROM sys_items
		 WHERE dict_code = ? AND item_key <= ?
		 ORDER BY item_key DESC LIMIT 1`,
	), dictCode, dateCompact).Scan(&val)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return val, err
}

func (s *sqlStore) FindMaxCalendarDate(ctx context.Context, dictCode int) (string, error) {
	var val sql.NullString
	err := s.db.QueryRowContext(ctx, s.rebind(
		`SELECT MAX(item_key) FROM sys_items WHERE dict_code = ?`,
	), dictCode).Scan(&val)
	if err != nil || !val.Valid {
		return "", err
	}
	return val.String, nil
}

func (s *sqlStore) ListCalendarDatesBetween(ctx context.Context, dictCode int, fromCompact, toCompact string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, s.rebind(
		`SELECT item_key FROM sys_items
		 WHERE dict_code = ? AND item_key >= ? AND item_key <= ?
		 ORDER BY item_key ASC`,
	), dictCode, fromCompact, toCompact)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]string, 0)
	for rows.Next() {
		var d string
		if err := rows.Scan(&d); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *sqlStore) CreateDayCutRun(ctx context.Context, run *DayCutRun) error {
	details, err := json.Marshal(run.Details)
	if err != nil || len(run.Details) == 0 {
		details = []byte("[]")
	}
	_, err = s.db.ExecContext(ctx, s.rebind(
		`INSERT INTO day_cut_runs (
			id, biz_date, trigger_type, status, stage,
			tables_total, tables_refreshed, tables_changed, tables_skipped, tables_failed, contract_errors,
			error_message, details_json, started_at, finished_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
	),
		run.ID, run.BizDate, run.TriggerType, run.Status, run.Stage,
		run.TablesTotal, run.TablesRefreshed, run.TablesChanged, run.TablesSkipped, run.TablesFailed, run.ContractErrors,
		run.ErrorMessage, string(details), run.StartedAt, run.FinishedAt,
	)
	return err
}

func (s *sqlStore) UpdateDayCutRun(ctx context.Context, run *DayCutRun) error {
	details, err := json.Marshal(run.Details)
	if err != nil || len(run.Details) == 0 {
		details = []byte("[]")
	}
	_, err = s.db.ExecContext(ctx, s.rebind(
		`UPDATE day_cut_runs SET
			status = ?, stage = ?,
			tables_total = ?, tables_refreshed = ?, tables_changed = ?, tables_skipped = ?, tables_failed = ?, contract_errors = ?,
			error_message = ?, details_json = ?, finished_at = ?
		 WHERE id = ?`,
	),
		run.Status, run.Stage,
		run.TablesTotal, run.TablesRefreshed, run.TablesChanged, run.TablesSkipped, run.TablesFailed, run.ContractErrors,
		run.ErrorMessage, string(details), run.FinishedAt, run.ID,
	)
	return err
}

func (s *sqlStore) GetLatestDayCutRunForDate(ctx context.Context, bizDate string) (*DayCutRun, error) {
	row := s.db.QueryRowContext(ctx, s.rebind(
		`SELECT id, biz_date, trigger_type, status, stage,
			tables_total, tables_refreshed, tables_changed, tables_skipped, tables_failed, contract_errors,
			error_message, details_json, started_at, finished_at
		 FROM day_cut_runs WHERE biz_date = ? ORDER BY started_at DESC LIMIT 1`,
	), bizDate)
	return scanDayCutRun(row)
}

func (s *sqlStore) GetLatestSucceededDayCutRun(ctx context.Context, bizDate string) (*DayCutRun, error) {
	row := s.db.QueryRowContext(ctx, s.rebind(
		`SELECT id, biz_date, trigger_type, status, stage,
			tables_total, tables_refreshed, tables_changed, tables_skipped, tables_failed, contract_errors,
			error_message, details_json, started_at, finished_at
		 FROM day_cut_runs WHERE biz_date = ? AND status IN (?, ?) ORDER BY started_at DESC LIMIT 1`,
	), bizDate, DayCutStatusSuccess, DayCutStatusPartial)
	return scanDayCutRun(row)
}

func (s *sqlStore) HasSucceededDayCutRun(ctx context.Context, bizDate string) (bool, error) {
	var count int
	err := s.db.QueryRowContext(ctx, s.rebind(
		`SELECT COUNT(*) FROM day_cut_runs WHERE biz_date = ? AND status IN (?, ?)`,
	), bizDate, DayCutStatusSuccess, DayCutStatusPartial).Scan(&count)
	return count > 0, err
}

func (s *sqlStore) ListDayCutRuns(ctx context.Context, limit int) ([]DayCutRun, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, s.rebind(
		`SELECT id, biz_date, trigger_type, status, stage,
			tables_total, tables_refreshed, tables_changed, tables_skipped, tables_failed, contract_errors,
			error_message, details_json, started_at, finished_at
		 FROM day_cut_runs ORDER BY started_at DESC LIMIT ?`,
	), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]DayCutRun, 0)
	for rows.Next() {
		r, err := scanDayCutRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *r)
	}
	return out, rows.Err()
}

func scanDayCutRun(sc rowScanner) (*DayCutRun, error) {
	var r DayCutRun
	var detailsStr string
	err := sc.Scan(
		&r.ID, &r.BizDate, &r.TriggerType, &r.Status, &r.Stage,
		&r.TablesTotal, &r.TablesRefreshed, &r.TablesChanged, &r.TablesSkipped, &r.TablesFailed, &r.ContractErrors,
		&r.ErrorMessage, &detailsStr, &r.StartedAt, &r.FinishedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(detailsStr) != "" {
		_ = json.Unmarshal([]byte(detailsStr), &r.Details)
	}
	return &r, nil
}
