package store

import (
	"context"
	"path/filepath"
	"testing"
)

func TestDictDefaultsAndLegacyBackfill(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "dict.db")

	// First open seeds default dicts and items.
	st, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	ctx := context.Background()
	sw, err := st.GetSysItem(ctx, DictCodeSystemConfig, SettingSwitchTime)
	if err != nil || sw.ItemValue != DefaultSwitchTime {
		t.Fatalf("expected default SWITCH_TIME=%s, got %+v (err=%v)", DefaultSwitchTime, sw, err)
	}
	r2h, err := st.GetSysItem(ctx, DictCodeJobTemplate, "R2H")
	if err != nil || r2h.ItemValue == "" {
		t.Fatalf("expected seeded R2H template, got %+v (err=%v)", r2h, err)
	}
	_ = st.Close()

	// Simulate an already-migrated DB containing legacy_sys_dict/legacy_sys_item
	// before upgrading: delete native rows, populate legacy tables, re-open.
	st2, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("reopen sqlite: %v", err)
	}
	for _, q := range []string{
		`DELETE FROM sys_items`,
		`DELETE FROM sys_dicts`,
		`CREATE TABLE legacy_sys_dict (code TEXT, name TEXT, classification TEXT, remark TEXT)`,
		`CREATE TABLE legacy_sys_item (dict_code TEXT, item_key TEXT, item_value TEXT, remark TEXT)`,
		`INSERT INTO legacy_sys_dict VALUES ('1000', '系统配置项开关', '', 'legacy')`,
		`INSERT INTO legacy_sys_item VALUES ('1000', 'SWITCH_TIME', '16:20', '切日时间')`,
		`INSERT INTO legacy_sys_item VALUES ('1021', '20261230', '20261230', 'trade')`,
	} {
		if _, err := st2.db.Exec(q); err != nil {
			t.Fatalf("exec %s: %v", q, err)
		}
	}
	_ = st2.Close()

	st3, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("reopen after legacy seed: %v", err)
	}
	defer st3.Close()

	sw, err = st3.GetSysItem(ctx, DictCodeSystemConfig, SettingSwitchTime)
	if err != nil || sw.ItemValue != "16:20" {
		t.Fatalf("expected backfilled SWITCH_TIME=16:20, got %+v (err=%v)", sw, err)
	}
	td, err := st3.FindLastCalendarDateOnOrBefore(ctx, DictCodeTradeDay, "20261231")
	if err != nil || td != "20261230" {
		t.Fatalf("expected backfilled trade date 20261230, got %q (err=%v)", td, err)
	}
	// Missing TIMEZONE should still be seeded by defaults.
	tz, err := st3.GetSysItem(ctx, DictCodeSystemConfig, SettingTimezone)
	if err != nil || tz.ItemValue != DefaultTimezone {
		t.Fatalf("expected seeded TIMEZONE=%s, got %+v (err=%v)", DefaultTimezone, tz, err)
	}
}
