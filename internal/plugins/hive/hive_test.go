package hive

import (
	"encoding/json"
	"strings"
	"testing"

	hivego "github.com/wgzhao/hive-go"

	"github.com/wgzhao/addax/internal/columnar"
)

func TestBuildDSN(t *testing.T) {
	d := &Dialect{FetchSize: 4096}

	dsn, err := d.BuildDSN("jdbc:hive2://127.0.0.1:10000/analytics;auth=NONE", "hive", "secret")
	if err != nil {
		t.Fatalf("BuildDSN failed: %v", err)
	}

	cfg, err := hivego.ParseDSN(dsn)
	if err != nil {
		t.Fatalf("hivego.ParseDSN(%q) failed: %v", dsn, err)
	}
	if cfg.Host != "127.0.0.1" || cfg.Port != 10000 || cfg.Database != "analytics" {
		t.Fatalf("unexpected parsed host/port/db: %+v", cfg)
	}
	if cfg.Username != "hive" || cfg.Password != "secret" {
		t.Fatalf("unexpected credentials: user=%q pass=%q", cfg.Username, cfg.Password)
	}
	if cfg.FetchSize != 4096 {
		t.Fatalf("expected fetchSize 4096, got %d", cfg.FetchSize)
	}
}

func TestBuildDSNHTTPAndRejectsKerberos(t *testing.T) {
	d := &Dialect{}

	dsn, err := d.BuildDSN("jdbc:hive2://hs2.internal:10001/default;transportMode=http;httpPath=cliservice;ssl=true", "u", "p")
	if err != nil {
		t.Fatalf("BuildDSN http failed: %v", err)
	}
	cfg, err := hivego.ParseDSN(dsn)
	if err != nil {
		t.Fatalf("ParseDSN failed: %v", err)
	}
	if cfg.Transport != hivego.TransportHTTP || cfg.HTTPPath != "cliservice" || !cfg.SSL {
		t.Fatalf("unexpected http config: %+v", cfg)
	}

	if _, err := d.BuildDSN("jdbc:hive2://hs2:10000/default;principal=hive/_HOST@EXAMPLE.COM", "hive", ""); err == nil {
		t.Fatalf("expected error for Kerberos principal in DSN")
	}
}

func TestReaderRejectsHaveKerberos(t *testing.T) {
	raw, _ := json.Marshal(map[string]any{
		"username":               "hive",
		"haveKerberos":           true,
		"kerberosPrincipal":      "hive@EXAMPLE.COM",
		"kerberosKeytabFilePath": "/etc/security/hive.keytab",
		"connection": map[string]any{
			"jdbcUrl": "jdbc:hive2://127.0.0.1:10000/default",
			"table":   []string{"t1"},
		},
	})
	rd := NewReader()
	err := rd.Init(raw)
	if err == nil || !strings.Contains(err.Error(), "Kerberos") {
		t.Fatalf("expected explicit Kerberos unsupported error, got: %v", err)
	}
}

func TestMapSQLType(t *testing.T) {
	d := &Dialect{}
	cases := map[string]columnar.DataType{
		"TINYINT":                        columnar.TypeLong,
		"SMALLINT":                       columnar.TypeLong,
		"INT":                            columnar.TypeLong,
		"BIGINT":                         columnar.TypeLong,
		"FLOAT":                          columnar.TypeDouble,
		"DOUBLE":                         columnar.TypeDouble,
		"BOOLEAN":                        columnar.TypeBool,
		"DATE":                           columnar.TypeDate,
		"TIMESTAMP":                      columnar.TypeTimestamp,
		"TIMESTAMP WITH LOCAL TIME ZONE": columnar.TypeTimestampTZ,
		"BINARY":                         columnar.TypeBytes,
		"DECIMAL(10,2)":                  columnar.TypeString,
		"VARCHAR(64)":                    columnar.TypeString,
		"STRING":                         columnar.TypeString,
		"ARRAY<STRING>":                  columnar.TypeString,
	}

	for dbType, want := range cases {
		if got := d.MapSQLType(dbType); got != want {
			t.Errorf("MapSQLType(%q) = %v, want %v", dbType, got, want)
		}
	}
}
