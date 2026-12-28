package clickhouse

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
)

func TestBuildDSN(t *testing.T) {
	d := &Dialect{}

	tests := []struct {
		name     string
		jdbc     string
		user     string
		pass     string
		wantPart []string
	}{
		{
			name:     "jdbc http default port",
			jdbc:     "jdbc:clickhouse://127.0.0.1/addax_e2e",
			user:     "addax",
			pass:     "pw",
			wantPart: []string{"http://addax:pw@127.0.0.1:8123/addax_e2e"},
		},
		{
			name:     "jdbc custom http port",
			jdbc:     "jdbc:clickhouse://127.0.0.1:18123/addax_e2e",
			user:     "addax",
			pass:     "addax_pw",
			wantPart: []string{"http://addax:addax_pw@127.0.0.1:18123/addax_e2e"},
		},
		{
			name:     "jdbc https explicit",
			jdbc:     "jdbc:clickhouse:https://ch.internal:8443/prod",
			user:     "u",
			pass:     "p",
			wantPart: []string{"https://u:p@ch.internal:8443/prod"},
		},
		{
			name:     "jdbc native port 9000",
			jdbc:     "jdbc:clickhouse://10.0.0.1:9000/default",
			user:     "default",
			pass:     "",
			wantPart: []string{"clickhouse://default:@10.0.0.1:9000/default"},
		},
		{
			name:     "native clickhouse scheme",
			jdbc:     "clickhouse://10.0.0.2:9000/analytics",
			user:     "u",
			pass:     "p",
			wantPart: []string{"clickhouse://u:p@10.0.0.2:9000/analytics"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := d.BuildDSN(tc.jdbc, tc.user, tc.pass)
			if err != nil {
				t.Fatalf("BuildDSN(%q) error: %v", tc.jdbc, err)
			}
			for _, part := range tc.wantPart {
				if !strings.Contains(got, part) {
					t.Fatalf("BuildDSN(%q) = %q, want substring %q", tc.jdbc, got, part)
				}
			}
		})
	}
}

func TestMapSQLType(t *testing.T) {
	d := &Dialect{}
	cases := map[string]columnar.DataType{
		"Int64":                            columnar.TypeLong,
		"Nullable(UInt32)":                 columnar.TypeLong,
		"Float64":                          columnar.TypeDouble,
		"Nullable(Bool)":                   columnar.TypeBool,
		"Nullable(Date)":                   columnar.TypeDate,
		"Date32":                           columnar.TypeDate,
		"DateTime":                         columnar.TypeTimestamp,
		"Nullable(DateTime('UTC'))":        columnar.TypeTimestampTZ,
		"DateTime64(3)":                    columnar.TypeTimestamp,
		"DateTime64(6, 'Asia/Shanghai')":   columnar.TypeTimestampTZ,
		"Nullable(Decimal(10, 2))":         columnar.TypeString,
		"LowCardinality(Nullable(String))": columnar.TypeString,
		"UUID":                             columnar.TypeString,
	}

	for dbType, want := range cases {
		if got := d.MapSQLType(dbType); got != want {
			t.Errorf("MapSQLType(%q) = %v, want %v", dbType, got, want)
		}
	}
}

func TestBuildInsertSQL(t *testing.T) {
	d := &Dialect{}
	sqlStr, err := d.BuildInsertSQL("e2e_src", []string{"id", "name"}, 2, rdbms.WriteMode{Kind: rdbms.WriteModeInsert})
	if err != nil {
		t.Fatalf("BuildInsertSQL: %v", err)
	}
	want := "INSERT INTO `e2e_src` (`id`, `name`) VALUES (?,?),(?,?)"
	if sqlStr != want {
		t.Fatalf("got %q, want %q", sqlStr, want)
	}

	if _, err := d.BuildInsertSQL("e2e_src", []string{"id"}, 1, rdbms.WriteMode{Kind: rdbms.WriteModeReplace}); err == nil {
		t.Fatalf("expected error for unsupported writeMode=replace")
	}
}

// mockCHDriver simulates ClickHouse HTTP where DESCRIBE returns column rows
// while SELECT ... WHERE 1=0 would return 0 columns.
type mockCHDriver struct {
	mu           sync.Mutex
	execLog      []string
	queryLog     []string
	describeRows [][]driver.Value
}

func (m *mockCHDriver) Open(_ string) (driver.Conn, error) {
	return &mockCHConn{drv: m}, nil
}

type mockCHConn struct{ drv *mockCHDriver }

func (c *mockCHConn) Prepare(query string) (driver.Stmt, error) {
	return &mockCHStmt{query: query}, nil
}
func (c *mockCHConn) Close() error                 { return nil }
func (c *mockCHConn) Begin() (driver.Tx, error)    { return &mockCHTx{}, nil }
func (c *mockCHConn) Ping(_ context.Context) error { return nil }

func (c *mockCHConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.drv.mu.Lock()
	c.drv.execLog = append(c.drv.execLog, query)
	c.drv.mu.Unlock()
	return driver.RowsAffected(0), nil
}

func (c *mockCHConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	c.drv.mu.Lock()
	c.drv.queryLog = append(c.drv.queryLog, query)
	rows := c.drv.describeRows
	c.drv.mu.Unlock()
	if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(query)), "DESCRIBE") {
		return &mockCHRows{
			cols: []string{"name", "type", "default_type", "default_expression", "comment", "codec_expression", "ttl_expression"},
			data: rows,
		}, nil
	}
	return &mockCHRows{cols: nil, data: nil}, nil
}

type mockCHStmt struct{ query string }

func (s *mockCHStmt) Close() error  { return nil }
func (s *mockCHStmt) NumInput() int { return -1 }
func (s *mockCHStmt) Exec(_ []driver.Value) (driver.Result, error) {
	return driver.RowsAffected(1), nil
}
func (s *mockCHStmt) Query(_ []driver.Value) (driver.Rows, error) { return &mockCHRows{}, nil }

type mockCHTx struct{}

func (t *mockCHTx) Commit() error   { return nil }
func (t *mockCHTx) Rollback() error { return nil }

type mockCHRows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *mockCHRows) Columns() []string { return r.cols }
func (r *mockCHRows) Close() error      { return nil }
func (r *mockCHRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func TestDescribeSchemaDiscoveryAndPreSQLOrder(t *testing.T) {
	drv := &mockCHDriver{
		describeRows: [][]driver.Value{
			{"id", "Int64", "", "", "", "", ""},
			{"name", "Nullable(String)", "", "", "", "", ""},
			{"score", "Float64", "", "", "", "", ""},
			{"active", "Nullable(Bool)", "", "", "", "", ""},
			{"computed", "Int64", "MATERIALIZED", "id * 2", "", "", ""},
		},
	}
	const mockDriverName = "clickhouse_mock_describe"
	sql.Register(mockDriverName, drv)

	// Verify Writer runs PreSQL before DESCRIBE TABLE and skips MATERIALIZED columns.
	wr := &Writer{dialect: &Dialect{}, driverName: mockDriverName}
	wParam, _ := json.Marshal(map[string]any{
		"username": "default",
		"column":   []string{"*"},
		"preSql":   []string{"CREATE TABLE IF NOT EXISTS @table (id Int64) ENGINE = Memory"},
		"connection": map[string]any{
			"jdbcUrl": "jdbc:clickhouse://127.0.0.1:8123/default",
			"table":   []string{"_addax_ch_test"},
		},
	})
	if err := wr.Init(wParam, "job-ch"); err != nil {
		t.Fatalf("Writer.Init: %v", err)
	}
	defer wr.Close()
	if err := wr.Prepare(context.Background(), nil); err != nil {
		t.Fatalf("Writer.Prepare: %v", err)
	}
	if len(drv.execLog) != 1 || !strings.Contains(drv.execLog[0], "CREATE TABLE IF NOT EXISTS `_addax_ch_test`") {
		t.Fatalf("expected preSql executed, got: %v", drv.execLog)
	}
	wantCols := []string{"id", "name", "score", "active"}
	if len(wr.columns) != len(wantCols) {
		t.Fatalf("Writer resolved columns = %v, want %v", wr.columns, wantCols)
	}
	for i, want := range wantCols {
		if wr.columns[i] != want {
			t.Fatalf("Writer column[%d] = %q, want %q", i, wr.columns[i], want)
		}
	}

	// Verify Reader discovers schema via DESCRIBE TABLE / DESCRIBE (SELECT ...).
	rd := &Reader{dialect: &Dialect{}, driverName: mockDriverName}
	rParam, _ := json.Marshal(map[string]any{
		"username": "default",
		"column":   []string{"id", "name", "score", "active"},
		"connection": map[string]any{
			"jdbcUrl": "jdbc:clickhouse://127.0.0.1:8123/default",
			"table":   []string{"_addax_ch_test"},
		},
	})
	if err := rd.Init(rParam); err != nil {
		t.Fatalf("Reader.Init: %v", err)
	}
	defer rd.Close()
	if len(rd.Schema().Fields) != 5 {
		t.Fatalf("unexpected reader schema fields: %+v", rd.Schema().Fields)
	}
	if rd.Schema().Fields[0].Type != columnar.TypeLong || rd.Schema().Fields[3].Type != columnar.TypeBool {
		t.Fatalf("unexpected mapped types: %+v", rd.Schema().Fields)
	}
}

func TestCoerceClickHouseValueDecimal(t *testing.T) {
	if got := coerceClickHouseValue(12.34, "Decimal(10, 2)"); got != "12.34" {
		t.Fatalf("float64 -> Decimal: got %#v, want \"12.34\"", got)
	}
	if got := coerceClickHouseValue(0.0, "Nullable(Decimal(10, 2))"); got != "0" {
		t.Fatalf("float64 -> Nullable(Decimal): got %#v, want \"0\"", got)
	}
	if got := coerceClickHouseValue(int64(42), "Decimal64(2)"); got != "42" {
		t.Fatalf("int64 -> Decimal64: got %#v, want \"42\"", got)
	}
	if got := coerceClickHouseValue(12.34, "Float64"); got != 12.34 {
		t.Fatalf("float64 -> Float64 should stay float64, got %#v", got)
	}
	if got := coerceClickHouseValue(nil, "Nullable(Decimal(10, 2))"); got != nil {
		t.Fatalf("nil should stay nil, got %#v", got)
	}
}

type stubFixedDecimal struct{ s string }

func (d stubFixedDecimal) StringFixed(places int32) string {
	return d.s + ":" + strconv.Itoa(int(places))
}

func TestParseClickHouseDecimalScaleAndReadFormatting(t *testing.T) {
	cases := map[string]int32{
		"Decimal(10, 2)":           2,
		"Nullable(Decimal(18, 4))": 4,
		"Decimal64(3)":             3,
		"Nullable(Decimal128(0))":  0,
		"Float64":                  -1,
		"String":                   -1,
	}
	for typ, want := range cases {
		if got := parseClickHouseDecimalScale(typ); got != want {
			t.Errorf("parseClickHouseDecimalScale(%q) = %d, want %d", typ, got, want)
		}
	}

	cv := columnar.NewColumnVector(columnar.TypeString, 6)
	appendClickHouseValue(&cv, stubFixedDecimal{s: "0"}, 2)
	appendClickHouseValue(&cv, "0", 2)
	appendClickHouseValue(&cv, "-5", 2)
	appendClickHouseValue(&cv, "1.2", 2)
	appendClickHouseValue(&cv, []byte("0.0"), 2)
	appendClickHouseValue(&cv, "123.45", 2)
	wants := []string{"0:2", "0.00", "-5.00", "1.20", "0.00", "123.45"}
	for i, want := range wants {
		if got := string(cv.BytesAt(i)); got != want {
			t.Fatalf("row %d: got %q, want %q", i, got, want)
		}
	}
}
