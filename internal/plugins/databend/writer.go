package databend

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

// WriterParam mirrors Addax databendwriter JSON configuration.
type WriterParam struct {
	Username         string               `json:"username"`
	Password         string               `json:"password"`
	Column           []string             `json:"column"`
	WriteMode        string               `json:"writeMode"`
	OnConflictColumn rdbms.StringList     `json:"onConflictColumn"`
	PreSQL           []string             `json:"preSql"`
	PostSQL          []string             `json:"postSql"`
	Session          []string             `json:"session"`
	BatchSize        int                  `json:"batchSize"`
	Connection       rdbms.ConnectionList `json:"connection"`
}

// Writer writes columnar batches into Databend via its HTTP SQL API.
type Writer struct {
	param     WriterParam
	client    *httpClient
	table     string
	columns   []string
	writeMode string // "insert" or "replace"
	conflict  []string
	batchSize int
}

func NewWriter() *Writer {
	return &Writer{}
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	if err := json.Unmarshal(raw, &w.param); err != nil {
		return fmt.Errorf("parse databend writer parameter: %w", err)
	}
	if len(w.param.Connection) == 0 || len(w.param.Connection[0].JDBCURL) == 0 {
		return fmt.Errorf("databend writer: connection.jdbcUrl is required")
	}
	if len(w.param.Connection[0].Table) == 0 {
		return fmt.Errorf("databend writer: connection.table is required")
	}
	w.table = strings.TrimSpace(w.param.Connection[0].Table[0])

	mode := strings.ToLower(strings.TrimSpace(w.param.WriteMode))
	if mode == "" {
		mode = "insert"
	}
	switch mode {
	case "insert":
		w.writeMode = "insert"
	case "replace":
		if len(w.param.OnConflictColumn) == 0 {
			return fmt.Errorf("databend writer: writeMode=replace requires onConflictColumn")
		}
		w.writeMode = "replace"
		w.conflict = w.param.OnConflictColumn
	default:
		return fmt.Errorf("databend writer: unsupported writeMode %q (use insert or replace)", w.param.WriteMode)
	}

	w.batchSize = w.param.BatchSize
	if w.batchSize <= 0 {
		w.batchSize = 1024
	}

	ep, err := parseDatabendEndpoint(w.param.Connection[0].JDBCURL[0])
	if err != nil {
		return fmt.Errorf("databend writer: %w", err)
	}
	w.client = newHTTPClient(ep, w.param.Username, w.param.Password)
	return nil
}

func (w *Writer) Prepare(ctx context.Context, schema *columnar.Schema) error {
	for _, s := range w.param.Session {
		if strings.TrimSpace(s) == "" {
			continue
		}
		if err := w.client.doQuery(ctx, s, nil); err != nil {
			return fmt.Errorf("databend writer session sql %q: %w", s, err)
		}
	}

	if err := w.resolveColumns(ctx, schema); err != nil {
		return err
	}

	quotedTable := quoteIdent(w.table)
	for _, sqlStr := range w.param.PreSQL {
		sqlStr = strings.TrimSpace(strings.ReplaceAll(sqlStr, "@table", quotedTable))
		if sqlStr == "" {
			continue
		}
		if err := w.client.doQuery(ctx, sqlStr, nil); err != nil {
			return fmt.Errorf("databend writer preSql %q: %w", sqlStr, err)
		}
	}
	return nil
}

func (w *Writer) resolveColumns(ctx context.Context, schema *columnar.Schema) error {
	if len(w.param.Column) > 0 && !(len(w.param.Column) == 1 && strings.TrimSpace(w.param.Column[0]) == "*") {
		w.columns = make([]string, len(w.param.Column))
		for i, c := range w.param.Column {
			w.columns[i] = strings.Trim(strings.TrimSpace(c), "`")
		}
		return nil
	}

	probeSQL := fmt.Sprintf("SELECT * FROM %s WHERE 1=0", quoteIdent(w.table))
	var cols []string
	err := w.client.doQuery(ctx, probeSQL, func(qr *queryResponse) error {
		if len(cols) == 0 && len(qr.Schema) > 0 {
			cols = make([]string, len(qr.Schema))
			for i, f := range qr.Schema {
				cols[i] = f.Name
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("databend writer resolve columns: %w", err)
	}
	if len(cols) == 0 && schema != nil {
		cols = make([]string, len(schema.Fields))
		for i, f := range schema.Fields {
			cols[i] = f.Name
		}
	}
	if len(cols) == 0 {
		return fmt.Errorf("databend writer: target table %q has no columns", w.table)
	}
	w.columns = cols
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	return &splitWriter{parent: w}, nil
}

func (w *Writer) CommitJob(ctx context.Context, _ []string) error {
	quotedTable := quoteIdent(w.table)
	for _, sqlStr := range w.param.PostSQL {
		sqlStr = strings.TrimSpace(strings.ReplaceAll(sqlStr, "@table", quotedTable))
		if sqlStr == "" {
			continue
		}
		if err := w.client.doQuery(ctx, sqlStr, nil); err != nil {
			return fmt.Errorf("databend writer postSql %q: %w", sqlStr, err)
		}
	}
	return nil
}

func (w *Writer) Close() error { return nil }

type splitWriter struct {
	parent *Writer
}

func (s *splitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	if batch.NumRows == 0 {
		return nil
	}
	if len(batch.Columns) < len(s.parent.columns) {
		return fmt.Errorf("databend writer: reader has %d columns, writer expects %d",
			len(batch.Columns), len(s.parent.columns))
	}

	for offset := 0; offset < batch.NumRows; offset += s.parent.batchSize {
		end := min(offset+s.parent.batchSize, batch.NumRows)
		stmt := s.parent.buildWriteSQL(batch, offset, end)
		if err := s.parent.client.doQuery(ctx, stmt, nil); err != nil {
			return fmt.Errorf("databend writer exec batch (%d rows): %w", end-offset, err)
		}
	}
	return nil
}

func (s *splitWriter) Commit(_ context.Context) error { return nil }
func (s *splitWriter) Abort(_ context.Context) error  { return nil }

func (w *Writer) buildWriteSQL(batch *columnar.Batch, start, end int) string {
	quotedCols := make([]string, len(w.columns))
	for i, c := range w.columns {
		quotedCols[i] = quoteIdent(c)
	}

	var sb strings.Builder
	if w.writeMode == "replace" {
		sb.WriteString("REPLACE INTO ")
		sb.WriteString(quoteIdent(w.table))
		sb.WriteString(" (")
		sb.WriteString(strings.Join(quotedCols, ", "))
		sb.WriteString(") ON (")
		quotedKeys := make([]string, len(w.conflict))
		for i, k := range w.conflict {
			quotedKeys[i] = quoteIdent(k)
		}
		sb.WriteString(strings.Join(quotedKeys, ", "))
		sb.WriteString(") VALUES ")
	} else {
		sb.WriteString("INSERT INTO ")
		sb.WriteString(quoteIdent(w.table))
		sb.WriteString(" (")
		sb.WriteString(strings.Join(quotedCols, ", "))
		sb.WriteString(") VALUES ")
	}

	numCols := len(w.columns)
	for row := start; row < end; row++ {
		if row > start {
			sb.WriteByte(',')
		}
		sb.WriteByte('(')
		for col := range numCols {
			if col > 0 {
				sb.WriteByte(',')
			}
			writeSQLLiteral(&sb, &batch.Columns[col], row)
		}
		sb.WriteByte(')')
	}
	return sb.String()
}

func writeSQLLiteral(sb *strings.Builder, cv *columnar.ColumnVector, row int) {
	if cv.IsNull(row) {
		sb.WriteString("NULL")
		return
	}
	switch cv.Type {
	case columnar.TypeLong:
		sb.WriteString(strconv.FormatInt(cv.Int64s[row], 10))
	case columnar.TypeDouble:
		sb.WriteString(strconv.FormatFloat(cv.Float64s[row], 'f', -1, 64))
	case columnar.TypeBool:
		if cv.Bools[row] {
			sb.WriteString("true")
		} else {
			sb.WriteString("false")
		}
	case columnar.TypeDate:
		sb.WriteByte('\'')
		sb.WriteString(time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02"))
		sb.WriteByte('\'')
	case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		t := time.UnixMicro(cv.Int64s[row]).UTC()
		sb.WriteByte('\'')
		if t.Nanosecond() == 0 {
			sb.WriteString(t.Format("2006-01-02 15:04:05"))
		} else {
			sb.WriteString(t.Format("2006-01-02 15:04:05.999999"))
		}
		sb.WriteByte('\'')
	case columnar.TypeBytes:
		sb.WriteString("X'")
		sb.WriteString(hex.EncodeToString(cv.BytesAt(row)))
		sb.WriteByte('\'')
	default:
		sb.WriteByte('\'')
		s := string(cv.BytesAt(row))
		s = strings.ReplaceAll(s, `\`, `\\`)
		s = strings.ReplaceAll(s, `'`, `''`)
		sb.WriteString(s)
		sb.WriteByte('\'')
	}
}
