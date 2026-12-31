package hdfsplugin

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	hivego "github.com/wgzhao/hive-go"
	_ "github.com/wgzhao/hive-go/driver"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/fileformat"
	"github.com/wgzhao/addax/internal/spi"
)

type maxValueParam struct {
	readerRawParam
	URL            string          `json:"url"`
	JDBCURL        string          `json:"jdbcUrl"`
	Password       string          `json:"password"`
	HdfsPrefix     string          `json:"hdfsPrefix"`
	StorageFormat  string          `json:"storageFormat"`
	EnableKerberos config.FlexBool `json:"enableKerberos"`
}

func (p *maxValueParam) resolveHiveJDBCURL() string {
	if u := strings.TrimSpace(p.URL); u != "" {
		return u
	}
	return strings.TrimSpace(p.JDBCURL)
}

func (p *maxValueParam) resolveFileType() string {
	ft := strings.TrimSpace(p.FileType)
	if ft == "" {
		ft = strings.TrimSpace(p.StorageFormat)
	}
	if strings.EqualFold(ft, "textfile") {
		return "TEXT"
	}
	if ft == "" {
		return ""
	}
	return strings.ToUpper(ft)
}

// GetMaxValue implements spi.MaxValueReader for HDFS/Hive targets.
//
// When the target datasource configures a HiveServer2 JDBC URL (`url` or
// `jdbcUrl`), it executes `SELECT MAX(\`<col>\`) AS max_val FROM ...` via the
// pure-Go hive-go driver, matching addax-admin's HdfsTargetAdapter behavior.
// When no HiveServer2 URL is configured (pure HDFS or local file:// target),
// it scans the target directory's ORC/Parquet/CSV/Text files directly.
func (i *Introspector) GetMaxValue(ctx context.Context, rawParam json.RawMessage, req spi.MaxValueRequest) (any, error) {
	col := strings.TrimSpace(req.Column)
	table := strings.TrimSpace(req.Table)
	schema := strings.TrimSpace(req.Schema)
	if col == "" || table == "" {
		return nil, fmt.Errorf("hdfs max-value: table and column are required")
	}

	var p maxValueParam
	if len(strings.TrimSpace(string(rawParam))) > 0 {
		if err := json.Unmarshal(rawParam, &p); err != nil {
			return nil, fmt.Errorf("parse hdfs max-value parameter: %w", err)
		}
	}

	if jdbcURL := p.resolveHiveJDBCURL(); jdbcURL != "" {
		if p.HaveKerberos.Bool() || p.EnableKerberos.Bool() {
			return nil, fmt.Errorf("hdfs max-value: HiveServer2 Kerberos authentication is not supported by pure-Go hive-go driver")
		}
		return queryHiveMaxValue(ctx, jdbcURL, p.Username, p.Password, schema, table, col, req.PartitionFilter)
	}

	return i.scanHDFSMaxValue(ctx, rawParam, &p, schema, table, col, req.PartitionFilter)
}

func quoteHiveIdent(ident string) string {
	return "`" + strings.ReplaceAll(strings.TrimSpace(ident), "`", "``") + "`"
}

func buildHiveMaxValueSQL(schema, table, col, partitionFilter string) string {
	target := quoteHiveIdent(table)
	if strings.TrimSpace(schema) != "" {
		target = quoteHiveIdent(schema) + "." + target
	}
	q := fmt.Sprintf("SELECT MAX(%s) AS max_val FROM %s", quoteHiveIdent(col), target)
	if pf := strings.TrimSpace(partitionFilter); pf != "" {
		q += " WHERE " + pf
	}
	return q
}

func buildHiveDSN(jdbcURL, username, password string) (string, error) {
	raw := strings.TrimSpace(jdbcURL)
	if raw == "" {
		return "", fmt.Errorf("hive jdbcUrl is empty")
	}
	cfg, err := hivego.ParseDSN(raw)
	if err != nil {
		return "", fmt.Errorf("parse hive jdbcUrl %q: %w", jdbcURL, err)
	}
	var params []string
	if username != "" && cfg.Username == "" {
		params = append(params, "user="+url.QueryEscape(username))
	}
	if password != "" && cfg.Password == "" {
		params = append(params, "password="+url.QueryEscape(password))
	}
	if len(params) == 0 {
		return raw, nil
	}
	sep := "?"
	if strings.Contains(raw, "?") {
		sep = "&"
	}
	dsn := raw + sep + strings.Join(params, "&")
	if _, err := hivego.ParseDSN(dsn); err != nil {
		return "", fmt.Errorf("validate hive dsn: %w", err)
	}
	return dsn, nil
}

func queryHiveMaxValue(ctx context.Context, jdbcURL, username, password, schema, table, col, partitionFilter string) (any, error) {
	dsn, err := buildHiveDSN(jdbcURL, username, password)
	if err != nil {
		return nil, fmt.Errorf("hive max-value build dsn: %w", err)
	}
	db, err := sql.Open("hive", dsn)
	if err != nil {
		return nil, fmt.Errorf("hive max-value open db: %w", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	db.SetConnMaxLifetime(2 * time.Minute)

	q := buildHiveMaxValueSQL(schema, table, col, partitionFilter)
	var val any
	if err := db.QueryRowContext(ctx, q).Scan(&val); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("hive max-value query %q: %w", q, err)
	}
	return normalizeHiveMaxValue(val), nil
}

// normalizeHiveMaxValue matches addax-admin's HdfsTargetAdapter.queryMaxValue:
// NULL or numeric 0 means the partition holds no usable watermark yet.
func normalizeHiveMaxValue(val any) any {
	if val == nil {
		return nil
	}
	switch v := val.(type) {
	case int:
		if v == 0 {
			return nil
		}
		return v
	case int32:
		if v == 0 {
			return nil
		}
		return v
	case int64:
		if v == 0 {
			return nil
		}
		return v
	case uint64:
		if v == 0 {
			return nil
		}
		return v
	case float32:
		if v == 0 {
			return nil
		}
		return v
	case float64:
		if v == 0 {
			return nil
		}
		return v
	case []byte:
		s := strings.TrimSpace(string(v))
		if s == "" {
			return nil
		}
		return s
	case time.Time:
		return v.Format("2006-01-02 15:04:05")
	default:
		return v
	}
}

var eqClauseRe = regexp.MustCompile(`(?i)^\s*` + "`?" + `([a-zA-Z0-9_]+)` + "`?" + `\s*=\s*'([^']*)'\s*$`)

func parsePartitionSegments(partitionFilter string) []string {
	pf := strings.TrimSpace(partitionFilter)
	if pf == "" {
		return nil
	}
	parts := regexp.MustCompile(`(?i)\s+AND\s+`).Split(pf, -1)
	var segs []string
	for _, part := range parts {
		m := eqClauseRe.FindStringSubmatch(part)
		if len(m) == 3 {
			segs = append(segs, m[1]+"="+m[2])
		}
	}
	return segs
}

func (i *Introspector) scanHDFSMaxValue(
	ctx context.Context,
	rawParam json.RawMessage,
	p *maxValueParam,
	schema, table, col, partitionFilter string,
) (any, error) {
	fs, rp, err := i.open(rawParam)
	if err != nil {
		return nil, err
	}
	defer fs.Close()

	base := strings.TrimSpace(p.HdfsPrefix)
	if base == "" {
		base = resolveBasePath(rp)
	}
	targetDir := base
	if schema != "" {
		targetDir = path.Join(targetDir, schema)
	}
	targetDir = path.Join(targetDir, table)
	for _, seg := range parsePartitionSegments(partitionFilter) {
		targetDir = path.Join(targetDir, seg)
	}

	isLocal := strings.HasPrefix(strings.ToLower(strings.TrimSpace(p.DefaultFS)), "file://")
	files, err := resolveHDFSFiles(fs, isLocal, []string{targetDir})
	if err != nil {
		return nil, fmt.Errorf("hdfs max-value resolve %q: %w", targetDir, err)
	}
	if len(files) == 0 {
		return nil, nil
	}

	fileType := p.resolveFileType()
	delim := p.FieldDelimiter
	if delim == "" {
		delim = ","
	}
	skipHeader := p.SkipHeader.Bool()

	var tracker maxTracker
	for _, f := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ft := fileType
		if ft == "" {
			ft = inferFileTypeFromName(f)
		}
		switch ft {
		case "PARQUET", "ORC":
			if err := scanColumnarFileMax(ctx, fs, f, ft, col, &tracker); err != nil {
				return nil, fmt.Errorf("hdfs max-value scan %s: %w", f, err)
			}
		default:
			if err := scanDelimitedFileMax(ctx, fs, f, delim, ft, skipHeader || ft == "CSV", col, &tracker); err != nil {
				return nil, fmt.Errorf("hdfs max-value scan %s: %w", f, err)
			}
		}
	}
	if !tracker.hasVal {
		return nil, nil
	}
	return normalizeHiveMaxValue(tracker.val), nil
}

func inferFileTypeFromName(filePath string) string {
	lower := strings.ToLower(filePath)
	switch {
	case strings.HasSuffix(lower, ".parquet"):
		return "PARQUET"
	case strings.HasSuffix(lower, ".orc"):
		return "ORC"
	case strings.HasSuffix(lower, ".csv"):
		return "CSV"
	default:
		return "TEXT"
	}
}

func scanColumnarFileMax(ctx context.Context, fs hdfsFS, filePath, fileType, col string, tracker *maxTracker) error {
	rc, err := fs.Open(filePath)
	if err != nil {
		return err
	}
	defer rc.Close()

	data, err := io.ReadAll(rc)
	if err != nil {
		return err
	}
	ra := bytes.NewReader(data)
	var schema *columnar.Schema
	if fileType == "PARQUET" {
		schema, err = fileformat.InferParquetSchema(ra, int64(len(data)))
	} else {
		schema, err = fileformat.InferORCSchema(ra, int64(len(data)))
	}
	if err != nil {
		return err
	}
	colIdx := -1
	for i, f := range schema.Fields {
		if strings.EqualFold(strings.TrimSpace(f.Name), col) {
			colIdx = i
			break
		}
	}
	if colIdx < 0 {
		return fmt.Errorf("column %q not found in %s", col, filePath)
	}

	pool := columnar.NewBoundedPool(schema, 4096, 4)
	sink := &maxValueSink{colIdx: colIdx, tracker: tracker, pool: pool}
	if fileType == "PARQUET" {
		return fileformat.ReadParquet(ctx, ra, int64(len(data)), filePath, schema, pool, sink)
	}
	return fileformat.ReadORC(ctx, ra, int64(len(data)), filePath, schema, pool, sink)
}

type maxValueSink struct {
	colIdx  int
	tracker *maxTracker
	pool    *columnar.BoundedPool
}

func (s *maxValueSink) Send(_ context.Context, batch *columnar.Batch) error {
	defer s.pool.Release(batch)
	cv := &batch.Columns[s.colIdx]
	for r := 0; r < batch.NumRows; r++ {
		if cv.IsNull(r) {
			continue
		}
		switch cv.Type {
		case columnar.TypeLong:
			s.tracker.observe(cv.Int64s[r])
		case columnar.TypeDouble:
			s.tracker.observe(cv.Float64s[r])
		case columnar.TypeString:
			s.tracker.observe(string(cv.BytesAt(r)))
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			s.tracker.observe(time.UnixMicro(cv.Int64s[r]).UTC().Format("2006-01-02 15:04:05"))
		}
	}
	return nil
}

func scanDelimitedFileMax(
	ctx context.Context,
	fs hdfsFS,
	filePath, delim, fileType string,
	hasHeader bool,
	col string,
	tracker *maxTracker,
) error {
	raw, err := fs.Open(filePath)
	if err != nil {
		return err
	}
	defer raw.Close()

	rc, err := wrapMaybeGzip(raw, filePath, "")
	if err != nil {
		return err
	}
	defer rc.Close()

	recReader := newRecordReader(rc, delim, fileType)
	colIdx := -1
	if hasHeader {
		hdr, err := recReader.Read()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		for i, h := range hdr {
			if strings.EqualFold(strings.TrimSpace(strings.TrimPrefix(h, "\ufeff")), col) {
				colIdx = i
				break
			}
		}
		if colIdx < 0 {
			return fmt.Errorf("column %q not found in header of %s", col, filePath)
		}
	} else {
		colIdx = 0
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec, err := recReader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if colIdx < 0 || colIdx >= len(rec) {
			continue
		}
		v := strings.TrimSpace(rec[colIdx])
		if v == "" {
			continue
		}
		tracker.observe(v)
	}
	return nil
}

type maxTracker struct {
	hasVal bool
	val    any
}

func (t *maxTracker) observe(cand any) {
	if cand == nil {
		return
	}
	if !t.hasVal {
		t.hasVal = true
		t.val = cand
		return
	}
	if compareMaxCandidates(cand, t.val) > 0 {
		t.val = cand
	}
}

func compareMaxCandidates(a, b any) int {
	sa := strings.TrimSpace(fmt.Sprint(a))
	sb := strings.TrimSpace(fmt.Sprint(b))
	if ia, errA := strconv.ParseInt(sa, 10, 64); errA == nil {
		if ib, errB := strconv.ParseInt(sb, 10, 64); errB == nil {
			switch {
			case ia < ib:
				return -1
			case ia > ib:
				return 1
			default:
				return 0
			}
		}
	}
	if fa, okA := new(big.Float).SetString(sa); okA {
		if fb, okB := new(big.Float).SetString(sb); okB {
			return fa.Cmp(fb)
		}
	}
	return strings.Compare(sa, sb)
}
