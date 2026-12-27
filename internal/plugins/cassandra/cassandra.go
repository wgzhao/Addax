package cassandra

import (
	"context"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/gocql/gocql"
	"gopkg.in/inf.v0"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("cassandrareader", func() spi.Reader {
		return &Reader{}
	})
	spi.RegisterWriter("cassandrawriter", func() spi.Writer {
		return &Writer{}
	})
}

type clusterParams struct {
	Hosts              []string
	Port               int
	Username           string
	Password           string
	UseSSL             bool
	Keyspace           string
	Consistency        gocql.Consistency
	ConnectionsPerHost int
}

func parseHosts(raw json.RawMessage) ([]string, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, fmt.Errorf("host is required")
	}
	var out []string
	var single string
	if err := json.Unmarshal(raw, &single); err == nil {
		for _, p := range strings.Split(single, ",") {
			if s := strings.TrimSpace(p); s != "" {
				out = append(out, s)
			}
		}
	} else {
		var list []string
		if err := json.Unmarshal(raw, &list); err != nil {
			return nil, fmt.Errorf("parse host: %w", err)
		}
		for _, item := range list {
			for _, p := range strings.Split(item, ",") {
				if s := strings.TrimSpace(p); s != "" {
					out = append(out, s)
				}
			}
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("host is required")
	}
	return out, nil
}

func parseConsistency(s string) (gocql.Consistency, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "", "LOCAL_QUORUM":
		return gocql.LocalQuorum, nil
	case "ANY":
		return gocql.Any, nil
	case "ONE":
		return gocql.One, nil
	case "TWO":
		return gocql.Two, nil
	case "THREE":
		return gocql.Three, nil
	case "QUORUM":
		return gocql.Quorum, nil
	case "ALL":
		return gocql.All, nil
	case "EACH_QUORUM":
		return gocql.EachQuorum, nil
	case "LOCAL_ONE":
		return gocql.LocalOne, nil
	default:
		return gocql.LocalQuorum, fmt.Errorf("unsupported consistencyLevel %q", s)
	}
}

func openSession(cfg clusterParams) (*gocql.Session, error) {
	cluster := gocql.NewCluster(cfg.Hosts...)
	cluster.Port = cfg.Port
	cluster.Keyspace = cfg.Keyspace
	cluster.Consistency = cfg.Consistency
	cluster.Timeout = 30 * time.Second
	cluster.ConnectTimeout = 30 * time.Second
	if cfg.ConnectionsPerHost > 0 {
		cluster.NumConns = cfg.ConnectionsPerHost
	}
	if cfg.Username != "" {
		cluster.Authenticator = gocql.PasswordAuthenticator{
			Username: cfg.Username,
			Password: cfg.Password,
		}
	}
	if cfg.UseSSL {
		cluster.SslOpts = &gocql.SslOptions{
			Config: &tls.Config{MinVersion: tls.VersionTLS12},
		}
	}
	return cluster.CreateSession()
}

type readerParam struct {
	Host             json.RawMessage `json:"host"`
	Port             int             `json:"port"`
	Username         string          `json:"username"`
	Password         string          `json:"password"`
	UseSSL           config.FlexBool `json:"useSSL"`
	Keyspace         string          `json:"keyspace"`
	Table            string          `json:"table"`
	Column           []string        `json:"column"`
	Where            string          `json:"where"`
	AllowFiltering   config.FlexBool `json:"allowFiltering"`
	ConsistencyLevel string          `json:"consistencyLevel"`
	ConsistancyLevel string          `json:"consistancyLevel"`
}

type Reader struct {
	cluster        clusterParams
	table          string
	columns        []string
	where          string
	allowFiltering bool
	schema         *columnar.Schema
	session        *gocql.Session
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse cassandrareader parameter: %w", err)
	}
	hosts, err := parseHosts(p.Host)
	if err != nil {
		return fmt.Errorf("cassandrareader: %w", err)
	}
	if strings.TrimSpace(p.Keyspace) == "" {
		return fmt.Errorf("cassandrareader: keyspace is required")
	}
	if strings.TrimSpace(p.Table) == "" {
		return fmt.Errorf("cassandrareader: table is required")
	}
	if len(p.Column) == 0 {
		return fmt.Errorf("cassandrareader: column is required")
	}

	consStr := p.ConsistencyLevel
	if consStr == "" {
		consStr = p.ConsistancyLevel
	}
	cons, err := parseConsistency(consStr)
	if err != nil {
		return fmt.Errorf("cassandrareader: %w", err)
	}

	port := p.Port
	if port <= 0 {
		port = 9042
	}

	cols := make([]string, 0, len(p.Column))
	fields := make([]columnar.Field, 0, len(p.Column))
	for i, c := range p.Column {
		name := strings.TrimSpace(c)
		if name == "" {
			return fmt.Errorf("cassandrareader: column[%d] is empty", i)
		}
		cols = append(cols, name)
		fields = append(fields, columnar.Field{Name: name, Type: columnar.TypeString})
	}

	r.cluster = clusterParams{
		Hosts:       hosts,
		Port:        port,
		Username:    strings.TrimSpace(p.Username),
		Password:    p.Password,
		UseSSL:      p.UseSSL.Bool(),
		Keyspace:    strings.TrimSpace(p.Keyspace),
		Consistency: cons,
	}
	r.table = strings.TrimSpace(p.Table)
	r.columns = cols
	r.where = strings.TrimSpace(p.Where)
	r.allowFiltering = p.AllowFiltering.Bool()
	r.schema = &columnar.Schema{Fields: fields}
	return nil
}

func (r *Reader) buildSelectCQL() string {
	var b strings.Builder
	b.WriteString("SELECT ")
	b.WriteString(strings.Join(r.columns, ", "))
	b.WriteString(" FROM ")
	b.WriteString(r.cluster.Keyspace)
	b.WriteByte('.')
	b.WriteString(r.table)
	if r.where != "" {
		b.WriteString(" WHERE ")
		b.WriteString(r.where)
	}
	if r.allowFiltering {
		b.WriteString(" ALLOW FILTERING")
	}
	return b.String()
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

func (r *Reader) Plan(_ int) ([]spi.Split, error) {
	return []spi.Split{{ID: "cassandra-0", Payload: json.RawMessage(`{}`)}}, nil
}

func (r *Reader) ReadSplit(
	ctx context.Context,
	sp spi.Split,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	if r.session == nil {
		sess, err := openSession(r.cluster)
		if err != nil {
			return fmt.Errorf("cassandrareader: connect: %w", err)
		}
		r.session = sess
	}

	iter := r.session.Query(r.buildSelectCQL()).WithContext(ctx).PageSize(2048).Iter()
	defer iter.Close()

	batch, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	batch.SplitID = sp.ID
	maxRows := pool.BatchSize()
	defer func() {
		if batch != nil {
			pool.Release(batch)
		}
	}()

	rowData, err := iter.RowData()
	if err != nil {
		return fmt.Errorf("cassandrareader: row metadata: %w", err)
	}
	// RowData's default scan targets are *T, so gocql writes NULL as the Go zero
	// value and loses the distinction. Scan through an extra pointer level (**T)
	// so NULL surfaces as a nil pointer for every column type.
	nullableDests := make([]interface{}, len(rowData.Values))
	for i, v := range rowData.Values {
		nullableDests[i] = reflect.New(reflect.TypeOf(v)).Interface()
	}
	for iter.Scan(nullableDests...) {
		for colIdx := range r.columns {
			if colIdx >= len(nullableDests) {
				batch.Columns[colIdx].AppendNull()
				continue
			}
			val := reflect.ValueOf(nullableDests[colIdx]).Elem().Interface()
			s, isNull := formatCQLValue(val)
			if isNull {
				batch.Columns[colIdx].AppendNull()
			} else {
				batch.Columns[colIdx].AppendString(s)
			}
		}
		batch.NumRows++
		if batch.NumRows >= maxRows {
			batch.RecomputeBytes()
			if err := sink.Send(ctx, batch); err != nil {
				return err
			}
			batch, err = pool.Acquire(ctx)
			if err != nil {
				return err
			}
			batch.SplitID = sp.ID
		}
	}

	if err := iter.Close(); err != nil {
		return fmt.Errorf("cassandrareader: iterator error: %w", err)
	}
	if batch != nil && batch.NumRows > 0 {
		batch.RecomputeBytes()
		if err := sink.Send(ctx, batch); err != nil {
			return err
		}
		batch = nil
	}
	return nil
}

func (r *Reader) Close() error {
	if r.session != nil {
		r.session.Close()
	}
	return nil
}

func formatCQLValue(v any) (string, bool) {
	if v == nil {
		return "", true
	}
	switch val := v.(type) {
	case *string:
		if val == nil {
			return "", true
		}
		return *val, false
	case *int:
		if val == nil {
			return "", true
		}
		return strconv.Itoa(*val), false
	case *int8:
		if val == nil {
			return "", true
		}
		return strconv.FormatInt(int64(*val), 10), false
	case *int16:
		if val == nil {
			return "", true
		}
		return strconv.FormatInt(int64(*val), 10), false
	case *int32:
		if val == nil {
			return "", true
		}
		return strconv.FormatInt(int64(*val), 10), false
	case *int64:
		if val == nil {
			return "", true
		}
		return strconv.FormatInt(*val, 10), false
	case *float32:
		if val == nil {
			return "", true
		}
		return strconv.FormatFloat(float64(*val), 'f', -1, 32), false
	case *float64:
		if val == nil {
			return "", true
		}
		return strconv.FormatFloat(*val, 'f', -1, 64), false
	case *bool:
		if val == nil {
			return "", true
		}
		return strconv.FormatBool(*val), false
	case *time.Time:
		if val == nil || val.IsZero() {
			return "", true
		}
		return val.UTC().Format(time.RFC3339Nano), false
	case *[]byte:
		if val == nil {
			return "", true
		}
		return hex.EncodeToString(*val), false
	case *gocql.UUID:
		if val == nil {
			return "", true
		}
		return val.String(), false
	case **inf.Dec:
		if val == nil || *val == nil {
			return "", true
		}
		return (*val).String(), false
	case **big.Int:
		if val == nil || *val == nil {
			return "", true
		}
		return (*val).String(), false
	case *net.IP:
		if val == nil || len(*val) == 0 {
			return "", true
		}
		return val.String(), false
	default:
		b, err := json.Marshal(val)
		if err == nil {
			return string(b), false
		}
		return fmt.Sprintf("%v", val), false
	}
}

type writerParam struct {
	Host               json.RawMessage `json:"host"`
	Port               int             `json:"port"`
	Username           string          `json:"username"`
	Password           string          `json:"password"`
	UseSSL             config.FlexBool `json:"useSSL"`
	ConnectionsPerHost int             `json:"connectionsPerHost"`
	Keyspace           string          `json:"keyspace"`
	Table              string          `json:"table"`
	Column             []string        `json:"column"`
	ConsistencyLevel   string          `json:"consistencyLevel"`
	ConsistancyLevel   string          `json:"consistancyLevel"`
	BatchSize          int             `json:"batchSize"`
}

type Writer struct {
	cluster      clusterParams
	table        string
	columns      []string
	writeTimeIdx int
	batchSize    int
	insertCQL    string
	session      *gocql.Session
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	var p writerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse cassandrawriter parameter: %w", err)
	}
	hosts, err := parseHosts(p.Host)
	if err != nil {
		return fmt.Errorf("cassandrawriter: %w", err)
	}
	if strings.TrimSpace(p.Keyspace) == "" {
		return fmt.Errorf("cassandrawriter: keyspace is required")
	}
	if strings.TrimSpace(p.Table) == "" {
		return fmt.Errorf("cassandrawriter: table is required")
	}
	if len(p.Column) == 0 {
		return fmt.Errorf("cassandrawriter: column is required")
	}

	consStr := p.ConsistencyLevel
	if consStr == "" {
		consStr = p.ConsistancyLevel
	}
	cons, err := parseConsistency(consStr)
	if err != nil {
		return fmt.Errorf("cassandrawriter: %w", err)
	}

	port := p.Port
	if port <= 0 {
		port = 9042
	}
	batchSize := p.BatchSize
	if batchSize <= 0 {
		batchSize = 1
	}
	if batchSize > 65535 {
		return fmt.Errorf("cassandrawriter: batchSize %d exceeds 65535", batchSize)
	}

	writeTimeIdx := -1
	cols := make([]string, 0, len(p.Column))
	for i, c := range p.Column {
		name := strings.TrimSpace(c)
		if name == "" {
			return fmt.Errorf("cassandrawriter: column[%d] is empty", i)
		}
		if strings.EqualFold(name, "writetime()") {
			writeTimeIdx = i
			continue
		}
		cols = append(cols, name)
	}
	if len(cols) == 0 {
		return fmt.Errorf("cassandrawriter: at least one data column is required")
	}

	w.cluster = clusterParams{
		Hosts:              hosts,
		Port:               port,
		Username:           strings.TrimSpace(p.Username),
		Password:           p.Password,
		UseSSL:             p.UseSSL.Bool(),
		Keyspace:           strings.TrimSpace(p.Keyspace),
		Consistency:        cons,
		ConnectionsPerHost: p.ConnectionsPerHost,
	}
	w.table = strings.TrimSpace(p.Table)
	w.columns = cols
	w.writeTimeIdx = writeTimeIdx
	w.batchSize = batchSize
	w.insertCQL = w.buildInsertCQL()
	return nil
}

func (w *Writer) buildInsertCQL() string {
	placeholders := make([]string, len(w.columns))
	for i := range placeholders {
		placeholders[i] = "?"
	}
	cql := fmt.Sprintf("INSERT INTO %s.%s (%s) VALUES (%s)",
		w.cluster.Keyspace, w.table, strings.Join(w.columns, ", "), strings.Join(placeholders, ", "))
	if w.writeTimeIdx >= 0 {
		cql += " USING TIMESTAMP ?"
	}
	return cql
}

func (w *Writer) Prepare(_ context.Context, schema *columnar.Schema) error {
	expectedCols := len(w.columns)
	if w.writeTimeIdx >= 0 {
		expectedCols++
	}
	if schema != nil && len(schema.Fields) != expectedCols {
		return fmt.Errorf("cassandrawriter: schema has %d columns, writer configured %d",
			len(schema.Fields), expectedCols)
	}
	sess, err := openSession(w.cluster)
	if err != nil {
		return fmt.Errorf("cassandrawriter: connect: %w", err)
	}
	w.session = sess
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	return &cassandraSplitWriter{parent: w}, nil
}

func (w *Writer) CommitJob(_ context.Context, _ []string) error {
	return nil
}

func (w *Writer) Close() error {
	if w.session != nil {
		w.session.Close()
	}
	return nil
}

type cassandraSplitWriter struct {
	parent  *Writer
	pending [][]any
}

func (s *cassandraSplitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	for row := range batch.NumRows {
		args := make([]any, 0, len(batch.Columns))
		var tsArg any
		for i := range batch.Columns {
			val := extractCQLArg(&batch.Columns[i], row)
			if i == s.parent.writeTimeIdx {
				tsArg = val
				continue
			}
			args = append(args, val)
		}
		if s.parent.writeTimeIdx >= 0 {
			args = append(args, tsArg)
		}

		if s.parent.batchSize == 1 {
			if err := s.parent.session.Query(s.parent.insertCQL, args...).WithContext(ctx).Exec(); err != nil {
				return fmt.Errorf("cassandrawriter: insert row %d: %w", row, err)
			}
			continue
		}
		s.pending = append(s.pending, args)
		if len(s.pending) >= s.parent.batchSize {
			if err := s.flush(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *cassandraSplitWriter) Commit(ctx context.Context) error {
	return s.flush(ctx)
}

func (s *cassandraSplitWriter) Abort(_ context.Context) error {
	s.pending = nil
	return nil
}

func (s *cassandraSplitWriter) flush(ctx context.Context) error {
	if len(s.pending) == 0 {
		return nil
	}
	rows := s.pending
	s.pending = nil

	b := s.parent.session.NewBatch(gocql.UnloggedBatch).WithContext(ctx)
	for _, args := range rows {
		b.Query(s.parent.insertCQL, args...)
	}
	if err := s.parent.session.ExecuteBatch(b); err != nil {
		// Fall back to row-by-row inserts per Addax CassandraWriter semantics.
		for i, args := range rows {
			if rowErr := s.parent.session.Query(s.parent.insertCQL, args...).WithContext(ctx).Exec(); rowErr != nil {
				return fmt.Errorf("cassandrawriter: batch failed (%v) and row %d fallback failed: %w", err, i, rowErr)
			}
		}
	}
	return nil
}

func extractCQLArg(cv *columnar.ColumnVector, row int) any {
	if cv.IsNull(row) {
		return nil
	}
	switch cv.Type {
	case columnar.TypeLong:
		return cv.Int64s[row]
	case columnar.TypeDouble:
		return cv.Float64s[row]
	case columnar.TypeBool:
		return cv.Bools[row]
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return time.UnixMicro(cv.Int64s[row]).UTC()
	case columnar.TypeBytes:
		return append([]byte(nil), cv.BytesAt(row)...)
	default:
		return string(cv.BytesAt(row))
	}
}
