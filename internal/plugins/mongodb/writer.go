package mongodb

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterWriter("mongodbwriter", func() spi.Writer {
		return &Writer{}
	})
}

type writerParam struct {
	Address    []string          `json:"address"`
	Username   string            `json:"username"`
	Password   string            `json:"password"`
	Database   string            `json:"database"`
	AuthDB     string            `json:"authDb"`
	Collection string            `json:"collection"`
	Connection json.RawMessage   `json:"connection"`
	Column     []json.RawMessage `json:"column"`
	Splitter   string            `json:"splitter"`
	WriteMode  string            `json:"writeMode"`
	BatchSize  int               `json:"batchSize"`
	PreSQL     *preSQL           `json:"preSql"`
}

type writerColumn struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Splitter string `json:"splitter"`
}

type writeModeKind uint8

const (
	modeInsert writeModeKind = iota
	modeUpdate
	modeMerge
)

type parsedWriteMode struct {
	kind     writeModeKind
	keyField string
	opField  string
}

var (
	updateModeRe = regexp.MustCompile(`(?i)^update\(\s*([^,\s()]+)\s*\)$`)
	mergeModeRe  = regexp.MustCompile(`(?i)^merge\(\s*([^,\s()]+)\s*,\s*([^,\s()]+)\s*\)$`)
)

func parseWriteMode(raw string) (parsedWriteMode, error) {
	s := strings.TrimSpace(raw)
	if s == "" || strings.EqualFold(s, "insert") {
		return parsedWriteMode{kind: modeInsert}, nil
	}
	if m := updateModeRe.FindStringSubmatch(s); m != nil {
		return parsedWriteMode{kind: modeUpdate, keyField: m[1]}, nil
	}
	if m := mergeModeRe.FindStringSubmatch(s); m != nil {
		return parsedWriteMode{kind: modeMerge, keyField: m[1], opField: m[2]}, nil
	}
	return parsedWriteMode{}, fmt.Errorf("invalid writeMode %q (expected insert, update(field), or merge(field, opCol))", raw)
}

type Writer struct {
	conn            resolvedConn
	columns         []writerColumn
	wildcardDocMode bool
	splitter        string
	mode            parsedWriteMode
	batchSize       int
	client          *mongo.Client
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	var p writerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse mongodbwriter parameter: %w", err)
	}
	conn, err := resolveConnection(p.Connection, p.Address, p.Database, p.AuthDB, p.Collection, p.Username, p.Password, p.PreSQL)
	if err != nil {
		return fmt.Errorf("mongodbwriter: %w", err)
	}
	if len(p.Column) == 0 {
		return fmt.Errorf("mongodbwriter: column is required")
	}
	mode, err := parseWriteMode(p.WriteMode)
	if err != nil {
		return fmt.Errorf("mongodbwriter: %w", err)
	}

	var cols []writerColumn
	wildcard := false
	for i, rawCol := range p.Column {
		var str string
		if err := json.Unmarshal(rawCol, &str); err == nil {
			if strings.TrimSpace(str) == "*" {
				wildcard = true
				continue
			}
			cols = append(cols, writerColumn{Name: strings.TrimSpace(str), Type: "string"})
			continue
		}
		var wc writerColumn
		if err := json.Unmarshal(rawCol, &wc); err != nil {
			return fmt.Errorf("mongodbwriter: column[%d]: %w", i, err)
		}
		wc.Name = strings.TrimSpace(wc.Name)
		if wc.Name == "" {
			return fmt.Errorf("mongodbwriter: column[%d].name is required", i)
		}
		if strings.TrimSpace(wc.Type) == "" {
			wc.Type = "string"
		}
		if wc.Splitter == "" {
			wc.Splitter = p.Splitter
		}
		cols = append(cols, wc)
	}

	if !wildcard {
		if mode.kind == modeUpdate || mode.kind == modeMerge {
			if !hasColumnPath(cols, mode.keyField) {
				return fmt.Errorf("mongodbwriter: writeMode key %q not found in column", mode.keyField)
			}
		}
		if mode.kind == modeMerge && !hasColumnPath(cols, mode.opField) {
			return fmt.Errorf("mongodbwriter: writeMode op column %q not found in column", mode.opField)
		}
	}

	batchSize := p.BatchSize
	if batchSize <= 0 {
		batchSize = 2048
	}

	w.conn = conn
	w.columns = cols
	w.wildcardDocMode = wildcard
	w.splitter = p.Splitter
	w.mode = mode
	w.batchSize = batchSize
	return nil
}

func hasColumnPath(cols []writerColumn, target string) bool {
	prefix := target + "."
	for _, c := range cols {
		if c.Name == target || strings.HasPrefix(c.Name, prefix) {
			return true
		}
	}
	return false
}

func (w *Writer) Prepare(ctx context.Context, schema *columnar.Schema) error {
	if !w.wildcardDocMode && schema != nil && len(schema.Fields) != len(w.columns) {
		return fmt.Errorf("mongodbwriter: schema has %d columns, writer configured %d",
			len(schema.Fields), len(w.columns))
	}
	client, err := connectMongo(ctx, w.conn)
	if err != nil {
		return fmt.Errorf("mongodbwriter: %w", err)
	}
	w.client = client

	if w.conn.PreSQL != nil {
		if err := w.execPreSQL(ctx, w.conn.PreSQL); err != nil {
			return fmt.Errorf("mongodbwriter: preSql: %w", err)
		}
	}
	return nil
}

func (w *Writer) execPreSQL(ctx context.Context, ps *preSQL) error {
	coll := w.client.Database(w.conn.Database).Collection(w.conn.Collection)
	switch strings.ToLower(strings.TrimSpace(ps.Type)) {
	case "", "none":
		return nil
	case "drop":
		return coll.Drop(ctx)
	case "remove":
		filter, err := buildPreSQLRemoveFilter(ps)
		if err != nil {
			return err
		}
		_, err = coll.DeleteMany(ctx, filter)
		return err
	default:
		return fmt.Errorf("unsupported preSql type %q", ps.Type)
	}
}

func buildPreSQLRemoveFilter(ps *preSQL) (bson.D, error) {
	var parts []bson.D
	if len(ps.JSON) > 0 && strings.TrimSpace(string(ps.JSON)) != "null" {
		doc, err := parseExtJSONFilter(ps.JSON)
		if err != nil {
			return nil, err
		}
		if len(doc) > 0 {
			parts = append(parts, doc)
		}
	}
	for _, item := range ps.Item {
		if strings.TrimSpace(item.Name) == "" {
			return nil, fmt.Errorf("preSql remove item missing name")
		}
		cond := strings.TrimSpace(item.Condition)
		if cond == "" || cond == "$eq" {
			parts = append(parts, bson.D{{Key: item.Name, Value: item.Value}})
		} else {
			parts = append(parts, bson.D{{Key: item.Name, Value: bson.D{{Key: cond, Value: item.Value}}}})
		}
	}
	if len(parts) == 0 {
		return nil, fmt.Errorf("preSql remove requires non-empty json or item filter")
	}
	if len(parts) == 1 {
		return parts[0], nil
	}
	andList := make(bson.A, len(parts))
	for i, p := range parts {
		andList[i] = p
	}
	return bson.D{{Key: "$and", Value: andList}}, nil
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	return &mongoSplitWriter{
		parent: w,
		coll:   w.client.Database(w.conn.Database).Collection(w.conn.Collection),
	}, nil
}

func (w *Writer) CommitJob(_ context.Context, _ []string) error {
	return nil
}

func (w *Writer) Close() error {
	if w.client != nil {
		return w.client.Disconnect(context.Background())
	}
	return nil
}

type mongoSplitWriter struct {
	parent *Writer
	coll   *mongo.Collection
	models []mongo.WriteModel
}

func (s *mongoSplitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	for row := range batch.NumRows {
		doc, err := s.parent.buildRowDoc(batch, row)
		if err != nil {
			return err
		}
		model, err := s.parent.docToWriteModel(doc)
		if err != nil {
			return fmt.Errorf("mongodbwriter: row %d: %w", row, err)
		}
		s.models = append(s.models, model)
		if len(s.models) >= s.parent.batchSize {
			if err := s.flush(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *mongoSplitWriter) Commit(ctx context.Context) error {
	return s.flush(ctx)
}

func (s *mongoSplitWriter) Abort(_ context.Context) error {
	s.models = nil
	return nil
}

func (s *mongoSplitWriter) flush(ctx context.Context) error {
	if len(s.models) == 0 {
		return nil
	}
	models := s.models
	s.models = nil

	ordered := s.parent.mode.kind == modeMerge
	opts := options.BulkWrite().SetOrdered(ordered)
	if _, err := s.coll.BulkWrite(ctx, models, opts); err != nil {
		return fmt.Errorf("mongodbwriter: bulk write (%d ops): %w", len(models), err)
	}
	return nil
}

func (w *Writer) buildRowDoc(batch *columnar.Batch, row int) (bson.M, error) {
	if w.wildcardDocMode {
		if len(batch.Columns) == 0 || batch.Columns[0].IsNull(row) {
			return nil, fmt.Errorf("mongodbwriter: empty document in wildcard mode at row %d", row)
		}
		raw := string(batch.Columns[0].BytesAt(row))
		var doc bson.M
		if err := bson.UnmarshalExtJSON([]byte(raw), false, &doc); err != nil {
			return nil, fmt.Errorf("mongodbwriter: parse document JSON at row %d: %w", row, err)
		}
		return doc, nil
	}

	doc := bson.M{}
	for i, colCfg := range w.columns {
		cv := &batch.Columns[i]
		if cv.IsNull(row) {
			// Match Java mongodbwriter behavior: null input for an array column writes an empty array.
			if strings.EqualFold(strings.TrimSpace(colCfg.Type), "array") {
				setNestedValue(doc, colCfg.Name, bson.A{})
			} else {
				setNestedValue(doc, colCfg.Name, nil)
			}
			continue
		}
		val, err := convertToBSON(cv, row, colCfg)
		if err != nil {
			return nil, fmt.Errorf("mongodbwriter: column %q row %d: %w", colCfg.Name, row, err)
		}
		setNestedValue(doc, colCfg.Name, val)
	}
	return doc, nil
}

func (w *Writer) docToWriteModel(doc bson.M) (mongo.WriteModel, error) {
	switch w.mode.kind {
	case modeInsert:
		return mongo.NewInsertOneModel().SetDocument(doc), nil
	case modeUpdate:
		keyVal, ok := lookupBSONPath(doc, strings.Split(w.mode.keyField, "."))
		if !ok || keyVal == nil {
			return nil, fmt.Errorf("missing update key %q", w.mode.keyField)
		}
		return mongo.NewReplaceOneModel().
			SetFilter(bson.M{w.mode.keyField: keyVal}).
			SetReplacement(doc).
			SetUpsert(true), nil
	case modeMerge:
		keyVal, ok := lookupBSONPath(doc, strings.Split(w.mode.keyField, "."))
		if !ok || keyVal == nil {
			return nil, fmt.Errorf("missing merge key %q", w.mode.keyField)
		}
		opRaw, ok := lookupBSONPath(doc, strings.Split(w.mode.opField, "."))
		if !ok || opRaw == nil {
			return nil, fmt.Errorf("missing merge op field %q", w.mode.opField)
		}
		deleteNestedKey(doc, w.mode.opField)
		op := strings.ToUpper(strings.TrimSpace(fmt.Sprintf("%v", opRaw)))
		switch op {
		case "A", "I", "U", "INSERT", "UPDATE":
			return mongo.NewReplaceOneModel().
				SetFilter(bson.M{w.mode.keyField: keyVal}).
				SetReplacement(doc).
				SetUpsert(true), nil
		case "D", "DELETE":
			return mongo.NewDeleteOneModel().
				SetFilter(bson.M{w.mode.keyField: keyVal}), nil
		default:
			return nil, fmt.Errorf("invalid merge op %q", opRaw)
		}
	default:
		return nil, fmt.Errorf("unknown writeMode")
	}
}

func setNestedValue(doc bson.M, path string, val any) {
	parts := strings.Split(path, ".")
	cur := doc
	for i := 0; i < len(parts)-1; i++ {
		next, ok := cur[parts[i]].(bson.M)
		if !ok {
			next = bson.M{}
			cur[parts[i]] = next
		}
		cur = next
	}
	cur[parts[len(parts)-1]] = val
}

func deleteNestedKey(doc bson.M, path string) {
	parts := strings.Split(path, ".")
	cur := doc
	for i := 0; i < len(parts)-1; i++ {
		next, ok := cur[parts[i]].(bson.M)
		if !ok {
			return
		}
		cur = next
	}
	delete(cur, parts[len(parts)-1])
}

func convertToBSON(cv *columnar.ColumnVector, row int, cfg writerColumn) (any, error) {
	targetType := strings.ToLower(strings.TrimSpace(cfg.Type))
	switch targetType {
	case "int", "int32":
		switch cv.Type {
		case columnar.TypeLong:
			return int32(cv.Int64s[row]), nil
		case columnar.TypeDouble:
			return int32(cv.Float64s[row]), nil
		default:
			n, err := strconv.ParseInt(strings.TrimSpace(cvToString(cv, row)), 10, 32)
			return int32(n), err
		}
	case "long", "int64":
		switch cv.Type {
		case columnar.TypeLong:
			return cv.Int64s[row], nil
		case columnar.TypeDouble:
			return int64(cv.Float64s[row]), nil
		default:
			return strconv.ParseInt(strings.TrimSpace(cvToString(cv, row)), 10, 64)
		}
	case "double", "float":
		switch cv.Type {
		case columnar.TypeDouble:
			return cv.Float64s[row], nil
		case columnar.TypeLong:
			return float64(cv.Int64s[row]), nil
		default:
			return strconv.ParseFloat(strings.TrimSpace(cvToString(cv, row)), 64)
		}
	case "bool", "boolean":
		if cv.Type == columnar.TypeBool {
			return cv.Bools[row], nil
		}
		return strconv.ParseBool(strings.TrimSpace(cvToString(cv, row)))
	case "bytes", "binary":
		if cv.Type == columnar.TypeBytes {
			return bson.Binary{Data: append([]byte(nil), cv.BytesAt(row)...)}, nil
		}
		return bson.Binary{Data: []byte(cvToString(cv, row))}, nil
	case "objectid":
		return bson.ObjectIDFromHex(strings.TrimSpace(cvToString(cv, row)))
	case "date", "timestamp":
		switch cv.Type {
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			return bson.NewDateTimeFromTime(time.UnixMicro(cv.Int64s[row]).UTC()), nil
		case columnar.TypeLong:
			return bson.NewDateTimeFromTime(time.UnixMilli(cv.Int64s[row]).UTC()), nil
		default:
			s := strings.TrimSpace(cvToString(cv, row))
			for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05.999999999", "2006-01-02 15:04:05", "2006-01-02"} {
				if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
					return bson.NewDateTimeFromTime(t.UTC()), nil
				}
			}
			return nil, fmt.Errorf("cannot parse date %q", s)
		}
	case "array":
		raw := cvToString(cv, row)
		if raw == "" {
			return bson.A{}, nil
		}
		if cfg.Splitter == "" {
			var arr bson.A
			if err := json.Unmarshal([]byte(raw), &arr); err == nil {
				return arr, nil
			}
			return bson.A{raw}, nil
		}
		parts := strings.Split(raw, cfg.Splitter)
		arr := make(bson.A, len(parts))
		for i, p := range parts {
			arr[i] = p
		}
		return arr, nil
	case "json", "document", "object":
		raw := cvToString(cv, row)
		var out any
		if err := json.Unmarshal([]byte(raw), &out); err != nil {
			return nil, fmt.Errorf("parse json column: %w", err)
		}
		return out, nil
	default:
		return cvToString(cv, row), nil
	}
}

func cvToString(cv *columnar.ColumnVector, row int) string {
	switch cv.Type {
	case columnar.TypeString, columnar.TypeBytes:
		return string(cv.BytesAt(row))
	case columnar.TypeLong:
		return strconv.FormatInt(cv.Int64s[row], 10)
	case columnar.TypeDouble:
		return strconv.FormatFloat(cv.Float64s[row], 'f', -1, 64)
	case columnar.TypeBool:
		return strconv.FormatBool(cv.Bools[row])
	case columnar.TypeDate:
		return time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02")
	case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return time.UnixMicro(cv.Int64s[row]).UTC().Format(time.RFC3339Nano)
	default:
		return ""
	}
}
