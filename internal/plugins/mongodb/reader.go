package mongodb

import (
	"context"
	"encoding/hex"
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
	spi.RegisterReader("mongodbreader", func() spi.Reader {
		return &Reader{}
	})
}

type readerParam struct {
	Address    []string        `json:"address"`
	Username   string          `json:"username"`
	Password   string          `json:"password"`
	Database   string          `json:"database"`
	AuthDB     string          `json:"authDb"`
	Collection string          `json:"collection"`
	Connection json.RawMessage `json:"connection"`
	Column     []string        `json:"column"`
	Query      json.RawMessage `json:"query"`
	FetchSize  int32           `json:"fetchSize"`
}

type colSpec struct {
	raw       string
	isWild    bool
	isConst   bool
	constVal  string
	pathParts []string
}

type Reader struct {
	conn        resolvedConn
	collections []string
	columns     []colSpec
	filter      bson.D
	fetchSize   int32
	schema      *columnar.Schema
	client      *mongo.Client
}

var numConstRe = regexp.MustCompile(`^-?\d+(\.\d+)?$`)

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse mongodbreader parameter: %w", err)
	}
	conn, err := resolveConnection(p.Connection, p.Address, p.Database, p.AuthDB, p.Collection, p.Username, p.Password, nil)
	if err != nil {
		return fmt.Errorf("mongodbreader: %w", err)
	}
	colls, err := expandCollectionNames(conn.Collection)
	if err != nil {
		return fmt.Errorf("mongodbreader: %w", err)
	}
	if len(p.Column) == 0 {
		return fmt.Errorf("mongodbreader: column is required")
	}
	filter, err := parseExtJSONFilter(p.Query)
	if err != nil {
		return fmt.Errorf("mongodbreader: %w", err)
	}

	cols := make([]colSpec, 0, len(p.Column))
	fields := make([]columnar.Field, 0, len(p.Column))
	for i, c := range p.Column {
		trimmed := strings.TrimSpace(c)
		if trimmed == "" {
			return fmt.Errorf("mongodbreader: column[%d] is empty", i)
		}
		switch {
		case trimmed == "*":
			cols = append(cols, colSpec{raw: "*", isWild: true})
			fields = append(fields, columnar.Field{Name: "document", Type: columnar.TypeString})
		case len(trimmed) >= 2 && strings.HasPrefix(trimmed, "'") && strings.HasSuffix(trimmed, "'"):
			val := trimmed[1 : len(trimmed)-1]
			cols = append(cols, colSpec{raw: trimmed, isConst: true, constVal: val})
			fields = append(fields, columnar.Field{Name: fmt.Sprintf("const_%d", i), Type: columnar.TypeString})
		case numConstRe.MatchString(trimmed):
			cols = append(cols, colSpec{raw: trimmed, isConst: true, constVal: trimmed})
			fields = append(fields, columnar.Field{Name: fmt.Sprintf("const_%d", i), Type: columnar.TypeString})
		default:
			cols = append(cols, colSpec{raw: trimmed, pathParts: strings.Split(trimmed, ".")})
			fields = append(fields, columnar.Field{Name: trimmed, Type: columnar.TypeString})
		}
	}

	fetchSize := p.FetchSize
	if fetchSize <= 0 {
		fetchSize = 2048
	}

	r.conn = conn
	r.collections = colls
	r.columns = cols
	r.filter = filter
	r.fetchSize = fetchSize
	r.schema = &columnar.Schema{Fields: fields}
	return nil
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

func (r *Reader) Plan(_ int) ([]spi.Split, error) {
	splits := make([]spi.Split, 0, len(r.collections))
	for i, coll := range r.collections {
		payload, _ := json.Marshal(struct {
			Collection string `json:"collection"`
		}{Collection: coll})
		splits = append(splits, spi.Split{
			ID:      fmt.Sprintf("mongo-%04d-%s", i, coll),
			Payload: payload,
		})
	}
	return splits, nil
}

func (r *Reader) ReadSplit(
	ctx context.Context,
	sp spi.Split,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	var pl struct {
		Collection string `json:"collection"`
	}
	if err := json.Unmarshal(sp.Payload, &pl); err != nil {
		return fmt.Errorf("mongodbreader: decode split: %w", err)
	}
	if r.client == nil {
		c, err := connectMongo(ctx, r.conn)
		if err != nil {
			return fmt.Errorf("mongodbreader: %w", err)
		}
		r.client = c
	}

	coll := r.client.Database(r.conn.Database).Collection(pl.Collection)
	findOpts := options.Find().SetBatchSize(r.fetchSize)
	cur, err := coll.Find(ctx, r.filter, findOpts)
	if err != nil {
		return fmt.Errorf("mongodbreader: find on %s.%s: %w", r.conn.Database, pl.Collection, err)
	}
	defer cur.Close(ctx)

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

	for cur.Next(ctx) {
		var doc bson.M
		if err := cur.Decode(&doc); err != nil {
			return fmt.Errorf("mongodbreader: decode document: %w", err)
		}
		for colIdx, spec := range r.columns {
			switch {
			case spec.isWild:
				ext, err := bson.MarshalExtJSON(doc, false, false)
				if err != nil {
					return fmt.Errorf("mongodbreader: marshal extjson: %w", err)
				}
				batch.Columns[colIdx].AppendString(string(ext))
			case spec.isConst:
				batch.Columns[colIdx].AppendString(spec.constVal)
			default:
				val, ok := lookupBSONPath(doc, spec.pathParts)
				if !ok || val == nil {
					batch.Columns[colIdx].AppendNull()
				} else {
					batch.Columns[colIdx].AppendString(formatBSONValue(val))
				}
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
	if err := cur.Err(); err != nil {
		return fmt.Errorf("mongodbreader: cursor error: %w", err)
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
	if r.client != nil {
		return r.client.Disconnect(context.Background())
	}
	return nil
}

func lookupBSONPath(doc bson.M, parts []string) (any, bool) {
	var cur any = doc
	for _, p := range parts {
		switch m := cur.(type) {
		case bson.M:
			v, ok := m[p]
			if !ok {
				return nil, false
			}
			cur = v
		case map[string]any:
			v, ok := m[p]
			if !ok {
				return nil, false
			}
			cur = v
		case bson.D:
			found := false
			for _, elem := range m {
				if elem.Key == p {
					cur = elem.Value
					found = true
					break
				}
			}
			if !found {
				return nil, false
			}
		default:
			return nil, false
		}
	}
	return cur, true
}

func formatBSONValue(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case int32:
		return strconv.FormatInt(int64(val), 10)
	case int64:
		return strconv.FormatInt(val, 10)
	case int:
		return strconv.Itoa(val)
	case float64:
		s := strconv.FormatFloat(val, 'f', -1, 64)
		// Match Java Double.toString() so whole numbers render as "0.0" rather than "0".
		if !strings.ContainsAny(s, ".eE") {
			s += ".0"
		}
		return s
	case bool:
		return strconv.FormatBool(val)
	case bson.DateTime:
		t := val.Time().UTC()
		if t.Hour() == 0 && t.Minute() == 0 && t.Second() == 0 && t.Nanosecond() == 0 {
			return t.Format("2006-01-02")
		}
		return t.Format("2006-01-02 15:04:05")
	case time.Time:
		t := val.UTC()
		if t.Hour() == 0 && t.Minute() == 0 && t.Second() == 0 && t.Nanosecond() == 0 {
			return t.Format("2006-01-02")
		}
		return t.Format("2006-01-02 15:04:05")
	case bson.ObjectID:
		return val.Hex()
	case bson.Decimal128:
		return val.String()
	case bson.Binary:
		return hex.EncodeToString(val.Data)
	case bson.A:
		if len(val) == 0 {
			return "[]"
		}
		parts := make([]string, len(val))
		for i, elem := range val {
			b, err := json.Marshal(elem)
			if err != nil {
				parts[i] = fmt.Sprintf("%v", elem)
			} else {
				parts[i] = string(b)
			}
		}
		// Match Java JSON/List formatting (", " between elements).
		return "[" + strings.Join(parts, ", ") + "]"
	default:
		if ext, err := bson.MarshalExtJSON(bson.M{"v": val}, false, false); err == nil {
			var wrap map[string]json.RawMessage
			if json.Unmarshal(ext, &wrap) == nil {
				if raw, ok := wrap["v"]; ok {
					return string(raw)
				}
			}
		}
		return fmt.Sprintf("%v", val)
	}
}
