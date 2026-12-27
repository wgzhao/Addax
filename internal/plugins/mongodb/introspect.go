package mongodb

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	intro := &Introspector{}
	spi.RegisterIntrospector(intro, "mongodbreader", "mongodbwriter")
	spi.RegisterDescriptor(spi.PluginDescriptor{
		Name:         "mongodbreader",
		Kind:         "reader",
		Family:       "nosql",
		Capabilities: []string{"introspect"},
		Params:       mongoReaderParams(),
	})
	spi.RegisterDescriptor(spi.PluginDescriptor{
		Name:         "mongodbwriter",
		Kind:         "writer",
		Family:       "nosql",
		Capabilities: []string{"introspect"},
		Params:       mongoWriterParams(),
	})
}

// Introspector implements spi.Introspector for MongoDB by listing databases,
// collections, and inferring collection schemas via document sampling.
type Introspector struct{}

const defaultSampleDocs int64 = 50

func resolveInspectConn(rawParam json.RawMessage) (resolvedConn, error) {
	var p readerParam
	if len(strings.TrimSpace(string(rawParam))) > 0 {
		if err := json.Unmarshal(rawParam, &p); err != nil {
			return resolvedConn{}, fmt.Errorf("parse mongodb inspect parameter: %w", err)
		}
	}

	var cc connConfig
	trimmed := strings.TrimSpace(string(p.Connection))
	if trimmed != "" && trimmed != "null" {
		if strings.HasPrefix(trimmed, "[") {
			var list []connConfig
			if err := json.Unmarshal(p.Connection, &list); err != nil {
				return resolvedConn{}, fmt.Errorf("parse connection array: %w", err)
			}
			if len(list) > 0 {
				cc = list[0]
			}
		} else {
			if err := json.Unmarshal(p.Connection, &cc); err != nil {
				return resolvedConn{}, fmt.Errorf("parse connection object: %w", err)
			}
		}
	}

	res := resolvedConn{
		Addresses:  p.Address,
		Database:   strings.TrimSpace(p.Database),
		AuthDB:     strings.TrimSpace(p.AuthDB),
		Collection: strings.TrimSpace(p.Collection),
		Username:   strings.TrimSpace(p.Username),
		Password:   p.Password,
	}
	if len(res.Addresses) == 0 {
		res.Addresses = cc.Address
	}
	if res.Database == "" {
		res.Database = strings.TrimSpace(cc.Database)
	}
	if res.AuthDB == "" {
		res.AuthDB = strings.TrimSpace(cc.AuthDB)
	}
	if res.Collection == "" {
		res.Collection = strings.TrimSpace(cc.Collection)
	}

	var cleaned []string
	for _, a := range res.Addresses {
		if s := strings.TrimSpace(a); s != "" {
			cleaned = append(cleaned, s)
		}
	}
	res.Addresses = cleaned
	if len(res.Addresses) == 0 {
		return res, fmt.Errorf("mongodb introspect: address is required")
	}
	if res.AuthDB == "" {
		if res.Database != "" {
			res.AuthDB = res.Database
		} else {
			res.AuthDB = "admin"
		}
	}
	return res, nil
}

func (i *Introspector) TestConnection(ctx context.Context, rawParam json.RawMessage) error {
	cfg, err := resolveInspectConn(rawParam)
	if err != nil {
		return err
	}
	cl, err := connectMongo(ctx, cfg)
	if err != nil {
		return err
	}
	return cl.Disconnect(context.Background())
}

func (i *Introspector) ListSchemas(ctx context.Context, rawParam json.RawMessage) ([]string, error) {
	cfg, err := resolveInspectConn(rawParam)
	if err != nil {
		return nil, err
	}
	cl, err := connectMongo(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer cl.Disconnect(context.Background())

	names, err := cl.ListDatabaseNames(ctx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("mongodb list databases: %w", err)
	}
	sort.Strings(names)
	return names, nil
}

func (i *Introspector) ListTables(ctx context.Context, rawParam json.RawMessage, schema string) ([]spi.TableBrief, error) {
	cfg, err := resolveInspectConn(rawParam)
	if err != nil {
		return nil, err
	}
	dbName := strings.TrimSpace(schema)
	if dbName == "" {
		dbName = cfg.Database
	}
	if dbName == "" {
		return nil, fmt.Errorf("mongodb list tables: database (schema) is required")
	}
	cl, err := connectMongo(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer cl.Disconnect(context.Background())

	names, err := cl.Database(dbName).ListCollectionNames(ctx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("mongodb list collections in %q: %w", dbName, err)
	}
	sort.Strings(names)
	out := make([]spi.TableBrief, 0, len(names))
	for _, n := range names {
		out = append(out, spi.TableBrief{
			Schema: dbName,
			Name:   n,
			Type:   "COLLECTION",
		})
	}
	return out, nil
}

func (i *Introspector) DescribeTable(ctx context.Context, rawParam json.RawMessage, schema, table string) (*spi.TableMetadata, error) {
	cfg, err := resolveInspectConn(rawParam)
	if err != nil {
		return nil, err
	}
	dbName := strings.TrimSpace(schema)
	if dbName == "" {
		dbName = cfg.Database
	}
	collName := strings.TrimSpace(table)
	if collName == "" {
		collName = cfg.Collection
	}
	if dbName == "" || collName == "" {
		return nil, fmt.Errorf("mongodb describe: database (schema) and collection (table) are required")
	}
	cl, err := connectMongo(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer cl.Disconnect(context.Background())

	cur, err := cl.Database(dbName).Collection(collName).Find(ctx, bson.D{}, options.Find().SetLimit(defaultSampleDocs))
	if err != nil {
		return nil, fmt.Errorf("mongodb sample %s.%s: %w", dbName, collName, err)
	}
	defer cur.Close(ctx)

	var docs []bson.D
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("mongodb decode sample docs: %w", err)
	}
	return inferCollectionMetadata(dbName, collName, docs), nil
}

func inferCollectionMetadata(dbName, collName string, docs []bson.D) *spi.TableMetadata {
	meta := &spi.TableMetadata{
		Schema: dbName,
		Name:   collName,
		Type:   "COLLECTION",
	}

	type fieldInfo struct {
		rawType       string
		canonicalType columnar.DataType
		presentCount  int
	}
	order := make([]string, 0)
	seen := make(map[string]*fieldInfo)

	for _, doc := range docs {
		for _, elem := range doc {
			rawType, canon := classifyBSONValue(elem.Value)
			info, ok := seen[elem.Key]
			if !ok {
				order = append(order, elem.Key)
				seen[elem.Key] = &fieldInfo{
					rawType:       rawType,
					canonicalType: canon,
					presentCount:  1,
				}
				continue
			}
			info.presentCount++
			if info.rawType == "null" && rawType != "null" {
				info.rawType = rawType
				info.canonicalType = canon
			} else if rawType != "null" && info.canonicalType != canon {
				// Promote conflicting types across documents to string.
				info.rawType = "mixed"
				info.canonicalType = columnar.TypeString
			}
		}
	}

	totalDocs := len(docs)
	for _, k := range order {
		info := seen[k]
		isPK := k == "_id"
		col := spi.ColumnMetadata{
			Name:          k,
			RawType:       info.rawType,
			CanonicalType: info.canonicalType.String(),
			Nullable:      !isPK && info.presentCount < totalDocs,
			PrimaryKey:    isPK,
		}
		meta.Columns = append(meta.Columns, col)
		if isPK {
			meta.PrimaryKeys = append(meta.PrimaryKeys, k)
		}
	}
	return meta
}

func classifyBSONValue(v any) (string, columnar.DataType) {
	switch v.(type) {
	case nil:
		return "null", columnar.TypeString
	case bool:
		return "bool", columnar.TypeBool
	case int32:
		return "int32", columnar.TypeLong
	case int64:
		return "int64", columnar.TypeLong
	case float64:
		return "double", columnar.TypeDouble
	case bson.Decimal128:
		return "decimal128", columnar.TypeString
	case bson.DateTime, time.Time:
		return "date", columnar.TypeTimestampTZ
	case bson.Binary:
		return "binary", columnar.TypeBytes
	case bson.ObjectID:
		return "objectId", columnar.TypeString
	case bson.A:
		return "array", columnar.TypeString
	case bson.D, bson.M:
		return "document", columnar.TypeString
	case string:
		return "string", columnar.TypeString
	default:
		return fmt.Sprintf("%T", v), columnar.TypeString
	}
}

// Compile-time check that *mongo.Client is referenced cleanly.
var _ *mongo.Client

func mongoReaderParams() []spi.ParamSpec {
	return []spi.ParamSpec{
		{Name: "address", Type: "array", Required: true, Description: "MongoDB host:port list or mongodb:// URI"},
		{Name: "username", Type: "string", Description: "MongoDB username"},
		{Name: "password", Type: "string", Secret: true, Description: "MongoDB password"},
		{Name: "database", Type: "string", Required: true, Description: "Database name"},
		{Name: "authDb", Type: "string", Description: "Authentication database (defaults to database or admin)"},
		{Name: "collection", Type: "string", Required: true, Description: "Collection name"},
		{Name: "column", Type: "array", Description: "Document fields to extract"},
		{Name: "query", Type: "object", Description: "MongoDB filter query JSON"},
	}
}

func mongoWriterParams() []spi.ParamSpec {
	return []spi.ParamSpec{
		{Name: "address", Type: "array", Required: true, Description: "MongoDB host:port list or mongodb:// URI"},
		{Name: "username", Type: "string", Description: "MongoDB username"},
		{Name: "password", Type: "string", Secret: true, Description: "MongoDB password"},
		{Name: "database", Type: "string", Required: true, Description: "Target database name"},
		{Name: "authDb", Type: "string", Description: "Authentication database"},
		{Name: "collection", Type: "string", Required: true, Description: "Target collection name"},
		{Name: "writeMode", Type: "object", Description: "Insert or upsert write mode configuration"},
	}
}
