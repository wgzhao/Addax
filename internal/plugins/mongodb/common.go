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
)

type connConfig struct {
	Address    []string `json:"address"`
	Database   string   `json:"database"`
	AuthDB     string   `json:"authDb"`
	Collection string   `json:"collection"`
	PreSQL     *preSQL  `json:"preSql"`
}

type preSQLItem struct {
	Name      string `json:"name"`
	Condition string `json:"condition"`
	Value     any    `json:"value"`
}

type preSQL struct {
	Type string          `json:"type"`
	JSON json.RawMessage `json:"json"`
	Item []preSQLItem    `json:"item"`
}

type resolvedConn struct {
	Addresses  []string
	Database   string
	AuthDB     string
	Collection string
	Username   string
	Password   string
	PreSQL     *preSQL
}

func resolveConnection(
	rawConn json.RawMessage,
	topAddr []string,
	topDB, topAuthDB, topColl, username, password string,
	topPreSQL *preSQL,
) (resolvedConn, error) {
	var cc connConfig
	trimmed := strings.TrimSpace(string(rawConn))
	if trimmed != "" && trimmed != "null" {
		if strings.HasPrefix(trimmed, "[") {
			var list []connConfig
			if err := json.Unmarshal(rawConn, &list); err != nil {
				return resolvedConn{}, fmt.Errorf("parse connection array: %w", err)
			}
			if len(list) > 0 {
				cc = list[0]
			}
		} else {
			if err := json.Unmarshal(rawConn, &cc); err != nil {
				return resolvedConn{}, fmt.Errorf("parse connection object: %w", err)
			}
		}
	}

	res := resolvedConn{
		Addresses:  topAddr,
		Database:   strings.TrimSpace(topDB),
		AuthDB:     strings.TrimSpace(topAuthDB),
		Collection: strings.TrimSpace(topColl),
		Username:   strings.TrimSpace(username),
		Password:   password,
		PreSQL:     topPreSQL,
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
	if res.PreSQL == nil {
		res.PreSQL = cc.PreSQL
	}

	var cleanedAddrs []string
	for _, a := range res.Addresses {
		a = strings.TrimSpace(a)
		if a != "" {
			cleanedAddrs = append(cleanedAddrs, a)
		}
	}
	res.Addresses = cleanedAddrs

	if len(res.Addresses) == 0 {
		return res, fmt.Errorf("address is required")
	}
	if res.Database == "" {
		return res, fmt.Errorf("database is required")
	}
	if res.Collection == "" {
		return res, fmt.Errorf("collection is required")
	}
	if res.AuthDB == "" {
		res.AuthDB = res.Database
	}
	return res, nil
}

func connectMongo(ctx context.Context, cfg resolvedConn) (*mongo.Client, error) {
	var uri string
	if len(cfg.Addresses) == 1 && (strings.HasPrefix(cfg.Addresses[0], "mongodb://") || strings.HasPrefix(cfg.Addresses[0], "mongodb+srv://")) {
		uri = cfg.Addresses[0]
	} else {
		uri = "mongodb://" + strings.Join(cfg.Addresses, ",")
	}
	clientOpts := options.Client().
		ApplyURI(uri).
		SetConnectTimeout(30 * time.Second).
		SetServerSelectionTimeout(30 * time.Second)
	if cfg.Username != "" {
		clientOpts.SetAuth(options.Credential{
			AuthSource: cfg.AuthDB,
			Username:   cfg.Username,
			Password:   cfg.Password,
		})
	}
	client, err := mongo.Connect(clientOpts)
	if err != nil {
		return nil, fmt.Errorf("connect mongodb: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		return nil, fmt.Errorf("ping mongodb: %w", err)
	}
	return client, nil
}

var collRangeRe = regexp.MustCompile(`^(.*)\[(\d+)-(\d+)\](.*)$`)

// expandCollectionNames expands range wildcards such as "orders[0-3]" into
// ["orders0", "orders1", "orders2", "orders3"].
func expandCollectionNames(pattern string) ([]string, error) {
	m := collRangeRe.FindStringSubmatch(pattern)
	if m == nil {
		return []string{pattern}, nil
	}
	start, err := strconv.Atoi(m[2])
	if err != nil {
		return nil, fmt.Errorf("invalid collection range start %q: %w", m[2], err)
	}
	end, err := strconv.Atoi(m[3])
	if err != nil {
		return nil, fmt.Errorf("invalid collection range end %q: %w", m[3], err)
	}
	if end < start {
		return nil, fmt.Errorf("invalid collection range %q: end < start", pattern)
	}
	out := make([]string, 0, end-start+1)
	for i := start; i <= end; i++ {
		out = append(out, fmt.Sprintf("%s%d%s", m[1], i, m[4]))
	}
	return out, nil
}

func parseExtJSONFilter(raw json.RawMessage) (bson.D, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return bson.D{}, nil
	}
	var jsonStr string
	if strings.HasPrefix(trimmed, `"`) {
		if err := json.Unmarshal(raw, &jsonStr); err != nil {
			return nil, fmt.Errorf("unquote query string: %w", err)
		}
		jsonStr = strings.TrimSpace(jsonStr)
		if jsonStr == "" {
			return bson.D{}, nil
		}
	} else {
		jsonStr = trimmed
	}

	var doc bson.D
	if err := bson.UnmarshalExtJSON([]byte(jsonStr), false, &doc); err != nil {
		return nil, fmt.Errorf("parse extended JSON filter %q: %w", jsonStr, err)
	}
	return doc, nil
}
