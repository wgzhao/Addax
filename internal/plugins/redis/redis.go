package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("redisreader", func() spi.Reader {
		return &Reader{}
	})
	spi.RegisterWriter("rediswriter", func() spi.Writer {
		return &Writer{}
	})
}

type commonConfig struct {
	Addrs        []string
	Username     string
	Password     string
	DB           int
	RedisCluster bool
	Timeout      time.Duration
}

func parseRedisTargets(rawURI json.RawMessage, host string, port int, username, password string, db int, cluster bool, timeoutMs int) (commonConfig, error) {
	cfg := commonConfig{
		Username:     strings.TrimSpace(username),
		Password:     password,
		DB:           db,
		RedisCluster: cluster,
		Timeout:      time.Duration(timeoutMs) * time.Millisecond,
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 60 * time.Second
	}

	var uris []string
	trimmed := strings.TrimSpace(string(rawURI))
	if trimmed != "" && trimmed != "null" {
		var single string
		if err := json.Unmarshal(rawURI, &single); err == nil {
			for _, p := range strings.Split(single, ",") {
				if s := strings.TrimSpace(p); s != "" {
					uris = append(uris, s)
				}
			}
		} else {
			var list []string
			if err := json.Unmarshal(rawURI, &list); err != nil {
				return cfg, fmt.Errorf("parse uri: %w", err)
			}
			for _, u := range list {
				if s := strings.TrimSpace(u); s != "" {
					uris = append(uris, s)
				}
			}
		}
	}

	if len(uris) == 0 && strings.TrimSpace(host) != "" {
		if port <= 0 {
			port = 6379
		}
		for _, h := range strings.Split(host, ",") {
			h = strings.TrimSpace(h)
			if h == "" {
				continue
			}
			if !strings.Contains(h, ":") {
				h = fmt.Sprintf("%s:%d", h, port)
			}
			uris = append(uris, h)
		}
	}

	if len(uris) == 0 {
		return cfg, fmt.Errorf("uri or host is required")
	}

	for _, u := range uris {
		if strings.HasPrefix(u, "redis://") || strings.HasPrefix(u, "rediss://") {
			opt, err := goredis.ParseURL(u)
			if err != nil {
				return cfg, fmt.Errorf("parse redis uri %q: %w", u, err)
			}
			cfg.Addrs = append(cfg.Addrs, opt.Addr)
			if cfg.Username == "" && opt.Username != "" {
				cfg.Username = opt.Username
			}
			if cfg.Password == "" && opt.Password != "" {
				cfg.Password = opt.Password
			}
			if cfg.DB == 0 && opt.DB != 0 {
				cfg.DB = opt.DB
			}
		} else {
			cfg.Addrs = append(cfg.Addrs, u)
		}
	}
	return cfg, nil
}

func newRedisClient(cfg commonConfig) goredis.UniversalClient {
	if cfg.RedisCluster || len(cfg.Addrs) > 1 {
		return goredis.NewClusterClient(&goredis.ClusterOptions{
			Addrs:        cfg.Addrs,
			Username:     cfg.Username,
			Password:     cfg.Password,
			DialTimeout:  cfg.Timeout,
			ReadTimeout:  cfg.Timeout,
			WriteTimeout: cfg.Timeout,
		})
	}
	return goredis.NewClient(&goredis.Options{
		Addr:         cfg.Addrs[0],
		Username:     cfg.Username,
		Password:     cfg.Password,
		DB:           cfg.DB,
		DialTimeout:  cfg.Timeout,
		ReadTimeout:  cfg.Timeout,
		WriteTimeout: cfg.Timeout,
	})
}

type readerParam struct {
	URI          json.RawMessage `json:"uri"`
	Host         string          `json:"host"`
	Port         int             `json:"port"`
	Username     string          `json:"username"`
	Password     string          `json:"password"`
	DB           int             `json:"db"`
	Include      string          `json:"include"`
	Exclude      string          `json:"exclude"`
	Match        string          `json:"match"`
	BatchSize    int             `json:"batchSize"`
	RedisCluster config.FlexBool `json:"redisCluster"`
	Timeout      int             `json:"timeout"`
}

type Reader struct {
	cfg       commonConfig
	client    goredis.UniversalClient
	includeRe *regexp.Regexp
	excludeRe *regexp.Regexp
	match     string
	batchSize int
	schema    *columnar.Schema
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse redisreader parameter: %w", err)
	}
	cfg, err := parseRedisTargets(p.URI, p.Host, p.Port, p.Username, p.Password, p.DB, p.RedisCluster.Bool(), p.Timeout)
	if err != nil {
		return fmt.Errorf("redisreader: %w", err)
	}
	if strings.TrimSpace(p.Include) != "" {
		re, err := regexp.Compile(p.Include)
		if err != nil {
			return fmt.Errorf("redisreader: invalid include regex %q: %w", p.Include, err)
		}
		r.includeRe = re
	}
	if strings.TrimSpace(p.Exclude) != "" {
		re, err := regexp.Compile(p.Exclude)
		if err != nil {
			return fmt.Errorf("redisreader: invalid exclude regex %q: %w", p.Exclude, err)
		}
		r.excludeRe = re
	}

	r.cfg = cfg
	r.match = strings.TrimSpace(p.Match)
	if r.match == "" {
		r.match = "*"
	}
	r.batchSize = p.BatchSize
	if r.batchSize <= 0 {
		r.batchSize = 1000
	}
	r.schema = &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "key", Type: columnar.TypeString},
			{Name: "value", Type: columnar.TypeString},
		},
	}
	return nil
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

func (r *Reader) Plan(_ int) ([]spi.Split, error) {
	return []spi.Split{{ID: "redis-scan-0", Payload: json.RawMessage(`{}`)}}, nil
}

func (r *Reader) matchKey(k string) bool {
	if r.includeRe != nil && !r.includeRe.MatchString(k) {
		return false
	}
	if r.excludeRe != nil && r.excludeRe.MatchString(k) {
		return false
	}
	return true
}

func (r *Reader) ReadSplit(
	ctx context.Context,
	sp spi.Split,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	if r.client == nil {
		r.client = newRedisClient(r.cfg)
	}
	var cursor uint64
	batch, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	batch.SplitID = sp.ID
	maxRows := pool.BatchSize()

	flush := func() error {
		if batch.NumRows == 0 {
			return nil
		}
		batch.RecomputeBytes()
		if err := sink.Send(ctx, batch); err != nil {
			pool.Release(batch)
			batch = nil
			return err
		}
		var err error
		batch, err = pool.Acquire(ctx)
		if err != nil {
			return err
		}
		batch.SplitID = sp.ID
		return nil
	}
	defer func() {
		if batch != nil {
			pool.Release(batch)
		}
	}()

	for {
		keys, nextCursor, err := r.client.Scan(ctx, cursor, r.match, int64(r.batchSize)).Result()
		if err != nil {
			return fmt.Errorf("redisreader: SCAN failed: %w", err)
		}
		filtered := make([]string, 0, len(keys))
		for _, k := range keys {
			if r.matchKey(k) {
				filtered = append(filtered, k)
			}
		}

		for _, k := range filtered {
			val, ok, err := r.readKeyValue(ctx, k)
			if err != nil {
				return fmt.Errorf("redisreader: read key %q: %w", k, err)
			}
			if !ok {
				continue
			}
			batch.Columns[0].AppendString(k)
			batch.Columns[1].AppendString(val)
			batch.NumRows++
			if batch.NumRows >= maxRows {
				if err := flush(); err != nil {
					return err
				}
			}
		}

		cursor = nextCursor
		if cursor == 0 {
			break
		}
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

func (r *Reader) readKeyValue(ctx context.Context, key string) (string, bool, error) {
	keyType, err := r.client.Type(ctx, key).Result()
	if err != nil {
		return "", false, err
	}
	switch keyType {
	case "none":
		return "", false, nil
	case "string":
		v, err := r.client.Get(ctx, key).Result()
		if err == goredis.Nil {
			return "", false, nil
		}
		return v, err == nil, err
	case "hash":
		m, err := r.client.HGetAll(ctx, key).Result()
		if err != nil {
			return "", false, err
		}
		b, err := json.Marshal(m)
		return string(b), err == nil, err
	case "list":
		l, err := r.client.LRange(ctx, key, 0, -1).Result()
		if err != nil {
			return "", false, err
		}
		b, err := json.Marshal(l)
		return string(b), err == nil, err
	case "set":
		s, err := r.client.SMembers(ctx, key).Result()
		if err != nil {
			return "", false, err
		}
		b, err := json.Marshal(s)
		return string(b), err == nil, err
	case "zset":
		zs, err := r.client.ZRangeWithScores(ctx, key, 0, -1).Result()
		if err != nil {
			return "", false, err
		}
		b, err := json.Marshal(zs)
		return string(b), err == nil, err
	default:
		return "", false, nil
	}
}

func (r *Reader) Close() error {
	if r.client != nil {
		return r.client.Close()
	}
	return nil
}

type writerParam struct {
	URI          json.RawMessage `json:"uri"`
	Host         string          `json:"host"`
	Port         int             `json:"port"`
	Username     string          `json:"username"`
	Password     string          `json:"password"`
	DB           int             `json:"db"`
	RedisCluster config.FlexBool `json:"redisCluster"`
	FlushDB      config.FlexBool `json:"flushDB"`
	BatchSize    int             `json:"batchSize"`
	Timeout      int             `json:"timeout"`
	WriteMode    string          `json:"writeMode"`
	Expire       int64           `json:"expire"`
	KeyPrefix    string          `json:"keyPrefix"`
}

type Writer struct {
	cfg       commonConfig
	client    goredis.UniversalClient
	flushDB   bool
	batchSize int
	writeMode string
	expire    time.Duration
	keyPrefix string
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	var p writerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse rediswriter parameter: %w", err)
	}
	cfg, err := parseRedisTargets(p.URI, p.Host, p.Port, p.Username, p.Password, p.DB, p.RedisCluster.Bool(), p.Timeout)
	if err != nil {
		return fmt.Errorf("rediswriter: %w", err)
	}
	mode := strings.ToLower(strings.TrimSpace(p.WriteMode))
	if mode == "" {
		mode = "set"
	}
	switch mode {
	case "set", "hset", "lpush", "rpush", "sadd":
	default:
		return fmt.Errorf("rediswriter: unsupported writeMode %q", p.WriteMode)
	}
	batchSize := p.BatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}

	w.cfg = cfg
	w.flushDB = p.FlushDB.Bool()
	w.batchSize = batchSize
	w.writeMode = mode
	if p.Expire > 0 {
		w.expire = time.Duration(p.Expire) * time.Second
	}
	w.keyPrefix = p.KeyPrefix
	return nil
}

func (w *Writer) Prepare(ctx context.Context, schema *columnar.Schema) error {
	if schema != nil && len(schema.Fields) < 2 {
		return fmt.Errorf("rediswriter: requires at least 2 columns (key, value), got %d", len(schema.Fields))
	}
	w.client = newRedisClient(w.cfg)
	if err := w.client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("rediswriter: ping failed: %w", err)
	}
	if w.flushDB {
		if err := w.client.FlushDB(ctx).Err(); err != nil {
			return fmt.Errorf("rediswriter: flushDB failed: %w", err)
		}
	}
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	return &redisSplitWriter{parent: w}, nil
}

func (w *Writer) CommitJob(_ context.Context, _ []string) error {
	return nil
}

func (w *Writer) Close() error {
	if w.client != nil {
		return w.client.Close()
	}
	return nil
}

type redisSplitWriter struct {
	parent *Writer
}

func (s *redisSplitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	if len(batch.Columns) < 2 {
		return fmt.Errorf("rediswriter: batch has %d columns, need at least 2", len(batch.Columns))
	}
	pipe := s.parent.client.Pipeline()
	pending := 0

	flush := func() error {
		if pending == 0 {
			return nil
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("rediswriter: pipeline exec: %w", err)
		}
		pipe = s.parent.client.Pipeline()
		pending = 0
		return nil
	}

	for row := range batch.NumRows {
		if batch.Columns[0].IsNull(row) {
			return fmt.Errorf("rediswriter: row %d has null key", row)
		}
		key := s.parent.keyPrefix + colToString(&batch.Columns[0], row)
		val := ""
		if !batch.Columns[1].IsNull(row) {
			val = colToString(&batch.Columns[1], row)
		}

		switch s.parent.writeMode {
		case "set":
			exp := s.parent.expire
			if len(batch.Columns) >= 3 && !batch.Columns[2].IsNull(row) {
				if sec, err := strconv.ParseInt(colToString(&batch.Columns[2], row), 10, 64); err == nil && sec > 0 {
					exp = time.Duration(sec) * time.Second
				}
			}
			pipe.Set(ctx, key, val, exp)
		case "hset":
			if len(batch.Columns) >= 3 {
				fieldVal := ""
				if !batch.Columns[2].IsNull(row) {
					fieldVal = colToString(&batch.Columns[2], row)
				}
				pipe.HSet(ctx, key, val, fieldVal)
			} else {
				pipe.HSet(ctx, key, "value", val)
			}
		case "lpush":
			pipe.LPush(ctx, key, val)
		case "rpush":
			pipe.RPush(ctx, key, val)
		case "sadd":
			pipe.SAdd(ctx, key, val)
		}

		pending++
		if pending >= s.parent.batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return flush()
}

func (s *redisSplitWriter) Commit(_ context.Context) error { return nil }
func (s *redisSplitWriter) Abort(_ context.Context) error  { return nil }

func colToString(cv *columnar.ColumnVector, row int) string {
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
