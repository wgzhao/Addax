package redis

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

// miniRedis is a tiny RESP2 mock server for testing roundtrips without Docker.
type miniRedis struct {
	ln   net.Listener
	mu   sync.Mutex
	data map[string]string
	hash map[string]map[string]string
	list map[string][]string
	set  map[string][]string
	zset map[string][]zItem

	requirePass string
	selectedDB  int
	lastAuth    []string

	// Optional cluster hooks
	slotsHandler func(w *bufio.Writer)
	redirectFn   func(cmd, key string) string // returns e.g. "MOVED 123 127.0.0.1:xxxx" or "ASK ..."
	sawAsking    bool
}

func startMiniRedis(t *testing.T) *miniRedis {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	m := &miniRedis{
		ln:   ln,
		data: map[string]string{},
		hash: map[string]map[string]string{},
		list: map[string][]string{},
		set:  map[string][]string{},
		zset: map[string][]zItem{},
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go m.handle(conn)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return m
}

func (m *miniRedis) addr() string {
	return m.ln.Addr().String()
}

func (m *miniRedis) hostPort(t *testing.T) (string, int) {
	t.Helper()
	h, p, err := net.SplitHostPort(m.addr())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	port, err := strconv.Atoi(p)
	if err != nil {
		t.Fatalf("atoi port: %v", err)
	}
	return h, port
}

func (m *miniRedis) handle(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	asking := false
	for {
		args, err := readRESPArray(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		cmd := strings.ToUpper(args[0])
		if cmd == "ASKING" {
			m.mu.Lock()
			m.sawAsking = true
			m.mu.Unlock()
			asking = true
			_, _ = w.WriteString("+OK\r\n")
			_ = w.Flush()
			continue
		}
		if !asking && m.redirectFn != nil && len(args) >= 2 && (cmd == "GET" || cmd == "SET" || cmd == "TYPE") {
			if redir := m.redirectFn(cmd, args[1]); redir != "" {
				_, _ = fmt.Fprintf(w, "-%s\r\n", redir)
				_ = w.Flush()
				continue
			}
		}
		asking = false

		switch cmd {
		case "AUTH":
			m.mu.Lock()
			m.lastAuth = append([]string(nil), args[1:]...)
			req := m.requirePass
			m.mu.Unlock()
			if req != "" && args[len(args)-1] != req {
				_, _ = w.WriteString("-ERR invalid password\r\n")
			} else {
				_, _ = w.WriteString("+OK\r\n")
			}
		case "SELECT":
			if len(args) >= 2 {
				if db, err := strconv.Atoi(args[1]); err == nil {
					m.mu.Lock()
					m.selectedDB = db
					m.mu.Unlock()
				}
			}
			_, _ = w.WriteString("+OK\r\n")
		case "PING":
			_, _ = w.WriteString("+PONG\r\n")
		case "CLUSTER":
			if len(args) >= 2 && strings.ToUpper(args[1]) == "SLOTS" && m.slotsHandler != nil {
				m.slotsHandler(w)
			} else {
				_, _ = w.WriteString("-ERR unsupported cluster command\r\n")
			}
		case "FLUSHDB":
			m.mu.Lock()
			m.data = map[string]string{}
			m.hash = map[string]map[string]string{}
			m.list = map[string][]string{}
			m.set = map[string][]string{}
			m.zset = map[string][]zItem{}
			m.mu.Unlock()
			_, _ = w.WriteString("+OK\r\n")
		case "SET":
			if len(args) >= 3 {
				m.mu.Lock()
				m.data[args[1]] = args[2]
				m.mu.Unlock()
			}
			_, _ = w.WriteString("+OK\r\n")
		case "TYPE":
			m.mu.Lock()
			k := args[1]
			var typ string
			switch {
			case hasKey(m.data, k):
				typ = "string"
			case hasKey(m.hash, k):
				typ = "hash"
			case hasKey(m.list, k):
				typ = "list"
			case hasKey(m.set, k):
				typ = "set"
			case hasKey(m.zset, k):
				typ = "zset"
			default:
				typ = "none"
			}
			m.mu.Unlock()
			_, _ = fmt.Fprintf(w, "+%s\r\n", typ)
		case "GET":
			m.mu.Lock()
			v, ok := m.data[args[1]]
			m.mu.Unlock()
			if !ok {
				_, _ = w.WriteString("$-1\r\n")
			} else {
				_, _ = fmt.Fprintf(w, "$%d\r\n%s\r\n", len(v), v)
			}
		case "HGETALL":
			m.mu.Lock()
			hm := m.hash[args[1]]
			m.mu.Unlock()
			keys := make([]string, 0, len(hm))
			for k := range hm {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			_, _ = fmt.Fprintf(w, "*%d\r\n", len(keys)*2)
			for _, k := range keys {
				v := hm[k]
				_, _ = fmt.Fprintf(w, "$%d\r\n%s\r\n$%d\r\n%s\r\n", len(k), k, len(v), v)
			}
		case "LRANGE":
			m.mu.Lock()
			l := m.list[args[1]]
			m.mu.Unlock()
			_, _ = fmt.Fprintf(w, "*%d\r\n", len(l))
			for _, el := range l {
				_, _ = fmt.Fprintf(w, "$%d\r\n%s\r\n", len(el), el)
			}
		case "SMEMBERS":
			m.mu.Lock()
			s := m.set[args[1]]
			m.mu.Unlock()
			_, _ = fmt.Fprintf(w, "*%d\r\n", len(s))
			for _, el := range s {
				_, _ = fmt.Fprintf(w, "$%d\r\n%s\r\n", len(el), el)
			}
		case "ZRANGE":
			m.mu.Lock()
			zs := m.zset[args[1]]
			m.mu.Unlock()
			_, _ = fmt.Fprintf(w, "*%d\r\n", len(zs)*2)
			for _, el := range zs {
				sc := strconv.FormatFloat(el.Score, 'f', -1, 64)
				_, _ = fmt.Fprintf(w, "$%d\r\n%s\r\n$%d\r\n%s\r\n", len(el.Member), el.Member, len(sc), sc)
			}
		case "SCAN":
			m.mu.Lock()
			seen := map[string]bool{}
			for k := range m.data {
				seen[k] = true
			}
			for k := range m.hash {
				seen[k] = true
			}
			for k := range m.list {
				seen[k] = true
			}
			for k := range m.set {
				seen[k] = true
			}
			for k := range m.zset {
				seen[k] = true
			}
			m.mu.Unlock()
			keys := make([]string, 0, len(seen))
			for k := range seen {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			_, _ = fmt.Fprintf(w, "*2\r\n$1\r\n0\r\n*%d\r\n", len(keys))
			for _, k := range keys {
				_, _ = fmt.Fprintf(w, "$%d\r\n%s\r\n", len(k), k)
			}
		default:
			_, _ = w.WriteString("+OK\r\n")
		}
		_ = w.Flush()
	}
}

func hasKey[V any](m map[string]V, k string) bool {
	_, ok := m[k]
	return ok
}

func readRESPArray(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return strings.Fields(line), nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for range n {
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		lenLine = strings.TrimRight(lenLine, "\r\n")
		if !strings.HasPrefix(lenLine, "$") {
			return nil, fmt.Errorf("expected bulk string, got %q", lenLine)
		}
		sz, err := strconv.Atoi(lenLine[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:sz]))
	}
	return args, nil
}

type kvSink struct {
	got map[string]string
}

func (s *kvSink) Send(_ context.Context, b *columnar.Batch) error {
	for r := range b.NumRows {
		s.got[string(b.Columns[0].BytesAt(r))] = string(b.Columns[1].BytesAt(r))
	}
	return nil
}

func TestRedisWriterAndReaderRoundtrip(t *testing.T) {
	srv := startMiniRedis(t)
	ctx := context.Background()

	wParam := fmt.Sprintf(`{"uri": "redis://%s/0", "flushDB": true, "batchSize": 2}`, srv.addr())
	w := &Writer{}
	if err := w.Init(json.RawMessage(wParam), "job-redis"); err != nil {
		t.Fatalf("writer.Init: %v", err)
	}
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "key", Type: columnar.TypeString},
			{Name: "value", Type: columnar.TypeString},
		},
	}
	if err := w.Prepare(ctx, schema); err != nil {
		t.Fatalf("writer.Prepare: %v", err)
	}
	defer w.Close()

	sw, err := w.OpenSplit(ctx, "s0")
	if err != nil {
		t.Fatalf("OpenSplit: %v", err)
	}
	b := columnar.NewBatch(schema, 4)
	b.Columns[0].AppendString("user:1")
	b.Columns[1].AppendString("alice")
	b.Columns[0].AppendString("user:2")
	b.Columns[1].AppendString("bob")
	b.Columns[0].AppendString("sys:skip")
	b.Columns[1].AppendString("ignored")
	b.NumRows = 3

	if err := sw.WriteBatch(ctx, b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := sw.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	rParam := fmt.Sprintf(`{"uri": "redis://%s/0", "include": "^user:", "exclude": "skip"}`, srv.addr())
	r := &Reader{}
	if err := r.Init(json.RawMessage(rParam)); err != nil {
		t.Fatalf("reader.Init: %v", err)
	}
	defer r.Close()

	splits, err := r.Plan(1)
	if err != nil || len(splits) != 1 {
		t.Fatalf("Plan: %v", err)
	}
	pool := columnar.NewBoundedPool(r.Schema(), 2, 16)
	sink := &kvSink{got: map[string]string{}}
	if err := r.ReadSplit(ctx, splits[0], pool, sink); err != nil {
		t.Fatalf("ReadSplit: %v", err)
	}
	if len(sink.got) != 2 || sink.got["user:1"] != "alice" || sink.got["user:2"] != "bob" {
		t.Fatalf("unexpected redis read result: %v", sink.got)
	}

	var _ spi.Reader = (*Reader)(nil)
	var _ spi.Writer = (*Writer)(nil)
}

func TestRedisAuthSelectAndComplexTypes(t *testing.T) {
	srv := startMiniRedis(t)
	srv.requirePass = "s3cr3t"
	srv.hash["h:1"] = map[string]string{"a": "1", "b": "2"}
	srv.list["l:1"] = []string{"x", "y"}
	srv.set["s:1"] = []string{"m1", "m2"}
	srv.zset["z:1"] = []zItem{{Score: 1.5, Member: "alpha"}, {Score: 3, Member: "beta"}}

	ctx := context.Background()
	rParam := fmt.Sprintf(`{"uri": "redis://alice:s3cr3t@%s/2"}`, srv.addr())
	r := &Reader{}
	if err := r.Init(json.RawMessage(rParam)); err != nil {
		t.Fatalf("reader.Init: %v", err)
	}
	defer r.Close()

	pool := columnar.NewBoundedPool(r.Schema(), 10, 16)
	sink := &kvSink{got: map[string]string{}}
	splits, _ := r.Plan(1)
	if err := r.ReadSplit(ctx, splits[0], pool, sink); err != nil {
		t.Fatalf("ReadSplit: %v", err)
	}

	srv.mu.Lock()
	gotAuth := append([]string(nil), srv.lastAuth...)
	gotDB := srv.selectedDB
	srv.mu.Unlock()

	if len(gotAuth) != 2 || gotAuth[0] != "alice" || gotAuth[1] != "s3cr3t" {
		t.Fatalf("unexpected AUTH args: %v", gotAuth)
	}
	if gotDB != 2 {
		t.Fatalf("expected SELECT 2, got %d", gotDB)
	}
	if sink.got["h:1"] != `{"a":"1","b":"2"}` {
		t.Fatalf("unexpected hash json: %s", sink.got["h:1"])
	}
	if sink.got["l:1"] != `["x","y"]` {
		t.Fatalf("unexpected list json: %s", sink.got["l:1"])
	}
	if sink.got["s:1"] != `["m1","m2"]` {
		t.Fatalf("unexpected set json: %s", sink.got["s:1"])
	}
	if sink.got["z:1"] != `[{"Score":1.5,"Member":"alpha"},{"Score":3,"Member":"beta"}]` {
		t.Fatalf("unexpected zset json: %s", sink.got["z:1"])
	}
}

func TestRedisClusterRoutingAndRedirects(t *testing.T) {
	n1 := startMiniRedis(t)
	n2 := startMiniRedis(t)
	h1, p1 := n1.hostPort(t)
	h2, p2 := n2.hostPort(t)

	writeSlots := func(w *bufio.Writer) {
		_, _ = fmt.Fprintf(w, "*2\r\n")
		_, _ = fmt.Fprintf(w, "*3\r\n:0\r\n:8191\r\n*2\r\n$%d\r\n%s\r\n:%d\r\n", len(h1), h1, p1)
		_, _ = fmt.Fprintf(w, "*3\r\n:8192\r\n:16383\r\n*2\r\n$%d\r\n%s\r\n:%d\r\n", len(h2), h2, p2)
	}
	n1.slotsHandler = writeSlots
	n2.slotsHandler = writeSlots

	// Pick two keys in opposite slot halves.
	var kLow, kHigh string
	for i := range 10000 {
		k := fmt.Sprintf("k:%d", i)
		s := keySlot(k)
		if kLow == "" && s < 8192 {
			kLow = k
		}
		if kHigh == "" && s >= 8192 {
			kHigh = k
		}
		if kLow != "" && kHigh != "" {
			break
		}
	}

	// Simulate an ASK redirect for kLow -> n2 during migration.
	n1.mu.Lock()
	n1.redirectFn = func(cmd, key string) string {
		if (cmd == "TYPE" || cmd == "GET") && key == kLow {
			return fmt.Sprintf("ASK %d %s", keySlot(key), n2.addr())
		}
		return ""
	}
	n1.mu.Unlock()

	ctx := context.Background()
	wParam := fmt.Sprintf(`{"uri": "%s,%s", "redisCluster": true, "batchSize": 10}`, n1.addr(), n2.addr())
	w := &Writer{}
	if err := w.Init(json.RawMessage(wParam), "job-cluster"); err != nil {
		t.Fatalf("writer.Init: %v", err)
	}
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "key", Type: columnar.TypeString},
			{Name: "value", Type: columnar.TypeString},
		},
	}
	if err := w.Prepare(ctx, schema); err != nil {
		t.Fatalf("writer.Prepare: %v", err)
	}
	defer w.Close()

	sw, _ := w.OpenSplit(ctx, "s0")
	b := columnar.NewBatch(schema, 2)
	b.Columns[0].AppendString(kLow)
	b.Columns[1].AppendString("v-low")
	b.Columns[0].AppendString(kHigh)
	b.Columns[1].AppendString("v-high")
	b.NumRows = 2
	if err := sw.WriteBatch(ctx, b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	n1.mu.Lock()
	lowOnN1 := n1.data[kLow]
	n1.mu.Unlock()
	n2.mu.Lock()
	highOnN2 := n2.data[kHigh]
	n2.data[kLow] = "v-low-migrated"
	n2.mu.Unlock()

	if lowOnN1 != "v-low" || highOnN2 != "v-high" {
		t.Fatalf("unexpected cluster placement: n1[%s]=%q n2[%s]=%q", kLow, lowOnN1, kHigh, highOnN2)
	}

	rParam := fmt.Sprintf(`{"uri": "%s", "redisCluster": true}`, n1.addr())
	r := &Reader{}
	if err := r.Init(json.RawMessage(rParam)); err != nil {
		t.Fatalf("reader.Init: %v", err)
	}
	defer r.Close()
	pool := columnar.NewBoundedPool(r.Schema(), 10, 16)
	sink := &kvSink{got: map[string]string{}}
	splits, _ := r.Plan(1)
	if err := r.ReadSplit(ctx, splits[0], pool, sink); err != nil {
		t.Fatalf("ReadSplit: %v", err)
	}
	n2.mu.Lock()
	sawAsking := n2.sawAsking
	n2.mu.Unlock()
	if !sawAsking {
		t.Fatal("expected ASKING to be sent to redirect target node")
	}
	if sink.got[kLow] != "v-low-migrated" || sink.got[kHigh] != "v-high" {
		t.Fatalf("unexpected cluster read result: %v", sink.got)
	}
}

func TestParseRedisURLAndKeySlot(t *testing.T) {
	u, err := parseRedisURL("rediss://user:pass@localhost/3")
	if err != nil {
		t.Fatalf("parseRedisURL: %v", err)
	}
	if !u.UseTLS || u.Addr != "localhost:6379" || u.Username != "user" || u.Password != "pass" || u.DB != 3 {
		t.Fatalf("unexpected parsed url: %+v", u)
	}
	if _, err := parseRedisURL("http://localhost:6379"); err == nil {
		t.Fatal("expected error for unsupported scheme")
	}
	if keySlot("123456789") != 12739 {
		t.Fatalf("unexpected CRC16 slot for 123456789: %d", keySlot("123456789"))
	}
	if keySlot("a{user:1}b") != keySlot("x{user:1}y") {
		t.Fatal("hash tag keys must map to the same slot")
	}
	if keySlot("a{}b") == keySlot("{}") {
		t.Fatal("empty hash tag must hash the full key")
	}
}

func TestRedisConfigValidation(t *testing.T) {
	r := &Reader{}
	if err := r.Init(json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected error when uri/host missing")
	}
	if err := r.Init(json.RawMessage(`{"uri":"127.0.0.1:6379","include":"["}`)); err == nil {
		t.Fatal("expected error for invalid include regex")
	}
	w := &Writer{}
	if err := w.Init(json.RawMessage(`{"uri":"127.0.0.1:6379","writeMode":"invalid"}`), "j"); err == nil {
		t.Fatal("expected error for invalid writeMode")
	}
}
