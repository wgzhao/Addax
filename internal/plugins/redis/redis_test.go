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

// miniRedis is a tiny RESP2 mock server for testing go-redis/v9 roundtrips without Docker.
type miniRedis struct {
	ln   net.Listener
	mu   sync.Mutex
	data map[string]string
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

func (m *miniRedis) handle(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	for {
		args, err := readRESPArray(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		cmd := strings.ToUpper(args[0])
		switch cmd {
		case "HELLO":
			_, _ = w.WriteString("-ERR unknown command 'HELLO'\r\n")
		case "CLIENT":
			_, _ = w.WriteString("+OK\r\n")
		case "PING":
			_, _ = w.WriteString("+PONG\r\n")
		case "FLUSHDB":
			m.mu.Lock()
			m.data = map[string]string{}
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
			_, ok := m.data[args[1]]
			m.mu.Unlock()
			if ok {
				_, _ = w.WriteString("+string\r\n")
			} else {
				_, _ = w.WriteString("+none\r\n")
			}
		case "GET":
			m.mu.Lock()
			v, ok := m.data[args[1]]
			m.mu.Unlock()
			if !ok {
				_, _ = w.WriteString("$-1\r\n")
			} else {
				_, _ = fmt.Fprintf(w, "$%d\r\n%s\r\n", len(v), v)
			}
		case "SCAN":
			m.mu.Lock()
			keys := make([]string, 0, len(m.data))
			for k := range m.data {
				keys = append(keys, k)
			}
			m.mu.Unlock()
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

	wParam := fmt.Sprintf(`{"uri": "redis://%s/0", "flushDB": true, "batchSize": 2}`, srv.ln.Addr().String())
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

	rParam := fmt.Sprintf(`{"uri": "redis://%s/0", "include": "^user:", "exclude": "skip"}`, srv.ln.Addr().String())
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
