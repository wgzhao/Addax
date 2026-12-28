package redis

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var errNil = errors.New("redis: nil")

type zItem struct {
	Score  float64
	Member string
}

type respError struct {
	Msg string
}

func (e *respError) Error() string {
	return "redis: " + e.Msg
}

func (e *respError) parseRedirect(prefix string) (slot uint16, addr string, ok bool) {
	if !strings.HasPrefix(e.Msg, prefix+" ") {
		return 0, "", false
	}
	parts := strings.Fields(e.Msg)
	if len(parts) != 3 {
		return 0, "", false
	}
	s, err := strconv.Atoi(parts[1])
	if err != nil || s < 0 || s >= 16384 {
		return 0, "", false
	}
	return uint16(s), parts[2], true
}

type parsedRedisURL struct {
	Addr     string
	Username string
	Password string
	DB       int
	UseTLS   bool
}

func parseRedisURL(raw string) (parsedRedisURL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return parsedRedisURL{}, err
	}
	var out parsedRedisURL
	switch u.Scheme {
	case "redis":
	case "rediss":
		out.UseTLS = true
	default:
		return out, fmt.Errorf("unsupported scheme %q", u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return out, errors.New("missing host")
	}
	port := u.Port()
	if port == "" {
		port = "6379"
	}
	out.Addr = net.JoinHostPort(host, port)
	if u.User != nil {
		out.Username = u.User.Username()
		if pw, ok := u.User.Password(); ok {
			out.Password = pw
		}
	}
	path := strings.TrimPrefix(u.Path, "/")
	if path != "" {
		db, err := strconv.Atoi(path)
		if err != nil || db < 0 {
			return out, fmt.Errorf("invalid db %q", path)
		}
		out.DB = db
	}
	return out, nil
}

// crc16Tab is the CRC16-CCITT (XMODEM) lookup table used by Redis Cluster slots.
var crc16Tab = [256]uint16{
	0x0000, 0x1021, 0x2042, 0x3063, 0x4084, 0x50a5, 0x60c6, 0x70e7,
	0x8108, 0x9129, 0xa14a, 0xb16b, 0xc18c, 0xd1ad, 0xe1ce, 0xf1ef,
	0x1231, 0x0210, 0x3273, 0x2252, 0x52b5, 0x4294, 0x72f7, 0x62d6,
	0x9339, 0x8318, 0xb37b, 0xa35a, 0xd3bd, 0xc39c, 0xf3ff, 0xe3de,
	0x2462, 0x3443, 0x0420, 0x1401, 0x64e6, 0x74c7, 0x44a4, 0x5485,
	0xa56a, 0xb54b, 0x8528, 0x9509, 0xe5ee, 0xf5cf, 0xc5ac, 0xd58d,
	0x3653, 0x2672, 0x1611, 0x0630, 0x76d7, 0x66f6, 0x5695, 0x46b4,
	0xb75b, 0xa77a, 0x9719, 0x8738, 0xf7df, 0xe7fe, 0xd79d, 0xc7bc,
	0x48c4, 0x58e5, 0x6886, 0x78a7, 0x0840, 0x1861, 0x2802, 0x3823,
	0xc9cc, 0xd9ed, 0xe98e, 0xf9af, 0x8948, 0x9969, 0xa90a, 0xb92b,
	0x5af5, 0x4ad4, 0x7ab7, 0x6a96, 0x1a71, 0x0a50, 0x3a33, 0x2a12,
	0xdbfd, 0xcbdc, 0xfbbf, 0xeb9e, 0x9b79, 0x8b58, 0xbb3b, 0xab1a,
	0x6ca6, 0x7c87, 0x4ce4, 0x5cc5, 0x2c22, 0x3c03, 0x0c60, 0x1c41,
	0xedae, 0xfd8f, 0xcdec, 0xddcd, 0xad2a, 0xbd0b, 0x8d68, 0x9d49,
	0x7e97, 0x6eb6, 0x5ed5, 0x4ef4, 0x3e13, 0x2e32, 0x1e51, 0x0e70,
	0xff9f, 0xefbe, 0xdfdd, 0xcffc, 0xbf1b, 0xaf3a, 0x9f59, 0x8f78,
	0x9188, 0x81a9, 0xb1ca, 0xa1eb, 0xd10c, 0xc12d, 0xf14e, 0xe16f,
	0x1080, 0x00a1, 0x30c2, 0x20e3, 0x5004, 0x4025, 0x7046, 0x6067,
	0x83b9, 0x9398, 0xa3fb, 0xb3da, 0xc33d, 0xd31c, 0xe37f, 0xf35e,
	0x02b1, 0x1290, 0x22f3, 0x32d2, 0x4235, 0x5214, 0x6277, 0x7256,
	0xb5ea, 0xa5cb, 0x95a8, 0x8589, 0xf56e, 0xe54f, 0xd52c, 0xc50d,
	0x34e2, 0x24c3, 0x14a0, 0x0481, 0x7466, 0x6447, 0x5424, 0x4405,
	0xa7db, 0xb7fa, 0x8799, 0x97b8, 0xe75f, 0xf77e, 0xc71d, 0xd73c,
	0x26d3, 0x36f2, 0x0691, 0x16b0, 0x6657, 0x7676, 0x4615, 0x5634,
	0xd94c, 0xc96d, 0xf90e, 0xe92f, 0x99c8, 0x89e9, 0xb98a, 0xa9ab,
	0x5844, 0x4865, 0x7806, 0x6827, 0x18c0, 0x08e1, 0x3882, 0x28a3,
	0xcb7d, 0xdb5c, 0xeb3f, 0xfb1e, 0x8bf9, 0x9bd8, 0xabbb, 0xbb9a,
	0x4a75, 0x5a54, 0x6a37, 0x7a16, 0x0af1, 0x1ad0, 0x2ab3, 0x3a92,
	0xfd2e, 0xed0f, 0xdd6c, 0xcd4d, 0xbdaa, 0xad8b, 0x9de8, 0x8dc9,
	0x7c26, 0x6c07, 0x5c64, 0x4c45, 0x3ca2, 0x2c83, 0x1ce0, 0x0cc1,
	0xef1f, 0xff3e, 0xcf5d, 0xdf7c, 0xaf9b, 0xbfba, 0x8fd9, 0x9ff8,
	0x6e17, 0x7e36, 0x4e55, 0x5e74, 0x2e93, 0x3eb2, 0x0ed1, 0x1ef0,
}

func keySlot(key string) uint16 {
	s := key
	if start := strings.IndexByte(key, '{'); start >= 0 {
		if end := strings.IndexByte(key[start+1:], '}'); end > 0 {
			s = key[start+1 : start+1+end]
		}
	}
	var crc uint16
	for i := range len(s) {
		crc = (crc << 8) ^ crc16Tab[byte(crc>>8)^s[i]]
	}
	return crc & 0x3FFF
}

type respValue struct {
	kind  byte
	str   string
	num   int64
	arr   []respValue
	isNil bool
}

func (v respValue) asError() *respError {
	if v.kind == '-' {
		return &respError{Msg: v.str}
	}
	return nil
}

func writeRESPCommand(w *bufio.Writer, args []string) error {
	if _, err := fmt.Fprintf(w, "*%d\r\n", len(args)); err != nil {
		return err
	}
	for _, a := range args {
		if _, err := fmt.Fprintf(w, "$%d\r\n%s\r\n", len(a), a); err != nil {
			return err
		}
	}
	return nil
}

func readRESPValue(r *bufio.Reader) (respValue, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return respValue{}, err
	}
	if len(line) < 3 || line[len(line)-2] != '\r' {
		return respValue{}, fmt.Errorf("redis: malformed RESP line %q", line)
	}
	prefix := line[0]
	payload := line[1 : len(line)-2]
	switch prefix {
	case '+', '-':
		return respValue{kind: prefix, str: payload}, nil
	case ':':
		n, err := strconv.ParseInt(payload, 10, 64)
		if err != nil {
			return respValue{}, fmt.Errorf("redis: invalid integer %q: %w", payload, err)
		}
		return respValue{kind: ':', num: n}, nil
	case '$':
		sz, err := strconv.Atoi(payload)
		if err != nil {
			return respValue{}, fmt.Errorf("redis: invalid bulk length %q: %w", payload, err)
		}
		if sz < 0 {
			return respValue{kind: '$', isNil: true}, nil
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return respValue{}, err
		}
		if buf[sz] != '\r' || buf[sz+1] != '\n' {
			return respValue{}, errors.New("redis: malformed bulk terminator")
		}
		return respValue{kind: '$', str: string(buf[:sz])}, nil
	case '*':
		n, err := strconv.Atoi(payload)
		if err != nil {
			return respValue{}, fmt.Errorf("redis: invalid array length %q: %w", payload, err)
		}
		if n < 0 {
			return respValue{kind: '*', isNil: true}, nil
		}
		arr := make([]respValue, n)
		for i := range n {
			el, err := readRESPValue(r)
			if err != nil {
				return respValue{}, err
			}
			arr[i] = el
		}
		return respValue{kind: '*', arr: arr}, nil
	default:
		return respValue{}, fmt.Errorf("redis: unknown RESP prefix %q", prefix)
	}
}

type redisConn struct {
	addr    string
	conn    net.Conn
	r       *bufio.Reader
	w       *bufio.Writer
	timeout time.Duration
}

func dialRedisConn(ctx context.Context, addr string, cfg commonConfig, isCluster bool) (*redisConn, error) {
	d := net.Dialer{Timeout: cfg.Timeout}
	var nc net.Conn
	var err error
	if cfg.UseTLS {
		host, _, splitErr := net.SplitHostPort(addr)
		if splitErr != nil {
			host = addr
		}
		td := tls.Dialer{
			NetDialer: &d,
			Config:    &tls.Config{ServerName: host},
		}
		nc, err = td.DialContext(ctx, "tcp", addr)
	} else {
		nc, err = d.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, err
	}
	rc := &redisConn{
		addr:    addr,
		conn:    nc,
		r:       bufio.NewReaderSize(nc, 32*1024),
		w:       bufio.NewWriterSize(nc, 32*1024),
		timeout: cfg.Timeout,
	}
	if cfg.Password != "" || cfg.Username != "" {
		var authCmd []string
		if cfg.Username != "" {
			authCmd = []string{"AUTH", cfg.Username, cfg.Password}
		} else {
			authCmd = []string{"AUTH", cfg.Password}
		}
		if _, err := rc.do(ctx, authCmd...); err != nil {
			_ = nc.Close()
			return nil, fmt.Errorf("AUTH failed: %w", err)
		}
	}
	if !isCluster && cfg.DB != 0 {
		if _, err := rc.do(ctx, "SELECT", strconv.Itoa(cfg.DB)); err != nil {
			_ = nc.Close()
			return nil, fmt.Errorf("SELECT %d failed: %w", cfg.DB, err)
		}
	}
	return rc, nil
}

func (c *redisConn) setDeadline(ctx context.Context) {
	if dl, ok := ctx.Deadline(); ok {
		_ = c.conn.SetDeadline(dl)
		return
	}
	if c.timeout > 0 {
		_ = c.conn.SetDeadline(time.Now().Add(c.timeout))
	}
}

func (c *redisConn) do(ctx context.Context, args ...string) (respValue, error) {
	c.setDeadline(ctx)
	if err := writeRESPCommand(c.w, args); err != nil {
		return respValue{}, err
	}
	if err := c.w.Flush(); err != nil {
		return respValue{}, err
	}
	v, err := readRESPValue(c.r)
	if err != nil {
		return respValue{}, err
	}
	if re := v.asError(); re != nil {
		return v, re
	}
	return v, nil
}

func (c *redisConn) pipeline(ctx context.Context, cmds [][]string) ([]respValue, error) {
	c.setDeadline(ctx)
	for _, cmd := range cmds {
		if err := writeRESPCommand(c.w, cmd); err != nil {
			return nil, err
		}
	}
	if err := c.w.Flush(); err != nil {
		return nil, err
	}
	out := make([]respValue, len(cmds))
	for i := range cmds {
		v, err := readRESPValue(c.r)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

func (c *redisConn) close() error {
	return c.conn.Close()
}

type slotRange struct {
	start  uint16
	end    uint16
	master string
}

type respClient struct {
	cfg       commonConfig
	isCluster bool

	mu      sync.Mutex
	conns   map[string]*redisConn
	slots   []slotRange
	masters []string
}

func newRespClient(cfg commonConfig) *respClient {
	return &respClient{
		cfg:       cfg,
		isCluster: cfg.RedisCluster || len(cfg.Addrs) > 1,
		conns:     map[string]*redisConn{},
	}
}

func (c *respClient) getConn(ctx context.Context, addr string) (*redisConn, error) {
	c.mu.Lock()
	rc, ok := c.conns[addr]
	c.mu.Unlock()
	if ok {
		return rc, nil
	}
	rc, err := dialRedisConn(ctx, addr, c.cfg, c.isCluster)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if existing, exists := c.conns[addr]; exists {
		c.mu.Unlock()
		_ = rc.close()
		return existing, nil
	}
	c.conns[addr] = rc
	c.mu.Unlock()
	return rc, nil
}

func (c *respClient) dropConn(addr string) {
	c.mu.Lock()
	rc, ok := c.conns[addr]
	delete(c.conns, addr)
	c.mu.Unlock()
	if ok {
		_ = rc.close()
	}
}

func (c *respClient) ensureSlots(ctx context.Context) error {
	c.mu.Lock()
	ready := len(c.slots) > 0
	c.mu.Unlock()
	if ready {
		return nil
	}
	return c.refreshSlots(ctx)
}

func (c *respClient) refreshSlots(ctx context.Context) error {
	candidates := append([]string(nil), c.cfg.Addrs...)
	c.mu.Lock()
	for _, m := range c.masters {
		candidates = append(candidates, m)
	}
	c.mu.Unlock()

	seen := map[string]bool{}
	var lastErr error
	for _, addr := range candidates {
		if seen[addr] {
			continue
		}
		seen[addr] = true
		rc, err := c.getConn(ctx, addr)
		if err != nil {
			lastErr = err
			continue
		}
		v, err := rc.do(ctx, "CLUSTER", "SLOTS")
		if err != nil {
			if _, ok := err.(*respError); !ok {
				c.dropConn(addr)
			}
			lastErr = err
			continue
		}
		ranges, masters, parseErr := parseClusterSlots(v)
		if parseErr != nil {
			lastErr = parseErr
			continue
		}
		c.mu.Lock()
		c.slots = ranges
		c.masters = masters
		c.mu.Unlock()
		return nil
	}
	if lastErr != nil {
		return fmt.Errorf("CLUSTER SLOTS failed: %w", lastErr)
	}
	return errors.New("CLUSTER SLOTS failed: no reachable seed node")
}

func parseClusterSlots(v respValue) ([]slotRange, []string, error) {
	if v.kind != '*' {
		return nil, nil, fmt.Errorf("unexpected CLUSTER SLOTS reply type %q", v.kind)
	}
	ranges := make([]slotRange, 0, len(v.arr))
	masterSet := map[string]bool{}
	for _, entry := range v.arr {
		if entry.kind != '*' || len(entry.arr) < 3 {
			continue
		}
		start := uint16(entry.arr[0].num)
		end := uint16(entry.arr[1].num)
		node := entry.arr[2]
		if node.kind != '*' || len(node.arr) < 2 {
			continue
		}
		host := node.arr[0].str
		port := strconv.FormatInt(node.arr[1].num, 10)
		addr := net.JoinHostPort(host, port)
		ranges = append(ranges, slotRange{start: start, end: end, master: addr})
		masterSet[addr] = true
	}
	if len(ranges) == 0 {
		return nil, nil, errors.New("CLUSTER SLOTS returned empty topology")
	}
	sort.Slice(ranges, func(i, j int) bool {
		return ranges[i].start < ranges[j].start
	})
	masters := make([]string, 0, len(masterSet))
	for m := range masterSet {
		masters = append(masters, m)
	}
	sort.Strings(masters)
	return ranges, masters, nil
}

func (c *respClient) updateSlot(slot uint16, addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.slots {
		if slot >= c.slots[i].start && slot <= c.slots[i].end {
			if c.slots[i].start == c.slots[i].end {
				c.slots[i].master = addr
			}
			break
		}
	}
}

func (c *respClient) nodeForKey(key string) string {
	if !c.isCluster {
		return c.cfg.Addrs[0]
	}
	slot := keySlot(key)
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range c.slots {
		if slot >= r.start && slot <= r.end {
			return r.master
		}
	}
	return c.cfg.Addrs[0]
}

func (c *respClient) doNode(ctx context.Context, addr string, args ...string) (respValue, error) {
	rc, err := c.getConn(ctx, addr)
	if err != nil {
		return respValue{}, err
	}
	v, err := rc.do(ctx, args...)
	if err != nil {
		if _, ok := err.(*respError); !ok {
			c.dropConn(addr)
			rc, err = c.getConn(ctx, addr)
			if err != nil {
				return respValue{}, err
			}
			v, err = rc.do(ctx, args...)
			if err != nil {
				if _, ok := err.(*respError); !ok {
					c.dropConn(addr)
				}
				return v, err
			}
		} else {
			return v, err
		}
	}
	return v, nil
}

func (c *respClient) doKey(ctx context.Context, key string, args ...string) (respValue, error) {
	if !c.isCluster {
		return c.doNode(ctx, c.cfg.Addrs[0], args...)
	}
	if err := c.ensureSlots(ctx); err != nil {
		return respValue{}, err
	}
	addr := c.nodeForKey(key)
	askNext := false
	for range 5 {
		rc, err := c.getConn(ctx, addr)
		if err != nil {
			return respValue{}, err
		}
		if askNext {
			if _, err := rc.do(ctx, "ASKING"); err != nil {
				c.dropConn(addr)
				return respValue{}, err
			}
			askNext = false
		}
		v, err := rc.do(ctx, args...)
		if err == nil {
			return v, nil
		}
		re, ok := err.(*respError)
		if !ok {
			c.dropConn(addr)
			return respValue{}, err
		}
		if slot, target, moved := re.parseRedirect("MOVED"); moved {
			c.updateSlot(slot, target)
			addr = target
			_ = c.refreshSlots(ctx)
			continue
		}
		if _, target, ask := re.parseRedirect("ASK"); ask {
			addr = target
			askNext = true
			continue
		}
		return v, re
	}
	return respValue{}, fmt.Errorf("redis: too many redirects for key %q", key)
}

func (c *respClient) ping(ctx context.Context) error {
	if !c.isCluster {
		_, err := c.doNode(ctx, c.cfg.Addrs[0], "PING")
		return err
	}
	if err := c.ensureSlots(ctx); err != nil {
		return err
	}
	c.mu.Lock()
	masters := append([]string(nil), c.masters...)
	c.mu.Unlock()
	for _, m := range masters {
		if _, err := c.doNode(ctx, m, "PING"); err != nil {
			return err
		}
	}
	return nil
}

func (c *respClient) flushDB(ctx context.Context) error {
	if !c.isCluster {
		_, err := c.doNode(ctx, c.cfg.Addrs[0], "FLUSHDB")
		return err
	}
	if err := c.ensureSlots(ctx); err != nil {
		return err
	}
	c.mu.Lock()
	masters := append([]string(nil), c.masters...)
	c.mu.Unlock()
	for _, m := range masters {
		if _, err := c.doNode(ctx, m, "FLUSHDB"); err != nil {
			return err
		}
	}
	return nil
}

func (c *respClient) scanAll(ctx context.Context, match string, count int, fn func(keys []string) error) error {
	var nodes []string
	if !c.isCluster {
		nodes = []string{c.cfg.Addrs[0]}
	} else {
		if err := c.ensureSlots(ctx); err != nil {
			return err
		}
		c.mu.Lock()
		nodes = append([]string(nil), c.masters...)
		c.mu.Unlock()
	}
	countStr := strconv.Itoa(count)
	for _, addr := range nodes {
		cursor := "0"
		for {
			v, err := c.doNode(ctx, addr, "SCAN", cursor, "MATCH", match, "COUNT", countStr)
			if err != nil {
				return err
			}
			if v.kind != '*' || len(v.arr) < 2 {
				return fmt.Errorf("unexpected SCAN reply type %q", v.kind)
			}
			nextCursor := v.arr[0].str
			keyArr := v.arr[1]
			keys := make([]string, 0, len(keyArr.arr))
			for _, k := range keyArr.arr {
				keys = append(keys, k.str)
			}
			if len(keys) > 0 {
				if err := fn(keys); err != nil {
					return err
				}
			}
			cursor = nextCursor
			if cursor == "0" || cursor == "" {
				break
			}
		}
	}
	return nil
}

func (c *respClient) keyType(ctx context.Context, key string) (string, error) {
	v, err := c.doKey(ctx, key, "TYPE", key)
	if err != nil {
		return "", err
	}
	return v.str, nil
}

func (c *respClient) get(ctx context.Context, key string) (string, error) {
	v, err := c.doKey(ctx, key, "GET", key)
	if err != nil {
		return "", err
	}
	if v.isNil {
		return "", errNil
	}
	return v.str, nil
}

func (c *respClient) hGetAll(ctx context.Context, key string) (map[string]string, error) {
	v, err := c.doKey(ctx, key, "HGETALL", key)
	if err != nil {
		return nil, err
	}
	m := make(map[string]string, len(v.arr)/2)
	for i := 0; i+1 < len(v.arr); i += 2 {
		m[v.arr[i].str] = v.arr[i+1].str
	}
	return m, nil
}

func (c *respClient) lRange(ctx context.Context, key string, start, stop int64) ([]string, error) {
	v, err := c.doKey(ctx, key, "LRANGE", key, strconv.FormatInt(start, 10), strconv.FormatInt(stop, 10))
	if err != nil {
		return nil, err
	}
	out := make([]string, len(v.arr))
	for i, el := range v.arr {
		out[i] = el.str
	}
	return out, nil
}

func (c *respClient) sMembers(ctx context.Context, key string) ([]string, error) {
	v, err := c.doKey(ctx, key, "SMEMBERS", key)
	if err != nil {
		return nil, err
	}
	out := make([]string, len(v.arr))
	for i, el := range v.arr {
		out[i] = el.str
	}
	return out, nil
}

func (c *respClient) zRangeWithScores(ctx context.Context, key string, start, stop int64) ([]zItem, error) {
	v, err := c.doKey(ctx, key, "ZRANGE", key, strconv.FormatInt(start, 10), strconv.FormatInt(stop, 10), "WITHSCORES")
	if err != nil {
		return nil, err
	}
	out := make([]zItem, 0, len(v.arr)/2)
	for i := 0; i+1 < len(v.arr); i += 2 {
		score, err := strconv.ParseFloat(v.arr[i+1].str, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid zset score %q: %w", v.arr[i+1].str, err)
		}
		out = append(out, zItem{Score: score, Member: v.arr[i].str})
	}
	return out, nil
}

func (c *respClient) execPipeline(ctx context.Context, cmds [][]string) error {
	if len(cmds) == 0 {
		return nil
	}
	if !c.isCluster {
		addr := c.cfg.Addrs[0]
		rc, err := c.getConn(ctx, addr)
		if err != nil {
			return err
		}
		replies, err := rc.pipeline(ctx, cmds)
		if err != nil {
			c.dropConn(addr)
			return err
		}
		for _, rep := range replies {
			if re := rep.asError(); re != nil {
				return re
			}
		}
		return nil
	}

	if err := c.ensureSlots(ctx); err != nil {
		return err
	}
	groups := map[string][][]string{}
	for _, cmd := range cmds {
		addr := c.nodeForKey(cmd[1])
		groups[addr] = append(groups[addr], cmd)
	}
	var movedSeen bool
	var retry [][]string
	var askRetry []struct {
		addr string
		cmd  []string
	}
	for addr, gcmds := range groups {
		rc, err := c.getConn(ctx, addr)
		if err != nil {
			return err
		}
		replies, err := rc.pipeline(ctx, gcmds)
		if err != nil {
			c.dropConn(addr)
			return err
		}
		for i, rep := range replies {
			re := rep.asError()
			if re == nil {
				continue
			}
			if slot, target, moved := re.parseRedirect("MOVED"); moved {
				c.updateSlot(slot, target)
				movedSeen = true
				retry = append(retry, gcmds[i])
				continue
			}
			if _, target, ask := re.parseRedirect("ASK"); ask {
				askRetry = append(askRetry, struct {
					addr string
					cmd  []string
				}{addr: target, cmd: gcmds[i]})
				continue
			}
			return re
		}
	}
	if movedSeen {
		_ = c.refreshSlots(ctx)
		for _, cmd := range retry {
			if _, err := c.doKey(ctx, cmd[1], cmd...); err != nil {
				return err
			}
		}
	}
	for _, item := range askRetry {
		rc, err := c.getConn(ctx, item.addr)
		if err != nil {
			return err
		}
		if _, err := rc.do(ctx, "ASKING"); err != nil {
			c.dropConn(item.addr)
			return err
		}
		if _, err := rc.do(ctx, item.cmd...); err != nil {
			return err
		}
	}
	return nil
}

func (c *respClient) close() error {
	c.mu.Lock()
	conns := c.conns
	c.conns = map[string]*redisConn{}
	c.mu.Unlock()
	var firstErr error
	for _, rc := range conns {
		if err := rc.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
