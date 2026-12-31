package api

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
)

const (
	// DefaultTradeCalendarURL matches addax-admin's TradeCalendarService default.
	// Plain HTTP returns the same payload as HTTPS without requiring the missing
	// intermediate CA on the remote endpoint; HTTPS URLs are also supported via
	// the bundled intermediate certificate below.
	DefaultTradeCalendarURL     = "http://www.ciis.com.hk/hongkong/transactionCalendar/queryTransactionCalendar.do"
	DefaultTradeCalendarTimeout = 15 * time.Second

	tradeCalendarSourceSSE      = "SSE"
	tradeCalendarSourceFallback = "FALLBACK"

	// A calendar year always has more weekday holidays than this; fewer indicates
	// an unpublished year or a changed response payload.
	minRemoteRestDays        = 5
	maxTradeCalendarBodySize = 4 << 20
)

// The remote counter server omits this RapidSSL intermediate CA during TLS
// handshakes; appending it completes the chain to the system root store without
// weakening certificate verification.
//
//go:embed certs/rapidssl-tls-rsa-ca-g1.pem
var bundledRapidSSLIntermediateCA []byte

// TradeCalendarRefreshResult matches addax-admin's RefreshResult payload.
type TradeCalendarRefreshResult struct {
	Year         int      `json:"year"`
	Source       string   `json:"source"`
	TradingDays  int      `json:"tradingDays"`
	Added        int      `json:"added"`
	Removed      int      `json:"removed"`
	RemovedDates []string `json:"removedDates"`
	Warning      string   `json:"warning,omitempty"`
}

func buildTradeCalendarCertPool() (*x509.CertPool, error) {
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	if len(bundledRapidSSLIntermediateCA) > 0 {
		if ok := pool.AppendCertsFromPEM(bundledRapidSSLIntermediateCA); !ok {
			return nil, errors.New("failed to parse bundled RapidSSL intermediate CA certificate")
		}
	}
	return pool, nil
}

func newTradeCalendarHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = DefaultTradeCalendarTimeout
	}
	connectTimeout := timeout
	if connectTimeout > 10*time.Second {
		connectTimeout = 10 * time.Second
	}
	tr := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   connectTimeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout:   connectTimeout,
		ResponseHeaderTimeout: timeout,
	}
	if pool, err := buildTradeCalendarCertPool(); err == nil {
		tr.TLSClientConfig = &tls.Config{
			RootCAs:    pool,
			MinVersion: tls.VersionTLS12,
		}
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: tr,
	}
}

func (s *Server) tradeCalendarEndpoint() string {
	if v := strings.TrimSpace(s.opts.TradeCalendarURL); v != "" {
		return v
	}
	return DefaultTradeCalendarURL
}

func (s *Server) fetchRemoteTradingDays(ctx context.Context, year int) (map[string]time.Time, error) {
	rawURL := s.tradeCalendarEndpoint()
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("invalid trade calendar URL %q", rawURL)
	}
	s.logf("INFO: fetching %d trading calendar from %s", year, rawURL)

	form := url.Values{}
	form.Set("year", fmt.Sprintf("%04d-01", year))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rawURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	origin := parsed.Scheme + "://" + parsed.Host
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded; charset=UTF-8")
	req.Header.Set("Origin", origin)
	req.Header.Set("Referer", origin+"/")
	req.Header.Set("User-Agent", "addax-server trade-calendar refresh")

	client := s.tradeCalClient
	if client == nil {
		client = newTradeCalendarHTTPClient(s.opts.TradeCalendarTimeout)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxTradeCalendarBodySize+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxTradeCalendarBodySize {
		return nil, errors.New("response body exceeds 4 MiB limit")
	}
	return parseRemoteTradeCalendar(body, year)
}

func parseRemoteTradeCalendar(body []byte, year int) (map[string]time.Time, error) {
	var envelope struct {
		TransactionCalendars json.RawMessage `json:"transactionCalendars"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return nil, fmt.Errorf("invalid JSON response: %w", err)
	}
	if len(envelope.TransactionCalendars) == 0 {
		return nil, errors.New("响应结构已变化（缺少 transactionCalendars）")
	}
	var groups []json.RawMessage
	if err := json.Unmarshal(envelope.TransactionCalendars, &groups); err != nil {
		return nil, errors.New("响应结构已变化（transactionCalendars 不是数组）")
	}

	rest := make(map[string]bool)
	for _, grpRaw := range groups {
		var entries []struct {
			MarketType string `json:"marketType"`
			RestDate   string `json:"restDate"`
		}
		if err := json.Unmarshal(grpRaw, &entries); err != nil {
			continue
		}
		for _, entry := range entries {
			if entry.MarketType != tradeCalendarSourceSSE {
				continue
			}
			raw := strings.TrimSpace(entry.RestDate)
			t, err := time.Parse("2006-01-02", raw)
			if err != nil {
				return nil, fmt.Errorf("无法解析的休市日：%s", raw)
			}
			if t.Year() == year {
				rest[t.Format("20060102")] = true
			}
		}
	}
	if len(rest) < minRemoteRestDays {
		return nil, fmt.Errorf("未返回 %d 年交易日历（SSE 休市日仅 %d 条）", year, len(rest))
	}

	trading := weekdaysOfYear(year)
	for key := range rest {
		delete(trading, key)
	}
	return trading, nil
}

func weekdaysOfYear(year int) map[string]time.Time {
	days := make(map[string]time.Time, 262)
	start := time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(year, 12, 31, 0, 0, 0, 0, time.UTC)
	for cur := start; !cur.After(end); cur = cur.AddDate(0, 0, 1) {
		wd := cur.Weekday()
		if wd != time.Saturday && wd != time.Sunday {
			days[cur.Format("20060102")] = cur
		}
	}
	return days
}

// fallbackTradingDays uses fixed holiday rules (Jan 1-3 and Oct 1-7) on
// weekdays when the official remote source cannot be fetched.
func fallbackTradingDays(year int) map[string]time.Time {
	days := weekdaysOfYear(year)
	for day := 1; day <= 3; day++ {
		delete(days, fmt.Sprintf("%04d01%02d", year, day))
	}
	for day := 1; day <= 7; day++ {
		delete(days, fmt.Sprintf("%04d10%02d", year, day))
	}
	return days
}

func truncateReason(err error) string {
	if err == nil {
		return "unknown error"
	}
	msg := strings.TrimSpace(err.Error())
	if msg == "" {
		return fmt.Sprintf("%T", err)
	}
	runes := []rune(msg)
	if len(runes) > 160 {
		return string(runes[:160]) + "…"
	}
	return msg
}

func (s *Server) handleRefreshTradeCalendar(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	name, code, err := parseCalendarDict(r.PathValue("calendar"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if code != store.DictCodeTradeDay {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("仅交易日历（%d）支持年度补全", store.DictCodeTradeDay))
		return
	}
	year, err := strconv.Atoi(strings.TrimSpace(r.PathValue("year")))
	if err != nil || year < 2000 || year > 2100 {
		writeError(w, http.StatusBadRequest, "year must be between 2000 and 2100")
		return
	}

	source := tradeCalendarSourceSSE
	warning := ""
	trading, err := s.fetchRemoteTradingDays(r.Context(), year)
	if err != nil {
		source = tradeCalendarSourceFallback
		warning = fmt.Sprintf(
			"无法获取 %d 年交易日历（%s），已按默认规则补全：不含周六日，并扣除元旦 1 月 1-3 日、国庆 10 月 1-7 日。该规则不含春节等其它节假日，请人工核对后维护。",
			year, truncateReason(err),
		)
		s.logf("WARN: failed to fetch %d trading calendar from %s: %v; falling back to fixed holiday rule",
			year, s.tradeCalendarEndpoint(), err)
		trading = fallbackTradingDays(year)
	}

	prefix := fmt.Sprintf("%04d", year)
	items, err := s.store.ListSysItems(r.Context(), code)
	if err != nil {
		s.logf("ERROR: failed to list existing trade calendar dates for %d: %v", year, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	existing := make(map[string]bool, len(items))
	for _, it := range items {
		if strings.HasPrefix(it.ItemKey, prefix) {
			existing[it.ItemKey] = true
		}
	}

	dirty := false
	defer func() {
		if dirty && s.scheduler != nil && s.scheduler.Calendar() != nil {
			s.scheduler.Calendar().Invalidate()
		}
	}()

	removedDates := make([]string, 0)
	if source == tradeCalendarSourceSSE {
		// Official data is authoritative for the year: remove non-trading dates so
		// the scheduling gate cannot mistakenly collect on a holiday. Fallback data
		// is strictly additive so an outage never wipes manually curated holidays.
		for key := range existing {
			if _, keep := trading[key]; keep {
				continue
			}
			compact, dash, parseErr := scheduler.ParseCompactOrDashDate(key)
			if parseErr != nil {
				continue
			}
			if err := s.store.DeleteSysItem(r.Context(), code, compact); err != nil {
				s.logf("ERROR: failed to delete obsolete trade calendar date %s: %v", compact, err)
				writeError(w, http.StatusInternalServerError, err.Error())
				return
			}
			dirty = true
			removedDates = append(removedDates, dash)
		}
		sort.Strings(removedDates)
	}

	keys := make([]string, 0, len(trading))
	for k := range trading {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	remark := "柜台交易日历"
	if source == tradeCalendarSourceFallback {
		remark = "默认规则(接口不可用)"
	}
	now := time.Now().UnixMilli()
	added := 0
	for _, key := range keys {
		if existing[key] {
			continue
		}
		inserted, err := s.store.InsertSysItemIfAbsent(r.Context(), &store.SysItem{
			DictCode:  code,
			ItemKey:   key,
			ItemValue: key,
			Remark:    remark,
			UpdatedAt: now,
		})
		if err != nil {
			s.logf("ERROR: failed to insert trade calendar date %s: %v", key, err)
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if inserted {
			dirty = true
			added++
		}
	}

	result := TradeCalendarRefreshResult{
		Year:         year,
		Source:       source,
		TradingDays:  len(trading),
		Added:        added,
		Removed:      len(removedDates),
		RemovedDates: removedDates,
		Warning:      warning,
	}
	s.recordAudit(r, "calendar.refresh_trade", "calendar", name, "", store.AuditOutcomeSuccess, map[string]any{
		"year":        year,
		"source":      source,
		"tradingDays": result.TradingDays,
		"added":       result.Added,
		"removed":     result.Removed,
	})
	s.logf("INFO: trading calendar refresh finished: year=%d source=%s tradingDays=%d added=%d removed=%d existing=%d",
		year, source, result.TradingDays, result.Added, result.Removed, len(existing))
	writeJSON(w, http.StatusOK, result)
}
