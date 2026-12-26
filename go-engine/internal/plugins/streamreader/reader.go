package streamreader

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/go-engine/internal/columnar"
	"github.com/wgzhao/addax/go-engine/internal/plugin"
)

func init() {
	plugin.RegisterReader("streamreader", func() plugin.Reader {
		return &Reader{}
	})
}

type rawParam struct {
	Column           []rawColumn `json:"column"`
	SliceRecordCount int64       `json:"sliceRecordCount"`
	// SplitsPerChannel optionally oversubscribes splits for work stealing (default 4).
	SplitsPerChannel int `json:"splitsPerChannel"`
}

type rawColumn struct {
	Type       string          `json:"type"`
	Value      json.RawMessage `json:"value"`
	Random     string          `json:"random"`
	Incr       string          `json:"incr"`
	Rule       string          `json:"rule"`
	DateFormat string          `json:"dateFormat"`
}

type ruleKind uint8

const (
	ruleConstant ruleKind = iota
	ruleRandom
	ruleIncr
)

type compiledColumn struct {
	dataType columnar.DataType
	kind     ruleKind

	// Constant pre-parsed values.
	isNull     bool
	constStr   string
	constBytes []byte
	constInt   int64
	constFloat float64
	constBool  bool

	// Random bounds.
	minVal int64
	maxVal int64
	scale  int
	pow10  float64

	// Increment parameters.
	startVal int64
	stepVal  int64
}

type splitPayload struct {
	StartOrdinal int64 `json:"startOrdinal"`
	Count        int64 `json:"count"`
}

type Reader struct {
	schema           *columnar.Schema
	columns          []compiledColumn
	sliceRecordCount int64
	splitsPerChannel int
}

const alphanumeric = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

func (r *Reader) Init(raw json.RawMessage) error {
	var p rawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse streamreader parameter: %w", err)
	}
	if len(p.Column) == 0 {
		return fmt.Errorf("streamreader: column is required")
	}
	if p.SliceRecordCount < 1 {
		return fmt.Errorf("streamreader: sliceRecordCount must be > 0")
	}

	r.sliceRecordCount = p.SliceRecordCount
	r.splitsPerChannel = p.SplitsPerChannel
	if r.splitsPerChannel <= 0 {
		r.splitsPerChannel = 4
	}

	fields := make([]columnar.Field, len(p.Column))
	r.columns = make([]compiledColumn, len(p.Column))
	for i, rc := range p.Column {
		cc, err := compileColumn(rc)
		if err != nil {
			return fmt.Errorf("column[%d]: %w", i, err)
		}
		r.columns[i] = cc
		fields[i] = columnar.Field{
			Name: fmt.Sprintf("col_%d", i),
			Type: cc.dataType,
		}
	}
	r.schema = &columnar.Schema{Fields: fields}
	return nil
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

// Plan generates deterministic splits totaling concurrency * sliceRecordCount
// (matching Addax's total record count semantics) while oversubscribing splits
// so workers dynamically balance work.
func (r *Reader) Plan(concurrency int) ([]plugin.Split, error) {
	if concurrency < 1 {
		concurrency = 1
	}
	totalRows := int64(concurrency) * r.sliceRecordCount
	numSplits := concurrency * r.splitsPerChannel
	// Avoid tiny splits for small jobs.
	if totalRows < int64(numSplits)*1024 {
		numSplits = concurrency
	}
	if int64(numSplits) > totalRows {
		numSplits = int(totalRows)
	}

	base := totalRows / int64(numSplits)
	rem := totalRows % int64(numSplits)

	splits := make([]plugin.Split, 0, numSplits)
	var offset int64
	for i := range numSplits {
		cnt := base
		if int64(i) < rem {
			cnt++
		}
		payload, _ := json.Marshal(splitPayload{
			StartOrdinal: offset,
			Count:        cnt,
		})
		splits = append(splits, plugin.Split{
			ID:      fmt.Sprintf("split-%04d", i),
			Payload: payload,
		})
		offset += cnt
	}
	return splits, nil
}

func (r *Reader) ReadSplit(
	ctx context.Context,
	sp plugin.Split,
	pool *columnar.BoundedPool,
	sink plugin.BatchSink,
) error {
	var pl splitPayload
	if err := json.Unmarshal(sp.Payload, &pl); err != nil {
		return fmt.Errorf("decode split payload: %w", err)
	}

	// Deterministic per-split PRNG avoids shared lock contention across workers.
	rng := rand.New(rand.NewPCG(uint64(pl.StartOrdinal)+1, uint64(pl.Count)+0x9e3779b97f4a7c15))
	batchSize := pool.BatchSize()
	remaining := pl.Count
	ordinal := pl.StartOrdinal

	// Scratch buffer for random strings/bytes to avoid per-row allocations.
	var scratch []byte

	for remaining > 0 {
		n := batchSize
		if int64(n) > remaining {
			n = int(remaining)
		}

		batch, err := pool.Acquire(ctx)
		if err != nil {
			return err
		}
		batch.SplitID = sp.ID
		batch.NumRows = n

		// Fill column-by-column for cache locality and tight inner loops.
		for colIdx := range r.columns {
			fillColumn(&r.columns[colIdx], &batch.Columns[colIdx], ordinal, n, rng, &scratch)
		}
		batch.RecomputeBytes()

		if err := sink.Send(ctx, batch); err != nil {
			pool.Release(batch)
			return err
		}

		ordinal += int64(n)
		remaining -= int64(n)
	}
	return nil
}

func (r *Reader) Close() error {
	return nil
}

func fillColumn(
	cc *compiledColumn,
	cv *columnar.ColumnVector,
	startOrdinal int64,
	n int,
	rng *rand.Rand,
	scratch *[]byte,
) {
	switch cc.kind {
	case ruleConstant:
		if cc.isNull {
			for range n {
				cv.AppendNull()
			}
			return
		}
		switch cc.dataType {
		case columnar.TypeLong, columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			v := cc.constInt
			for range n {
				cv.Int64s = append(cv.Int64s, v)
			}
		case columnar.TypeDouble:
			v := cc.constFloat
			for range n {
				cv.Float64s = append(cv.Float64s, v)
			}
		case columnar.TypeBool:
			v := cc.constBool
			for range n {
				cv.Bools = append(cv.Bools, v)
			}
		case columnar.TypeString:
			s := cc.constStr
			for range n {
				cv.Data = append(cv.Data, s...)
				cv.Offsets = append(cv.Offsets, int32(len(cv.Data)))
			}
		case columnar.TypeBytes:
			b := cc.constBytes
			for range n {
				cv.Data = append(cv.Data, b...)
				cv.Offsets = append(cv.Offsets, int32(len(cv.Data)))
			}
		}

	case ruleIncr:
		cur := cc.startVal + startOrdinal*cc.stepVal
		step := cc.stepVal
		for range n {
			cv.Int64s = append(cv.Int64s, cur)
			cur += step
		}

	case ruleRandom:
		span := cc.maxVal - cc.minVal + 1
		switch cc.dataType {
		case columnar.TypeLong, columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			minV := cc.minVal
			for range n {
				cv.Int64s = append(cv.Int64s, minV+rng.Int64N(span))
			}
		case columnar.TypeDouble:
			minF := float64(cc.minVal)
			width := float64(span)
			if cc.scale > 0 {
				pow := cc.pow10
				for range n {
					v := minF + rng.Float64()*width
					cv.Float64s = append(cv.Float64s, math.Round(v*pow)/pow)
				}
			} else {
				for range n {
					cv.Float64s = append(cv.Float64s, minF+rng.Float64()*width)
				}
			}
		case columnar.TypeBool:
			if cc.minVal == 0 {
				for range n {
					cv.Bools = append(cv.Bools, true)
				}
			} else if cc.maxVal == 0 {
				for range n {
					cv.Bools = append(cv.Bools, false)
				}
			} else {
				total := cc.minVal + cc.maxVal
				threshold := cc.minVal
				for range n {
					cv.Bools = append(cv.Bools, rng.Int64N(total) >= threshold)
				}
			}
		case columnar.TypeString, columnar.TypeBytes:
			minLen := int(cc.minVal)
			lenSpan := int(span)
			maxLen := int(cc.maxVal)
			if cap(*scratch) < maxLen {
				*scratch = make([]byte, maxLen)
			}
			buf := *scratch
			for range n {
				l := minLen
				if lenSpan > 1 {
					l += rng.IntN(lenSpan)
				}
				for j := range l {
					buf[j] = alphanumeric[rng.IntN(len(alphanumeric))]
				}
				cv.Data = append(cv.Data, buf[:l]...)
				cv.Offsets = append(cv.Offsets, int32(len(cv.Data)))
			}
		}
	}
}

func compileColumn(rc rawColumn) (compiledColumn, error) {
	dt, err := columnar.ParseDataType(rc.Type)
	if err != nil {
		return compiledColumn{}, err
	}
	cc := compiledColumn{dataType: dt}

	ruleName := strings.ToLower(strings.TrimSpace(rc.Rule))
	rawValStr := rawValueToString(rc.Value)

	switch {
	case ruleName == "random" || (ruleName == "" && strings.TrimSpace(rc.Random) != ""):
		spec := rc.Random
		if ruleName == "random" {
			spec = rawValStr
		}
		if err := parseRandom(&cc, spec); err != nil {
			return cc, err
		}
		return cc, nil

	case ruleName == "incr" || (ruleName == "" && strings.TrimSpace(rc.Incr) != ""):
		spec := rc.Incr
		if ruleName == "incr" {
			spec = rawValStr
		}
		if err := parseIncr(&cc, spec); err != nil {
			return cc, err
		}
		return cc, nil

	default:
		cc.kind = ruleConstant
		if rawValStr == "" || rawValStr == "null" {
			cc.isNull = true
			return cc, nil
		}
		switch dt {
		case columnar.TypeString:
			cc.constStr = rawValStr
		case columnar.TypeBytes:
			cc.constBytes = []byte(rawValStr)
		case columnar.TypeLong:
			v, err := strconv.ParseInt(rawValStr, 10, 64)
			if err != nil {
				return cc, fmt.Errorf("parse long constant %q: %w", rawValStr, err)
			}
			cc.constInt = v
		case columnar.TypeDouble:
			v, err := strconv.ParseFloat(rawValStr, 64)
			if err != nil {
				return cc, fmt.Errorf("parse double constant %q: %w", rawValStr, err)
			}
			cc.constFloat = v
		case columnar.TypeBool:
			v, err := strconv.ParseBool(rawValStr)
			if err != nil {
				return cc, fmt.Errorf("parse bool constant %q: %w", rawValStr, err)
			}
			cc.constBool = v
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			us, err := parseTimestampMicros(rawValStr)
			if err != nil {
				return cc, err
			}
			cc.constInt = us
		}
		return cc, nil
	}
}

func parseRandom(cc *compiledColumn, spec string) error {
	parts := strings.Split(spec, ",")
	if len(parts) < 2 || len(parts) > 3 {
		return fmt.Errorf("invalid random spec %q", spec)
	}
	cc.kind = ruleRandom
	if cc.dataType == columnar.TypeTimestamp || cc.dataType == columnar.TypeTimestampTZ {
		cc.minVal = 1_100_000_000_000_000
		cc.maxVal = 2_100_000_000_000_000
		return nil
	}
	if cc.dataType == columnar.TypeDate {
		minUs, err := parseTimestampMicros(strings.TrimSpace(parts[0]))
		if err != nil {
			return err
		}
		maxUs, err := parseTimestampMicros(strings.TrimSpace(parts[1]))
		if err != nil {
			return err
		}
		cc.minVal, cc.maxVal = minUs, maxUs
		return nil
	}
	minV, err := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
	if err != nil {
		return fmt.Errorf("parse random min: %w", err)
	}
	maxV, err := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
	if err != nil {
		return fmt.Errorf("parse random max: %w", err)
	}
	cc.minVal, cc.maxVal = minV, maxV
	if len(parts) == 3 {
		sc, err := strconv.Atoi(strings.TrimSpace(parts[2]))
		if err != nil {
			return fmt.Errorf("parse random scale: %w", err)
		}
		cc.scale = sc
		cc.pow10 = math.Pow10(sc)
	}
	return nil
}

func parseIncr(cc *compiledColumn, spec string) error {
	if cc.dataType != columnar.TypeLong {
		return fmt.Errorf("incr currently supports long column, got %s", cc.dataType)
	}
	parts := strings.Split(spec, ",")
	if len(parts) < 1 || len(parts) > 2 {
		return fmt.Errorf("invalid incr spec %q", spec)
	}
	startV, err := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
	if err != nil {
		return fmt.Errorf("parse incr start: %w", err)
	}
	stepV := int64(1)
	if len(parts) == 2 {
		stepV, err = strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
		if err != nil {
			return fmt.Errorf("parse incr step: %w", err)
		}
	}
	cc.kind = ruleIncr
	cc.startVal = startV
	cc.stepVal = stepV
	return nil
}

func rawValueToString(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return ""
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		var unquoted string
		if err := json.Unmarshal(raw, &unquoted); err == nil {
			return unquoted
		}
	}
	return s
}

func parseTimestampMicros(s string) (int64, error) {
	if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
		return ms * 1000, nil
	}
	layouts := []string{
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
		time.RFC3339Nano,
		time.RFC3339,
	}
	for _, layout := range layouts {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t.UnixMicro(), nil
		}
	}
	return 0, fmt.Errorf("unsupported date/timestamp value %q", s)
}
