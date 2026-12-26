package transformer

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
)

type rawParam struct {
	ColumnIndex int      `json:"columnIndex"`
	Paras       []string `json:"paras"`
}

// Step represents one compiled field transformation or row filter.
type Step interface {
	// TransformCell transforms a single cell value (str, isNull) and returns
	// (newStr, newIsNull, dropRow, err).
	ColIndex() int
	ApplyCell(val string, isNull bool) (string, bool, bool, error)
}

// Chain executes an ordered sequence of built-in Addax transformers on each batch.
type Chain struct {
	steps []Step
}

// NewChain compiles transformer specs from job.content[].transformer.
// Returns nil when specs is empty so callers can take a zero-overhead fast path.
func NewChain(specs []config.TransformerSpec) (*Chain, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	steps := make([]Step, 0, len(specs))
	for i, sp := range specs {
		var p rawParam
		if len(sp.Parameter) > 0 {
			if err := json.Unmarshal(sp.Parameter, &p); err != nil {
				return nil, fmt.Errorf("transformer[%d] (%s) parameter: %w", i, sp.Name, err)
			}
		}
		if p.ColumnIndex < 0 {
			return nil, fmt.Errorf("transformer[%d] (%s): columnIndex must be >= 0", i, sp.Name)
		}
		step, err := compileStep(strings.ToLower(strings.TrimSpace(sp.Name)), p)
		if err != nil {
			return nil, fmt.Errorf("transformer[%d] (%s): %w", i, sp.Name, err)
		}
		steps = append(steps, step)
	}
	return &Chain{steps: steps}, nil
}

func compileStep(name string, p rawParam) (Step, error) {
	switch name {
	case "dx_substr":
		if len(p.Paras) < 2 {
			return nil, fmt.Errorf("dx_substr requires paras [startIndex, length]")
		}
		start, err := strconv.Atoi(strings.TrimSpace(p.Paras[0]))
		if err != nil || start < 0 {
			return nil, fmt.Errorf("dx_substr invalid startIndex %q", p.Paras[0])
		}
		length, err := strconv.Atoi(strings.TrimSpace(p.Paras[1]))
		if err != nil || length < 0 {
			return nil, fmt.Errorf("dx_substr invalid length %q", p.Paras[1])
		}
		return &substrStep{col: p.ColumnIndex, start: start, length: length}, nil

	case "dx_replace":
		if len(p.Paras) == 2 {
			return &replaceAllStep{col: p.ColumnIndex, oldStr: p.Paras[0], newStr: p.Paras[1]}, nil
		}
		if len(p.Paras) < 3 {
			return nil, fmt.Errorf("dx_replace requires paras [startIndex, length, replacement] or [old, new]")
		}
		start, err := strconv.Atoi(strings.TrimSpace(p.Paras[0]))
		if err != nil || start < 0 {
			return nil, fmt.Errorf("dx_replace invalid startIndex %q", p.Paras[0])
		}
		length, err := strconv.Atoi(strings.TrimSpace(p.Paras[1]))
		if err != nil || length < 0 {
			return nil, fmt.Errorf("dx_replace invalid length %q", p.Paras[1])
		}
		return &replaceRangeStep{col: p.ColumnIndex, start: start, length: length, repl: p.Paras[2]}, nil

	case "dx_pad":
		if len(p.Paras) < 3 {
			return nil, fmt.Errorf("dx_pad requires paras [l|r, length, padStr]")
		}
		dir := strings.ToLower(strings.TrimSpace(p.Paras[0]))
		if dir != "l" && dir != "r" {
			return nil, fmt.Errorf("dx_pad direction must be 'l' or 'r', got %q", p.Paras[0])
		}
		targetLen, err := strconv.Atoi(strings.TrimSpace(p.Paras[1]))
		if err != nil || targetLen < 0 {
			return nil, fmt.Errorf("dx_pad invalid length %q", p.Paras[1])
		}
		padStr := p.Paras[2]
		if padStr == "" {
			padStr = " "
		}
		return &padStep{col: p.ColumnIndex, left: dir == "l", length: targetLen, pad: padStr}, nil

	case "dx_filter":
		if len(p.Paras) < 1 {
			return nil, fmt.Errorf("dx_filter requires paras [operator, value]")
		}
		op := strings.ToLower(strings.TrimSpace(p.Paras[0]))
		val := ""
		if len(p.Paras) >= 2 {
			val = p.Paras[1]
		}
		switch op {
		case "=", "==", "!=", "<>", ">", ">=", "<", "<=", "like", "not like", "isnull", "isnotnull":
		default:
			return nil, fmt.Errorf("dx_filter unsupported operator %q", p.Paras[0])
		}
		return &filterStep{col: p.ColumnIndex, op: op, target: val}, nil

	case "dx_trim":
		return &trimStep{col: p.ColumnIndex}, nil
	case "dx_lower":
		return &caseStep{col: p.ColumnIndex, upper: false}, nil
	case "dx_upper":
		return &caseStep{col: p.ColumnIndex, upper: true}, nil
	case "dx_md5":
		return &md5Step{col: p.ColumnIndex}, nil
	default:
		return nil, fmt.Errorf("unsupported transformer %q", name)
	}
}

// Apply transforms in into a freshly acquired batch from pool and releases in.
// Callers own the returned batch and must release it back to pool.
func (c *Chain) Apply(ctx context.Context, in *columnar.Batch, pool *columnar.BoundedPool) (*columnar.Batch, error) {
	if c == nil || len(c.steps) == 0 || in.NumRows == 0 {
		return in, nil
	}
	numCols := len(in.Columns)
	for _, st := range c.steps {
		if st.ColIndex() >= numCols {
			return in, fmt.Errorf("transformer columnIndex %d out of range (schema has %d columns)", st.ColIndex(), numCols)
		}
	}

	out, err := pool.Acquire(ctx)
	if err != nil {
		return in, err
	}
	out.SplitID = in.SplitID

	// Track which columns are mutated so untouched columns copy directly without string conversion.
	touched := make([]bool, numCols)
	for _, st := range c.steps {
		touched[st.ColIndex()] = true
	}

	strVals := make([]string, numCols)
	nullFlags := make([]bool, numCols)

	for row := range in.NumRows {
		for colIdx := range numCols {
			if !touched[colIdx] {
				continue
			}
			strVals[colIdx], nullFlags[colIdx] = cellToString(&in.Columns[colIdx], row)
		}

		dropRow := false
		for _, st := range c.steps {
			ci := st.ColIndex()
			newVal, newNull, drop, err := st.ApplyCell(strVals[ci], nullFlags[ci])
			if err != nil {
				pool.Release(out)
				return in, err
			}
			if drop {
				dropRow = true
				break
			}
			strVals[ci] = newVal
			nullFlags[ci] = newNull
		}
		if dropRow {
			continue
		}

		for colIdx := range numCols {
			if !touched[colIdx] {
				copyCell(&out.Columns[colIdx], &in.Columns[colIdx], row)
				continue
			}
			if nullFlags[colIdx] {
				out.Columns[colIdx].AppendNull()
				continue
			}
			if err := appendFromString(&out.Columns[colIdx], strVals[colIdx]); err != nil {
				pool.Release(out)
				return in, fmt.Errorf("transformer col %d row %d: %w", colIdx, row, err)
			}
		}
		out.NumRows++
	}

	out.RecomputeBytes()
	pool.Release(in)
	return out, nil
}

func cellToString(cv *columnar.ColumnVector, row int) (string, bool) {
	if cv.IsNull(row) {
		return "", true
	}
	switch cv.Type {
	case columnar.TypeString, columnar.TypeBytes:
		return string(cv.BytesAt(row)), false
	case columnar.TypeLong:
		return strconv.FormatInt(cv.Int64s[row], 10), false
	case columnar.TypeDouble:
		return strconv.FormatFloat(cv.Float64s[row], 'f', -1, 64), false
	case columnar.TypeBool:
		return strconv.FormatBool(cv.Bools[row]), false
	case columnar.TypeDate:
		return time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02"), false
	case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02 15:04:05.999999"), false
	default:
		return "", true
	}
}

func copyCell(dst, src *columnar.ColumnVector, row int) {
	if src.IsNull(row) {
		dst.AppendNull()
		return
	}
	switch src.Type {
	case columnar.TypeLong, columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		dst.AppendInt64(src.Int64s[row])
	case columnar.TypeDouble:
		dst.AppendFloat64(src.Float64s[row])
	case columnar.TypeBool:
		dst.AppendBool(src.Bools[row])
	case columnar.TypeString, columnar.TypeBytes:
		dst.AppendBytes(src.BytesAt(row))
	}
}

func appendFromString(cv *columnar.ColumnVector, s string) error {
	switch cv.Type {
	case columnar.TypeString:
		cv.AppendString(s)
	case columnar.TypeBytes:
		cv.AppendBytes([]byte(s))
	case columnar.TypeLong:
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if err != nil {
			return err
		}
		cv.AppendInt64(v)
	case columnar.TypeDouble:
		v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			return err
		}
		cv.AppendFloat64(v)
	case columnar.TypeBool:
		v, err := strconv.ParseBool(strings.TrimSpace(s))
		if err != nil {
			return err
		}
		cv.AppendBool(v)
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		for _, layout := range []string{"2006-01-02 15:04:05.999999", "2006-01-02 15:04:05", "2006-01-02", time.RFC3339Nano} {
			if t, err := time.ParseInLocation(layout, strings.TrimSpace(s), time.UTC); err == nil {
				cv.AppendInt64(t.UTC().UnixMicro())
				return nil
			}
		}
		return fmt.Errorf("invalid date/time %q", s)
	}
	return nil
}

// --- Built-in step implementations ---

type substrStep struct {
	col, start, length int
}

func (s *substrStep) ColIndex() int { return s.col }
func (s *substrStep) ApplyCell(val string, isNull bool) (string, bool, bool, error) {
	if isNull {
		return "", true, false, nil
	}
	runes := []rune(val)
	if s.start >= len(runes) {
		return "", false, false, nil
	}
	end := min(s.start+s.length, len(runes))
	return string(runes[s.start:end]), false, false, nil
}

type replaceRangeStep struct {
	col, start, length int
	repl               string
}

func (s *replaceRangeStep) ColIndex() int { return s.col }
func (s *replaceRangeStep) ApplyCell(val string, isNull bool) (string, bool, bool, error) {
	if isNull {
		return "", true, false, nil
	}
	runes := []rune(val)
	if s.start >= len(runes) {
		return val, false, false, nil
	}
	end := min(s.start+s.length, len(runes))
	return string(runes[:s.start]) + s.repl + string(runes[end:]), false, false, nil
}

type replaceAllStep struct {
	col    int
	oldStr string
	newStr string
}

func (s *replaceAllStep) ColIndex() int { return s.col }
func (s *replaceAllStep) ApplyCell(val string, isNull bool) (string, bool, bool, error) {
	if isNull {
		return "", true, false, nil
	}
	return strings.ReplaceAll(val, s.oldStr, s.newStr), false, false, nil
}

type padStep struct {
	col    int
	left   bool
	length int
	pad    string
}

func (s *padStep) ColIndex() int { return s.col }
func (s *padStep) ApplyCell(val string, isNull bool) (string, bool, bool, error) {
	if isNull {
		return "", true, false, nil
	}
	runes := []rune(val)
	if len(runes) >= s.length {
		return string(runes[:s.length]), false, false, nil
	}
	need := s.length - len(runes)
	padRunes := []rune(s.pad)
	extra := make([]rune, 0, need)
	for len(extra) < need {
		extra = append(extra, padRunes...)
	}
	extra = extra[:need]
	if s.left {
		return string(extra) + val, false, false, nil
	}
	return val + string(extra), false, false, nil
}

type filterStep struct {
	col    int
	op     string
	target string
}

func (s *filterStep) ColIndex() int { return s.col }
func (s *filterStep) ApplyCell(val string, isNull bool) (string, bool, bool, error) {
	// Following Addax dx_filter semantics: rows matching the condition are dropped.
	var matched bool
	switch s.op {
	case "isnull":
		matched = isNull
	case "isnotnull":
		matched = !isNull
	case "=", "==":
		matched = !isNull && val == s.target
	case "!=", "<>":
		matched = !isNull && val != s.target
	case ">", ">=", "<", "<=":
		if !isNull {
			cmp := compareSmart(val, s.target)
			switch s.op {
			case ">":
				matched = cmp > 0
			case ">=":
				matched = cmp >= 0
			case "<":
				matched = cmp < 0
			case "<=":
				matched = cmp <= 0
			}
		}
	case "like":
		matched = !isNull && matchLike(val, s.target)
	case "not like":
		matched = !isNull && !matchLike(val, s.target)
	}
	return val, isNull, matched, nil
}

func compareSmart(a, b string) int {
	if fa, err1 := strconv.ParseFloat(strings.TrimSpace(a), 64); err1 == nil {
		if fb, err2 := strconv.ParseFloat(strings.TrimSpace(b), 64); err2 == nil {
			switch {
			case fa < fb:
				return -1
			case fa > fb:
				return 1
			default:
				return 0
			}
		}
	}
	return strings.Compare(a, b)
}

// matchLike supports SQL-style % (any sequence) and _ (single rune) wildcards.
func matchLike(s, pattern string) bool {
	sr := []rune(s)
	pr := []rune(pattern)
	si, pi, starIdx, matchIdx := 0, 0, -1, 0
	for si < len(sr) {
		if pi < len(pr) && (pr[pi] == '_' || pr[pi] == sr[si]) {
			si++
			pi++
		} else if pi < len(pr) && pr[pi] == '%' {
			starIdx = pi
			matchIdx = si
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < len(pr) && pr[pi] == '%' {
		pi++
	}
	return pi == len(pr)
}

type trimStep struct{ col int }

func (s *trimStep) ColIndex() int { return s.col }
func (s *trimStep) ApplyCell(val string, isNull bool) (string, bool, bool, error) {
	if isNull {
		return "", true, false, nil
	}
	return strings.TrimSpace(val), false, false, nil
}

type caseStep struct {
	col   int
	upper bool
}

func (s *caseStep) ColIndex() int { return s.col }
func (s *caseStep) ApplyCell(val string, isNull bool) (string, bool, bool, error) {
	if isNull {
		return "", true, false, nil
	}
	if s.upper {
		return strings.ToUpper(val), false, false, nil
	}
	return strings.ToLower(val), false, false, nil
}

type md5Step struct{ col int }

func (s *md5Step) ColIndex() int { return s.col }
func (s *md5Step) ApplyCell(val string, isNull bool) (string, bool, bool, error) {
	if isNull {
		return "", true, false, nil
	}
	sum := md5.Sum([]byte(val))
	return hex.EncodeToString(sum[:]), false, false, nil
}
