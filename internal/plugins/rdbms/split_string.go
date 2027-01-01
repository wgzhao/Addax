package rdbms

import (
	"context"
	"database/sql"
	"math/big"
	"sort"
	"strings"
	"unicode/utf8"
)

const (
	maxStringSplitWindow    = 64
	maxStringSplitExtension = 8
)

var (
	hexLowerChars = []rune("0123456789abcdef")
	hexUpperChars = []rune("0123456789ABCDEF")
	// Sorted by ASCII/Unicode code point as required by sort.Search.
	allowedSplitChars = []rune("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz")
)

type splitAlphabet struct {
	chars      []rune
	rangeStart rune
	size       int
}

func newArrayAlphabet(sorted []rune) splitAlphabet {
	return splitAlphabet{chars: sorted, size: len(sorted)}
}

func newRangeAlphabet(start, end rune) splitAlphabet {
	return splitAlphabet{rangeStart: start, size: int(end-start) + 1}
}

func (a splitAlphabet) indexOf(r rune) int {
	if a.chars != nil {
		idx := sort.Search(len(a.chars), func(i int) bool { return a.chars[i] >= r })
		if idx >= len(a.chars) {
			return len(a.chars) - 1
		}
		return idx
	}
	offset := int(r - a.rangeStart)
	if offset < 0 {
		return 0
	}
	if offset >= a.size {
		return a.size - 1
	}
	return offset
}

func (a splitAlphabet) runeAt(index int) rune {
	if a.chars != nil {
		return a.chars[index]
	}
	return a.rangeStart + rune(index)
}

func (r *Reader) planStringRangeSplits(
	ctx context.Context,
	db *sql.DB,
	quotedTable, selectExpr, pk string,
	targetSplits int,
) ([]string, bool, error) {
	if targetSplits <= 1 {
		return nil, false, nil
	}
	rawMin, rawMax, ok, err := r.queryMinMax(ctx, db, quotedTable, pk)
	if err != nil || !ok {
		return nil, false, err
	}
	minStr, ok1 := anyToString(rawMin)
	maxStr, ok2 := anyToString(rawMax)
	if !ok1 || !ok2 {
		r.log().Warn(r.dialect.Name(), "string splitPk=%s on table=%s returned non-string bounds (min=%T max=%T); falling back to single split",
			pk, quotedTable, rawMin, rawMax)
		return nil, false, nil
	}
	if minStr >= maxStr {
		r.log().Info(r.dialect.Name(), "string splitPk=%s on table=%s has collapsed range (min=%q max=%q); using single split",
			pk, quotedTable, minStr, maxStr)
		return nil, false, nil
	}

	points := calculateStringSplitPoints(minStr, maxStr, targetSplits-1)
	if len(points) == 0 {
		r.log().Info(r.dialect.Name(), "string splitPk=%s on table=%s has no interior split points between %q and %q; using single split",
			pk, quotedTable, minStr, maxStr)
		return nil, false, nil
	}

	// MySQL treats backslash as an escape character unless NO_BACKSLASH_ESCAPES is set,
	// so falling back avoids emitting ambiguous SQL string literals.
	isMySQL := r.dialect.Name() == "mysql"
	boundaries := make([]string, 0, len(points))
	for _, p := range points {
		if isMySQL && strings.ContainsRune(p, '\\') {
			r.log().Warn(r.dialect.Name(), "string splitPk boundary contains backslash on table=%s; falling back to single split", quotedTable)
			return nil, false, nil
		}
		boundaries = append(boundaries, "'"+escapeSQLLiteral(p)+"'")
	}
	return r.buildBoundaryQueries(quotedTable, selectExpr, pk, boundaries), true, nil
}

// calculateStringSplitPoints computes strictly increasing split points within (min, max).
// Equal-length numeric suffixes are split via math/big.Int while preserving leading zeros;
// general strings are encoded across multi-character windows in a matching sorted alphabet.
// Returns nil when no valid interior split point exists so callers fall back to a single split.
func calculateStringSplitPoints(minStr, maxStr string, numSplits int) []string {
	if numSplits <= 0 || minStr >= maxStr {
		return nil
	}

	minRunes := []rune(minStr)
	maxRunes := []rune(maxStr)
	prefixLen := commonRunePrefixLength(minRunes, maxRunes)
	prefix := minRunes[:prefixLen]
	minSuffix := minRunes[prefixLen:]
	maxSuffix := maxRunes[prefixLen:]

	var candidates []string
	if len(minSuffix) > 0 && len(minSuffix) == len(maxSuffix) &&
		isASCIIDigits(minSuffix) && isASCIIDigits(maxSuffix) {
		candidates = splitEqualLengthNumericStrings(string(prefix), string(minSuffix), string(maxSuffix), numSplits)
	} else {
		candidates = splitGeneralStrings(prefix, minSuffix, maxSuffix, numSplits)
	}
	return sanitizeStringSplitPoints(minStr, maxStr, candidates)
}

func commonRunePrefixLength(a, b []rune) int {
	limit := min(len(a), len(b))
	i := 0
	for i < limit && a[i] == b[i] {
		i++
	}
	return i
}

func isASCIIDigits(rs []rune) bool {
	for _, r := range rs {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func splitEqualLengthNumericStrings(prefix, minDigits, maxDigits string, numSplits int) []string {
	minVal, ok1 := new(big.Int).SetString(minDigits, 10)
	maxVal, ok2 := new(big.Int).SetString(maxDigits, 10)
	if !ok1 || !ok2 {
		return nil
	}
	one := big.NewInt(1)
	span := new(big.Int).Sub(maxVal, minVal)
	if span.Cmp(one) <= 0 {
		return nil
	}

	actualSplits := computeActualSplits(span, numSplits)
	if actualSplits <= 0 {
		return nil
	}
	width := len(minDigits)
	divisor := big.NewInt(int64(actualSplits) + 1)
	result := make([]string, 0, actualSplits)
	tmp := new(big.Int)
	for i := 1; i <= actualSplits; i++ {
		tmp.Mul(span, big.NewInt(int64(i)))
		tmp.Quo(tmp, divisor)
		tmp.Add(tmp, minVal)
		digits := tmp.String()
		if len(digits) < width {
			digits = strings.Repeat("0", width-len(digits)) + digits
		}
		result = append(result, prefix+digits)
	}
	return result
}

func splitGeneralStrings(prefix, minSuffix, maxSuffix []rune, numSplits int) []string {
	alphabet := selectSplitAlphabet(minSuffix, maxSuffix)
	baseWindow := max(min(max(len(minSuffix), len(maxSuffix)), maxStringSplitWindow), 1)
	maxWindow := baseWindow + maxStringSplitExtension

	one := big.NewInt(1)
	threshold := big.NewInt(int64(numSplits) + 1)
	var minNum, maxNum, span *big.Int
	window := baseWindow

	for w := baseWindow; w <= maxWindow; w++ {
		minNum = encodeRunesToBigInt(minSuffix, w, alphabet)
		maxNum = encodeRunesToBigInt(maxSuffix, w, alphabet)
		span = new(big.Int).Sub(maxNum, minNum)
		window = w
		if span.Cmp(threshold) >= 0 {
			break
		}
	}

	if span == nil || span.Cmp(one) <= 0 {
		if len(minSuffix) == 0 && len(maxSuffix) > 1 {
			return splitStrictPrefix(prefix, maxSuffix, numSplits)
		}
		return nil
	}

	actualSplits := computeActualSplits(span, numSplits)
	if actualSplits <= 0 {
		return nil
	}
	divisor := big.NewInt(int64(actualSplits) + 1)
	prefixStr := string(prefix)
	result := make([]string, 0, actualSplits)
	tmp := new(big.Int)
	for i := 1; i <= actualSplits; i++ {
		tmp.Mul(span, big.NewInt(int64(i)))
		tmp.Quo(tmp, divisor)
		tmp.Add(tmp, minNum)
		result = append(result, prefixStr+decodeBigIntToString(tmp, window, alphabet))
	}
	return result
}

func splitStrictPrefix(prefix, maxSuffix []rune, numSplits int) []string {
	maxIntermediate := len(maxSuffix) - 1
	if maxIntermediate <= 0 {
		return nil
	}
	actualSplits := min(maxIntermediate, numSplits)
	prefixStr := string(prefix)
	result := make([]string, 0, actualSplits)
	divisor := int64(actualSplits) + 1
	for i := 1; i <= actualSplits; i++ {
		length := int(int64(i) * int64(len(maxSuffix)) / divisor)
		if length > 0 && length < len(maxSuffix) {
			result = append(result, prefixStr+string(maxSuffix[:length]))
		}
	}
	return result
}

func computeActualSplits(span *big.Int, numSplits int) int {
	maxInterior := new(big.Int).Sub(span, big.NewInt(1))
	want := big.NewInt(int64(numSplits))
	if maxInterior.Cmp(want) < 0 {
		return int(maxInterior.Int64())
	}
	return numSplits
}

func sanitizeStringSplitPoints(minStr, maxStr string, candidates []string) []string {
	if len(candidates) == 0 {
		return nil
	}
	valid := make([]string, 0, len(candidates))
	prev := ""
	hasPrev := false
	for _, point := range candidates {
		if hasUnsafeSplitRune(point) {
			continue
		}
		if point > minStr && point < maxStr && (!hasPrev || point > prev) {
			valid = append(valid, point)
			prev = point
			hasPrev = true
		}
	}
	if len(valid) == 0 {
		return nil
	}
	return valid
}

func hasUnsafeSplitRune(s string) bool {
	if !utf8.ValidString(s) {
		return true
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7F || !utf8.ValidRune(r) {
			return true
		}
	}
	return false
}

func selectSplitAlphabet(a, b []rune) splitAlphabet {
	if allInSortedRunes(a, hexLowerChars) && allInSortedRunes(b, hexLowerChars) {
		return newArrayAlphabet(hexLowerChars)
	}
	if allInSortedRunes(a, hexUpperChars) && allInSortedRunes(b, hexUpperChars) {
		return newArrayAlphabet(hexUpperChars)
	}
	if allInSortedRunes(a, allowedSplitChars) && allInSortedRunes(b, allowedSplitChars) {
		return newArrayAlphabet(allowedSplitChars)
	}
	if allPrintableASCII(a) && allPrintableASCII(b) {
		return newRangeAlphabet(' ', '~')
	}

	low := utf8.MaxRune
	high := rune(0)
	for _, r := range a {
		if r < low {
			low = r
		}
		if r > high {
			high = r
		}
	}
	for _, r := range b {
		if r < low {
			low = r
		}
		if r > high {
			high = r
		}
	}
	if low > high { // both empty (defensive)
		return newArrayAlphabet(allowedSplitChars)
	}
	if low == high {
		if low > ' ' {
			low--
		}
		if high < utf8.MaxRune {
			high++
		}
	}
	return newRangeAlphabet(low, high)
}

func allInSortedRunes(rs, sorted []rune) bool {
	for _, r := range rs {
		idx := sort.Search(len(sorted), func(i int) bool { return sorted[i] >= r })
		if idx >= len(sorted) || sorted[idx] != r {
			return false
		}
	}
	return true
}

func allPrintableASCII(rs []rune) bool {
	for _, r := range rs {
		if r < 0x20 || r > 0x7E {
			return false
		}
	}
	return true
}

func encodeRunesToBigInt(rs []rune, width int, alphabet splitAlphabet) *big.Int {
	base := big.NewInt(int64(alphabet.size))
	value := new(big.Int)
	for i := range width {
		digit := int64(0)
		if i < len(rs) {
			digit = int64(alphabet.indexOf(rs[i]))
		}
		value.Mul(value, base)
		value.Add(value, big.NewInt(digit))
	}
	return value
}

func decodeBigIntToString(value *big.Int, width int, alphabet splitAlphabet) string {
	base := big.NewInt(int64(alphabet.size))
	out := make([]rune, width)
	cur := new(big.Int).Set(value)
	rem := new(big.Int)
	for i := width - 1; i >= 0; i-- {
		cur.QuoRem(cur, base, rem)
		out[i] = alphabet.runeAt(int(rem.Int64()))
	}
	return string(out)
}

func anyToString(v any) (string, bool) {
	if v == nil {
		return "", false
	}
	switch x := v.(type) {
	case string:
		return x, true
	case []byte:
		return string(x), true
	default:
		return "", false
	}
}
