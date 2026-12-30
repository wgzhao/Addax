package fileformat

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"strconv"
	"strings"
)

const (
	maxPow10Big    = 38
	maxUint64Div10 = math.MaxUint64 / 10
	maxUint64Mod10 = math.MaxUint64 % 10
)

var (
	pow10Int64 = [19]int64{
		1,
		10,
		100,
		1000,
		10000,
		100000,
		1000000,
		10000000,
		100000000,
		1000000000,
		10000000000,
		100000000000,
		1000000000000,
		10000000000000,
		100000000000000,
		1000000000000000,
		10000000000000000,
		100000000000000000,
		1000000000000000000,
	}
	pow10Uint64 = [20]uint64{
		1,
		10,
		100,
		1000,
		10000,
		100000,
		1000000,
		10000000,
		100000000,
		1000000000,
		10000000000,
		100000000000,
		1000000000000,
		10000000000000,
		100000000000000,
		1000000000000000,
		10000000000000000,
		100000000000000000,
		1000000000000000000,
		10000000000000000000,
	}
	// pow10Big entries are shared read-only constants; callers must never mutate them.
	pow10Big [maxPow10Big + 1]*big.Int
)

func init() {
	ten := big.NewInt(10)
	pow10Big[0] = big.NewInt(1)
	for i := 1; i <= maxPow10Big; i++ {
		pow10Big[i] = new(big.Int).Mul(pow10Big[i-1], ten)
	}
}

func scalePow10(n int64) *big.Int {
	if n <= 0 {
		return pow10Big[0]
	}
	if n <= maxPow10Big {
		return pow10Big[n]
	}
	return new(big.Int).Exp(pow10Big[1], big.NewInt(n), nil)
}

// splitTypeSpec separates a SQL/Hive type string such as "decimal(38,9)" into
// its lowercased base name and parenthesised parameter body. Malformed
// parentheses (e.g. unclosed "(" or empty "()") fail fast so configuration
// typos are never silently downgraded to defaults.
func splitTypeSpec(raw string) (base, params string, hasParams bool, err error) {
	t := strings.ToLower(strings.TrimSpace(raw))
	idx := strings.IndexByte(t, '(')
	if idx < 0 {
		if strings.ContainsRune(t, ')') {
			return "", "", false, fmt.Errorf("invalid type spec %q", raw)
		}
		return t, "", false, nil
	}
	if !strings.HasSuffix(t, ")") {
		return "", "", false, fmt.Errorf("invalid type spec %q", raw)
	}
	base = strings.TrimSpace(t[:idx])
	params = strings.TrimSpace(t[idx+1 : len(t)-1])
	if params == "" {
		return "", "", false, fmt.Errorf("invalid type spec %q", raw)
	}
	return base, params, true, nil
}

// parseDecimalTypeParams parses the "(precision[,scale])" body of a decimal
// type spec. Both ORC and Parquet share this validator so invalid specs like
// "decimal(38.9)" fail fast consistently across file formats.
func parseDecimalTypeParams(params string, hasParams bool) (precision, scale int, err error) {
	if !hasParams {
		return 38, 10, nil
	}
	parts := strings.Split(params, ",")
	if len(parts) > 2 {
		return 0, 0, fmt.Errorf("invalid decimal parameters %q", params)
	}
	p, err := strconv.Atoi(strings.TrimSpace(parts[0]))
	if err != nil || p <= 0 {
		return 0, 0, fmt.Errorf("invalid decimal precision %q", params)
	}
	precision = p
	if len(parts) == 2 {
		s, err := strconv.Atoi(strings.TrimSpace(parts[1]))
		if err != nil || s < 0 {
			return 0, 0, fmt.Errorf("invalid decimal scale %q", params)
		}
		scale = s
	} else {
		scale = 0
	}
	if precision < 1 || precision > 38 {
		return 0, 0, fmt.Errorf("decimal precision %d out of range [1,38]", precision)
	}
	if scale > precision {
		return 0, 0, fmt.Errorf("decimal scale %d exceeds precision %d", scale, precision)
	}
	return precision, scale, nil
}

// parseDecimalScaled parses a decimal string into an unscaled big.Int and scale.
// When targetScale >= 0, the result is rescaled to targetScale (extra fractional
// digits are truncated toward zero, matching Addax's ORC behavior); when
// targetScale < 0, the natural scale of the input is preserved.
func parseDecimalScaled(raw string, targetScale int64) (*big.Int, int64, error) {
	mant := new(big.Int)
	scale, err := parseDecimalScaledBytes([]byte(raw), targetScale, mant)
	if err != nil {
		return nil, 0, err
	}
	return mant, scale, nil
}

func isASCIIWS(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\v' || b == '\f' || b == '\r'
}

func trimDecimalSpace(raw []byte) []byte {
	start, end := 0, len(raw)
	for start < end {
		b := raw[start]
		if b >= 0x80 {
			return bytes.TrimSpace(raw)
		}
		if !isASCIIWS(b) {
			break
		}
		start++
	}
	for end > start {
		b := raw[end-1]
		if b >= 0x80 {
			return bytes.TrimSpace(raw[start:end])
		}
		if !isASCIIWS(b) {
			break
		}
		end--
	}
	return raw[start:end]
}

// parseDecimalScaledBytes parses raw decimal bytes into dst without heap
// allocations when the caller reuses dst across calls. It preserves the exact
// rounding/truncation semantics of parseDecimalScaled.
func parseDecimalScaledBytes(raw []byte, targetScale int64, dst *big.Int) (int64, error) {
	trimmed := trimDecimalSpace(raw)
	s := trimmed
	if len(s) == 0 {
		dst.SetInt64(0)
		if targetScale < 0 {
			return 0, nil
		}
		return targetScale, nil
	}
	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	if len(s) == 0 {
		return 0, fmt.Errorf("invalid decimal %q", raw)
	}

	var u uint64
	var fracSeen int64
	hasDot := false
	overflow := false

	for i := 0; i < len(s); i++ {
		b := s[i]
		if b >= '0' && b <= '9' {
			if hasDot {
				fracSeen++
				if targetScale >= 0 && fracSeen > targetScale {
					continue
				}
			}
			if !overflow {
				d := uint64(b - '0')
				if u > maxUint64Div10 || (u == maxUint64Div10 && d > maxUint64Mod10) {
					overflow = true
				} else {
					u = u*10 + d
				}
			}
			continue
		}
		if b == '.' {
			if hasDot {
				return 0, fmt.Errorf("invalid decimal %q", raw)
			}
			hasDot = true
			continue
		}
		if b == 'e' || b == 'E' {
			return parseDecimalScientific(raw, trimmed, targetScale, dst)
		}
		return 0, fmt.Errorf("invalid decimal %q", raw)
	}

	if overflow {
		return parseDecimalScaledBig(raw, s, neg, targetScale, dst)
	}

	scale := fracSeen
	if targetScale >= 0 {
		if u != 0 && fracSeen < targetScale {
			pad := targetScale - fracSeen
			if pad >= int64(len(pow10Uint64)) || u > math.MaxUint64/pow10Uint64[pad] {
				return parseDecimalScaledBig(raw, s, neg, targetScale, dst)
			}
			u *= pow10Uint64[pad]
		}
		scale = targetScale
	} else if !hasDot {
		scale = 0
	}

	if u == 0 {
		dst.SetInt64(0)
	} else if neg {
		if u <= math.MaxInt64 {
			dst.SetInt64(-int64(u))
		} else if u == uint64(math.MaxInt64)+1 {
			dst.SetInt64(math.MinInt64)
		} else {
			dst.SetUint64(u)
			dst.Neg(dst)
		}
	} else if u <= math.MaxInt64 {
		dst.SetInt64(int64(u))
	} else {
		dst.SetUint64(u)
	}
	return scale, nil
}

// parseDecimalScaledBig parses a decimal whose unscaled magnitude exceeds uint64
// directly into dst in 9-digit chunks without allocating temporary big.Ints.
func parseDecimalScaledBig(raw, s []byte, neg bool, targetScale int64, dst *big.Int) (int64, error) {
	dst.SetInt64(0)
	var (
		chunk    uint32
		chunkLen int
		fracSeen int64
		hasDot   bool
	)
	flush := func() {
		if chunkLen == 0 {
			return
		}
		if dst.Sign() != 0 {
			dst.Mul(dst, pow10Big[chunkLen])
		}
		addUint32ToBig(dst, chunk)
		chunk = 0
		chunkLen = 0
	}

	for i := 0; i < len(s); i++ {
		b := s[i]
		if b >= '0' && b <= '9' {
			if hasDot {
				fracSeen++
				if targetScale >= 0 && fracSeen > targetScale {
					continue
				}
			}
			chunk = chunk*10 + uint32(b-'0')
			chunkLen++
			if chunkLen == 9 {
				flush()
			}
			continue
		}
		if b == '.' {
			if hasDot {
				return 0, fmt.Errorf("invalid decimal %q", raw)
			}
			hasDot = true
			continue
		}
		return 0, fmt.Errorf("invalid decimal %q", raw)
	}
	flush()

	scale := fracSeen
	if targetScale >= 0 {
		if dst.Sign() != 0 && fracSeen < targetScale {
			dst.Mul(dst, scalePow10(targetScale-fracSeen))
		}
		scale = targetScale
	} else if !hasDot {
		scale = 0
	}
	if neg && dst.Sign() != 0 {
		dst.Neg(dst)
	}
	return scale, nil
}

func addUint32ToBig(dst *big.Int, v uint32) {
	if v == 0 {
		return
	}
	w := dst.Bits()
	if len(w) == 0 {
		dst.SetUint64(uint64(v))
		return
	}
	sum, c := bits.Add(uint(w[0]), uint(v), 0)
	w[0] = big.Word(sum)
	for i := 1; i < len(w) && c != 0; i++ {
		sum, c = bits.Add(uint(w[i]), 0, c)
		w[i] = big.Word(sum)
	}
	if c != 0 {
		dst.SetBits(append(w, big.Word(c)))
	}
}

func parseDecimalScientific(raw, trimmed []byte, targetScale int64, dst *big.Int) (int64, error) {
	r, ok := new(big.Rat).SetString(string(trimmed))
	if !ok {
		return 0, fmt.Errorf("invalid decimal %q", raw)
	}
	scale := targetScale
	if scale < 0 {
		scale = 0
	}
	scaled := new(big.Rat).Mul(r, new(big.Rat).SetInt(scalePow10(scale)))
	dst.Quo(scaled.Num(), scaled.Denom())
	return scale, nil
}
