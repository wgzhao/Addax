package fileformat

import (
	"fmt"
	"math/big"
	"strconv"
	"strings"
)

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
	trimmed := strings.TrimSpace(raw)
	s := trimmed
	if s == "" {
		scale := targetScale
		if scale < 0 {
			scale = 0
		}
		return big.NewInt(0), scale, nil
	}
	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	if s == "" {
		return nil, 0, fmt.Errorf("invalid decimal %q", raw)
	}
	if strings.ContainsAny(s, "eE") {
		r, ok := new(big.Rat).SetString(trimmed)
		if !ok {
			return nil, 0, fmt.Errorf("invalid decimal %q", raw)
		}
		scale := targetScale
		if scale < 0 {
			scale = 0
		}
		pow10 := new(big.Int).Exp(big.NewInt(10), big.NewInt(scale), nil)
		scaled := new(big.Rat).Mul(r, new(big.Rat).SetInt(pow10))
		mant := new(big.Int).Quo(scaled.Num(), scaled.Denom())
		return mant, scale, nil
	}
	intPart, fracPart, hasDot := strings.Cut(s, ".")
	if intPart == "" {
		intPart = "0"
	}
	scale := int64(len(fracPart))
	if targetScale >= 0 {
		if scale < targetScale {
			fracPart += strings.Repeat("0", int(targetScale-scale))
		} else if scale > targetScale {
			fracPart = fracPart[:targetScale]
		}
		scale = targetScale
	} else if !hasDot {
		scale = 0
	}
	digits := intPart + fracPart
	mant, ok := new(big.Int).SetString(digits, 10)
	if !ok {
		return nil, 0, fmt.Errorf("invalid decimal %q", raw)
	}
	if neg {
		mant.Neg(mant)
	}
	return mant, scale, nil
}
