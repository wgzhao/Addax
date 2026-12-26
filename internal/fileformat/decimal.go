package fileformat

import (
	"fmt"
	"math/big"
	"strings"
)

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
