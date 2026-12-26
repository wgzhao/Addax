package config

import (
	"fmt"
	"os"
	"strings"
)

// ParseParamFlags parses one or more -p flag values.
// Supports both Java addax.sh style (`-Dk1=v1 -Dk2='hello world'`) and plain
// `k=v` entries without invoking a shell.
func ParseParamFlags(values []string) (map[string]string, error) {
	result := make(map[string]string)
	for _, raw := range values {
		tokens, err := splitParamTokens(raw)
		if err != nil {
			return nil, fmt.Errorf("parse -p %q: %w", raw, err)
		}
		for _, tok := range tokens {
			tok = strings.TrimPrefix(tok, "-D")
			if tok == "" {
				continue
			}
			k, v, ok := strings.Cut(tok, "=")
			if !ok || strings.TrimSpace(k) == "" {
				return nil, fmt.Errorf("invalid parameter %q (expected key=value or -Dkey=value)", tok)
			}
			result[strings.TrimSpace(k)] = v
		}
	}
	return result, nil
}

// ParseDefineFlags parses one or more -D key=value flag values.
func ParseDefineFlags(values []string) (map[string]string, error) {
	result := make(map[string]string, len(values))
	for _, raw := range values {
		k, v, ok := strings.Cut(raw, "=")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("invalid -D definition %q (expected key=value)", raw)
		}
		result[strings.TrimSpace(k)] = v
	}
	return result, nil
}

// splitParamTokens splits a -p string by whitespace while respecting single
// and double quotes and backslash escapes inside double quotes.
func splitParamTokens(s string) ([]string, error) {
	var (
		tokens  []string
		cur     strings.Builder
		inToken bool
		quote   byte
	)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == quote {
				quote = 0
				continue
			}
			if quote == '"' && c == '\\' && i+1 < len(s) {
				i++
				cur.WriteByte(s[i])
				continue
			}
			cur.WriteByte(c)
			continue
		}
		switch c {
		case ' ', '\t', '\n', '\r':
			if inToken {
				tokens = append(tokens, cur.String())
				cur.Reset()
				inToken = false
			}
		case '\'', '"':
			quote = c
			inToken = true
		default:
			cur.WriteByte(c)
			inToken = true
		}
	}
	if quote != 0 {
		return nil, fmt.Errorf("unterminated quote %c", quote)
	}
	if inToken {
		tokens = append(tokens, cur.String())
	}
	return tokens, nil
}

// ExpandVariables substitutes ${var} and ${var:-default} placeholders in Go
// without invoking any shell. Precedence: CLI vars > environment variables >
// inline default. Tokens starting with "${enc:" are preserved for decryption.
// Undefined variables without defaults are left unchanged to match Java Addax.
func ExpandVariables(input string, vars map[string]string) string {
	if !strings.Contains(input, "${") {
		return input
	}
	var out strings.Builder
	out.Grow(len(input))

	i := 0
	for i < len(input) {
		idx := strings.Index(input[i:], "${")
		if idx < 0 {
			out.WriteString(input[i:])
			break
		}
		out.WriteString(input[i : i+idx])
		start := i + idx
		bodyStart := start + 2
		endRel := strings.IndexByte(input[bodyStart:], '}')
		if endRel < 0 {
			out.WriteString(input[start:])
			break
		}
		expr := input[bodyStart : bodyStart+endRel]
		// Preserve ${enc:...} tokens for dedicated decryption pass.
		if strings.HasPrefix(expr, "enc:") {
			out.WriteString(input[start : bodyStart+endRel+1])
			i = bodyStart + endRel + 1
			continue
		}

		name, defVal, hasDefault := strings.Cut(expr, ":-")
		if !isValidVarName(name) {
			out.WriteString(input[start : bodyStart+endRel+1])
			i = bodyStart + endRel + 1
			continue
		}

		if v, ok := vars[name]; ok {
			out.WriteString(v)
		} else if v, ok := os.LookupEnv(name); ok {
			out.WriteString(v)
		} else if hasDefault {
			out.WriteString(defVal)
		} else {
			out.WriteString(input[start : bodyStart+endRel+1])
		}
		i = bodyStart + endRel + 1
	}
	return out.String()
}

func isValidVarName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '.' || c == '-' {
			continue
		}
		return false
	}
	return true
}
