package config

import (
	"encoding/json"
	"fmt"
	"strings"
)

// FlexBool unmarshals both JSON booleans (true/false) and legacy stringified
// booleans ("true"/"false") commonly produced by Java Addax (fastjson2) configs.
type FlexBool bool

func (b *FlexBool) UnmarshalJSON(data []byte) error {
	s := strings.TrimSpace(string(data))
	if s == "" || s == "null" {
		*b = false
		return nil
	}
	var rawBool bool
	if err := json.Unmarshal(data, &rawBool); err == nil {
		*b = FlexBool(rawBool)
		return nil
	}
	var rawStr string
	if err := json.Unmarshal(data, &rawStr); err == nil {
		switch strings.ToLower(strings.TrimSpace(rawStr)) {
		case "true":
			*b = true
			return nil
		case "false", "":
			*b = false
			return nil
		}
	}
	return fmt.Errorf("invalid boolean value %s", s)
}

// Bool returns the underlying bool value.
func (b FlexBool) Bool() bool {
	return bool(b)
}

// BoolOr returns the pointed value, or def when nil.
func (b *FlexBool) BoolOr(def bool) bool {
	if b == nil {
		return def
	}
	return bool(*b)
}

// BoolPtr returns a *bool copy, or nil when b is nil.
func (b *FlexBool) BoolPtr() *bool {
	if b == nil {
		return nil
	}
	v := bool(*b)
	return &v
}
