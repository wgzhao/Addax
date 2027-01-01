package api

import (
	"encoding/json"

	"github.com/wgzhao/addax/internal/server/store"
)

const maskLiteral = "******"

// SecretBox aliases store.SecretBox so control-plane API handlers, alert
// channels, and datasource persistence share a single AES-256-GCM implementation.
type SecretBox = store.SecretBox

// NewSecretBox constructs a SecretBox from primary and optional previous keys.
func NewSecretBox(secretKey, previousKey string) *SecretBox {
	return store.NewSecretBox(secretKey, previousKey)
}

// MaskConfigJSON replaces sensitive fields in a JSON object with "******" for
// safe API responses.
func MaskConfigJSON(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage(`{}`)
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return json.RawMessage(`{}`)
	}
	masked := maskValue("", v)
	out, err := json.Marshal(masked)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return out
}

// MergeMaskedConfig preserves existing secret values whenever an update payload
// echoes back the masked placeholder "******".
func MergeMaskedConfig(existingRaw, updatedRaw json.RawMessage) json.RawMessage {
	var existing, updated map[string]any
	if err := json.Unmarshal(updatedRaw, &updated); err != nil {
		return updatedRaw
	}
	if err := json.Unmarshal(existingRaw, &existing); err != nil {
		return updatedRaw
	}
	mergeMapSecrets(existing, updated)
	out, err := json.Marshal(updated)
	if err != nil {
		return updatedRaw
	}
	return out
}

func mergeMapSecrets(existing, updated map[string]any) {
	for k, uv := range updated {
		ev, hasExisting := existing[k]
		if !hasExisting {
			continue
		}
		if s, ok := uv.(string); ok && s == maskLiteral && store.IsSensitiveKey(k) {
			updated[k] = ev
			continue
		}
		uMap, uOk := uv.(map[string]any)
		eMap, eOk := ev.(map[string]any)
		if uOk && eOk {
			mergeMapSecrets(eMap, uMap)
		}
	}
}

func maskValue(key string, v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = maskValue(k, val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = maskValue("", val)
		}
		return out
	case string:
		if x != "" && store.IsSensitiveKey(key) {
			return maskLiteral
		}
		return x
	default:
		return v
	}
}
