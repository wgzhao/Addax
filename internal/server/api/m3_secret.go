package api

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

const (
	encV2Prefix = "enc:v2:"
	maskLiteral = "******"
)

// SecretBox encrypts and decrypts sensitive configuration payloads using
// AES-256-GCM with the same enc:v2 envelope as Java addax-admin's SecretCipher,
// supporting seamless key rotation via previousKey.
type SecretBox struct {
	activeKey   []byte
	activeFP    string
	keysByFP    map[string][]byte
	passthrough bool
}

// NewSecretBox constructs a SecretBox from primary and optional previous keys.
// If secretKey is empty, the box operates in passthrough mode (useful for local
// development without encryption configured).
func NewSecretBox(secretKey, previousKey string) *SecretBox {
	sb := &SecretBox{keysByFP: make(map[string][]byte)}
	if k := strings.TrimSpace(secretKey); k != "" {
		dk := deriveSecretKeyV2(k)
		fp := keyFingerprintV2(dk)
		sb.activeKey = dk
		sb.activeFP = fp
		sb.keysByFP[fp] = dk
	} else {
		sb.passthrough = true
	}
	if pk := strings.TrimSpace(previousKey); pk != "" {
		dk := deriveSecretKeyV2(pk)
		fp := keyFingerprintV2(dk)
		if _, exists := sb.keysByFP[fp]; !exists {
			sb.keysByFP[fp] = dk
		}
	}
	return sb
}

// Enabled reports whether encryption is active.
func (s *SecretBox) Enabled() bool {
	return s != nil && !s.passthrough && len(s.activeKey) == 32
}

// ActiveKeyFingerprint returns the 8-hex fingerprint of the active key, if any.
func (s *SecretBox) ActiveKeyFingerprint() string {
	if s == nil {
		return ""
	}
	return s.activeFP
}

// Encrypt wraps plaintext in an enc:v2 AES-256-GCM envelope. In passthrough
// mode, plaintext is returned unchanged.
func (s *SecretBox) Encrypt(plaintext string) (string, error) {
	if !s.Enabled() || plaintext == "" || strings.HasPrefix(plaintext, encV2Prefix) {
		return plaintext, nil
	}
	block, err := aes.NewCipher(s.activeKey)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	iv := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(iv); err != nil {
		return "", err
	}
	aad := []byte(encV2Prefix + s.activeFP)
	ct := gcm.Seal(nil, iv, []byte(plaintext), aad)
	return fmt.Sprintf("%s%s:%s:%s",
		encV2Prefix,
		s.activeFP,
		base64.StdEncoding.EncodeToString(iv),
		base64.StdEncoding.EncodeToString(ct),
	), nil
}

// Decrypt unwraps an enc:v2 ciphertext using the matching active or previous key.
// Non-encrypted strings are returned as-is.
func (s *SecretBox) Decrypt(value string) (string, error) {
	if !strings.HasPrefix(value, encV2Prefix) {
		return value, nil
	}
	if s == nil || len(s.keysByFP) == 0 {
		return "", errors.New("secret key is not configured to decrypt enc:v2 value")
	}
	parts := strings.Split(strings.TrimPrefix(value, encV2Prefix), ":")
	if len(parts) != 3 {
		return "", errors.New("malformed enc:v2 ciphertext")
	}
	fp, ivB64, ctB64 := parts[0], parts[1], parts[2]
	key, ok := s.keysByFP[fp]
	if !ok {
		return "", fmt.Errorf("no key matching fingerprint %q", fp)
	}
	iv, err := base64.StdEncoding.DecodeString(ivB64)
	if err != nil {
		return "", fmt.Errorf("decode iv: %w", err)
	}
	ct, err := base64.StdEncoding.DecodeString(ctB64)
	if err != nil {
		return "", fmt.Errorf("decode ciphertext: %w", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	plain, err := gcm.Open(nil, iv, ct, []byte(encV2Prefix+fp))
	if err != nil {
		return "", fmt.Errorf("decrypt enc:v2: %w", err)
	}
	return string(plain), nil
}

func deriveSecretKeyV2(raw string) []byte {
	h := sha256.Sum256([]byte("addax-secret:v2:" + strings.TrimSpace(raw)))
	return h[:]
}

func keyFingerprintV2(derivedKey []byte) string {
	h := sha256.New()
	h.Write([]byte("addax-key-fp:v2:"))
	h.Write(derivedKey)
	return hex.EncodeToString(h.Sum(nil))[:8]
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
		if s, ok := uv.(string); ok && s == maskLiteral && isSensitiveKey(k) {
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
		if x != "" && isSensitiveKey(key) {
			return maskLiteral
		}
		return x
	default:
		return v
	}
}

func isSensitiveKey(key string) bool {
	k := strings.ToLower(strings.TrimSpace(key))
	if k == "" {
		return false
	}
	for _, needle := range []string{"password", "passwd", "secret", "token", "apikey", "api_key", "privatekey", "private_key", "authorization"} {
		if strings.Contains(k, needle) {
			return true
		}
	}
	return k == "pass"
}
