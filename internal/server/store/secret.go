package store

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

// EncryptionStatus summarizes datasource credential encryption state at rest.
type EncryptionStatus struct {
	Enabled              bool   `json:"enabled"`
	ActiveKeyFingerprint string `json:"activeKeyFingerprint,omitempty"`
	TotalDataSources     int    `json:"totalDataSources"`
	EncryptedDataSources int    `json:"encryptedDataSources"`
	PlaintextDataSources int    `json:"plaintextDataSources"`
	DecryptErrorCount    int    `json:"decryptErrorCount"`
}

// ReencryptReport summarizes the result of ReencryptDataSources.
type ReencryptReport struct {
	ActiveKeyFingerprint string `json:"activeKeyFingerprint"`
	TotalDataSources     int    `json:"totalDataSources"`
	UpdatedDataSources   int    `json:"updatedDataSources"`
	FieldsReencrypted    int    `json:"fieldsReencrypted"`
	SkippedDataSources   int    `json:"skippedDataSources"`
}

// NewSecretBox constructs a SecretBox from primary and optional previous keys.
// If secretKey is empty, the box operates in passthrough mode (useful for local
// development or single-node deployments without encryption configured).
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

// Enabled reports whether active encryption is configured.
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

// IsEncV2 reports whether value carries the enc:v2 ciphertext envelope prefix.
func IsEncV2(value string) bool {
	return strings.HasPrefix(value, encV2Prefix)
}

// IsSensitiveKey reports whether a JSON property name holds credentials or secrets.
func IsSensitiveKey(key string) bool {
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

// EncryptSensitiveJSON returns a copy of raw with sensitive non-empty string
// values encrypted under the active key. In passthrough mode it returns raw unchanged.
func (s *SecretBox) EncryptSensitiveJSON(raw json.RawMessage) (json.RawMessage, error) {
	if !s.Enabled() || len(raw) == 0 {
		return raw, nil
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, fmt.Errorf("parse json for encryption: %w", err)
	}
	enc, _, err := s.transformJSON("", v, true, false)
	if err != nil {
		return nil, err
	}
	return json.Marshal(enc)
}

// DecryptSensitiveJSON returns a copy of raw with any enc:v2 string values
// decrypted using the active or previous key. Fails fast on missing/wrong keys.
func (s *SecretBox) DecryptSensitiveJSON(raw json.RawMessage) (json.RawMessage, error) {
	if len(raw) == 0 {
		return raw, nil
	}
	// Fast path avoids JSON parse/marshal overhead when no ciphertext is present.
	if !strings.Contains(string(raw), encV2Prefix) {
		return raw, nil
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, fmt.Errorf("parse json for decryption: %w", err)
	}
	dec, _, err := s.transformJSON("", v, false, true)
	if err != nil {
		return nil, err
	}
	return json.Marshal(dec)
}

// ReencryptSensitiveJSON decrypts any enc:v2 values (via active or previous key)
// and ensures all sensitive non-empty strings are encrypted with the active key.
func (s *SecretBox) ReencryptSensitiveJSON(raw json.RawMessage) (json.RawMessage, int, error) {
	if !s.Enabled() {
		return nil, 0, errors.New("secret key is not configured for re-encryption")
	}
	if len(raw) == 0 {
		return raw, 0, nil
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, 0, fmt.Errorf("parse json for re-encryption: %w", err)
	}
	out, changed, err := s.transformReencrypt("", v)
	if err != nil {
		return nil, 0, err
	}
	if changed == 0 {
		return raw, 0, nil
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		return nil, 0, err
	}
	return encoded, changed, nil
}

func (s *SecretBox) transformJSON(key string, v any, encrypt, decrypt bool) (any, int, error) {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		total := 0
		for k, val := range x {
			nv, n, err := s.transformJSON(k, val, encrypt, decrypt)
			if err != nil {
				return nil, 0, err
			}
			out[k] = nv
			total += n
		}
		return out, total, nil
	case []any:
		out := make([]any, len(x))
		total := 0
		for i, val := range x {
			nv, n, err := s.transformJSON("", val, encrypt, decrypt)
			if err != nil {
				return nil, 0, err
			}
			out[i] = nv
			total += n
		}
		return out, total, nil
	case string:
		if decrypt && IsEncV2(x) {
			plain, err := s.Decrypt(x)
			if err != nil {
				return nil, 0, err
			}
			return plain, 1, nil
		}
		if encrypt && x != "" && !IsEncV2(x) && IsSensitiveKey(key) {
			enc, err := s.Encrypt(x)
			if err != nil {
				return nil, 0, err
			}
			return enc, 1, nil
		}
		return x, 0, nil
	default:
		return v, 0, nil
	}
}

func (s *SecretBox) transformReencrypt(key string, v any) (any, int, error) {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		total := 0
		for k, val := range x {
			nv, n, err := s.transformReencrypt(k, val)
			if err != nil {
				return nil, 0, err
			}
			out[k] = nv
			total += n
		}
		return out, total, nil
	case []any:
		out := make([]any, len(x))
		total := 0
		for i, val := range x {
			nv, n, err := s.transformReencrypt("", val)
			if err != nil {
				return nil, 0, err
			}
			out[i] = nv
			total += n
		}
		return out, total, nil
	case string:
		if IsEncV2(x) {
			if strings.HasPrefix(x, encV2Prefix+s.activeFP+":") {
				// Validate decryptability under the active key without rewriting unchanged rows.
				if _, err := s.Decrypt(x); err != nil {
					return nil, 0, err
				}
				return x, 0, nil
			}
			plain, err := s.Decrypt(x)
			if err != nil {
				return nil, 0, err
			}
			enc, err := s.Encrypt(plain)
			if err != nil {
				return nil, 0, err
			}
			return enc, 1, nil
		}
		if x != "" && IsSensitiveKey(key) {
			enc, err := s.Encrypt(x)
			if err != nil {
				return nil, 0, err
			}
			return enc, 1, nil
		}
		return x, 0, nil
	default:
		return v, 0, nil
	}
}

// InspectSensitiveJSON reports whether raw contains encrypted fields and/or
// non-empty plaintext sensitive fields.
func InspectSensitiveJSON(raw json.RawMessage) (hasEncrypted, hasPlaintext bool) {
	if len(raw) == 0 {
		return false, false
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return false, false
	}
	return inspectSensitiveValue("", v)
}

func inspectSensitiveValue(key string, v any) (hasEncrypted, hasPlaintext bool) {
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			e, p := inspectSensitiveValue(k, val)
			if e {
				hasEncrypted = true
			}
			if p {
				hasPlaintext = true
			}
		}
		return hasEncrypted, hasPlaintext
	case []any:
		for _, val := range x {
			e, p := inspectSensitiveValue("", val)
			if e {
				hasEncrypted = true
			}
			if p {
				hasPlaintext = true
			}
		}
		return hasEncrypted, hasPlaintext
	case string:
		if IsEncV2(x) {
			return true, false
		}
		if x != "" && IsSensitiveKey(key) {
			return false, true
		}
		return false, false
	default:
		return false, false
	}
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
