package store

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

const (
	adminEncPrefix      = "enc:"
	adminEncV2Prefix    = "enc:v2:"
	adminLegacyV1Prefix = "v1:"
)

// AdminSecretCipher implements read-only decryption compatible with Java
// addax-admin's SecretCipher (AES-256-GCM enc:v2 envelopes + legacy v1 alert
// channel envelopes) for one-time migration into addax-server.
type AdminSecretCipher struct {
	activeKey    []byte
	activeKeyFP  string
	prevKey      []byte
	prevKeyFP    string
	legacyAlert  []byte
	legacyJWTKey []byte
}

// NewAdminSecretCipher constructs a cipher from optional raw keys. All keys may
// be empty (in which case Decrypt returns an error on enc:v2/v1 values while
// passing plaintext through).
func NewAdminSecretCipher(activeRaw, previousRaw, legacyAlertRaw, legacyJWTRaw string) *AdminSecretCipher {
	c := &AdminSecretCipher{}
	if k := strings.TrimSpace(activeRaw); k != "" {
		c.activeKey, c.activeKeyFP = deriveAdminV2Key(k)
	}
	if k := strings.TrimSpace(previousRaw); k != "" {
		c.prevKey, c.prevKeyFP = deriveAdminV2Key(k)
	}
	if k := strings.TrimSpace(legacyAlertRaw); k != "" {
		c.legacyAlert = deriveAdminLegacyV1Key(k)
	}
	if k := strings.TrimSpace(legacyJWTRaw); k != "" {
		c.legacyJWTKey = deriveAdminLegacyV1Key(k)
	}
	return c
}

// ActiveKeyFingerprint returns the 8-char lowercase hex fingerprint of the active v2 key.
func (c *AdminSecretCipher) ActiveKeyFingerprint() string {
	if c == nil {
		return ""
	}
	return c.activeKeyFP
}

// PreviousKeyFingerprint returns the 8-char lowercase hex fingerprint of the previous v2 key.
func (c *AdminSecretCipher) PreviousKeyFingerprint() string {
	if c == nil {
		return ""
	}
	return c.prevKeyFP
}

// Decrypt decrypts a source/target credential string. Plaintext values pass
// through unchanged with decrypted=false.
func (c *AdminSecretCipher) Decrypt(stored string) (plain string, decrypted bool, err error) {
	if stored == "" {
		return "", false, nil
	}
	if strings.HasPrefix(stored, adminEncV2Prefix) {
		p, err := c.decryptV2(stored)
		return p, err == nil, err
	}
	if strings.HasPrefix(stored, adminEncPrefix) {
		return "", false, fmt.Errorf("unsupported encrypted envelope prefix")
	}
	return stored, false, nil
}

// DecryptAlertConfig decrypts an alert_channel.config_ciphertext value,
// supporting both enc:v2: and legacy v1: envelopes.
func (c *AdminSecretCipher) DecryptAlertConfig(stored string) (plain string, decrypted bool, err error) {
	if stored == "" {
		return "", false, nil
	}
	if strings.HasPrefix(stored, adminEncV2Prefix) {
		p, err := c.decryptV2(stored)
		return p, err == nil, err
	}
	if strings.HasPrefix(stored, adminLegacyV1Prefix) {
		p, err := c.decryptLegacyV1(stored)
		return p, err == nil, err
	}
	if strings.HasPrefix(stored, adminEncPrefix) {
		return "", false, fmt.Errorf("unsupported alert cipher envelope")
	}
	return stored, false, nil
}

// DecryptJSON recursively decrypts any enc:v2: string fields inside a JSON
// object/array, returning the updated JSON bytes and count of decrypted fields.
func (c *AdminSecretCipher) DecryptJSON(raw []byte) ([]byte, int, error) {
	if len(strings.TrimSpace(string(raw))) == 0 {
		return raw, 0, nil
	}
	var obj any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return raw, 0, nil
	}
	updated, count, err := c.decryptAny(obj)
	if err != nil {
		return raw, count, err
	}
	if count == 0 {
		return raw, 0, nil
	}
	out, err := json.Marshal(updated)
	if err != nil {
		return raw, count, err
	}
	return out, count, nil
}

func (c *AdminSecretCipher) decryptAny(v any) (any, int, error) {
	switch x := v.(type) {
	case string:
		if strings.HasPrefix(x, adminEncV2Prefix) {
			p, ok, err := c.Decrypt(x)
			if err != nil {
				return x, 0, err
			}
			if ok {
				return p, 1, nil
			}
		}
		return x, 0, nil
	case map[string]any:
		total := 0
		for k, val := range x {
			nv, n, err := c.decryptAny(val)
			if err != nil {
				return x, total, fmt.Errorf("field %s: %w", k, err)
			}
			x[k] = nv
			total += n
		}
		return x, total, nil
	case []any:
		total := 0
		for i, val := range x {
			nv, n, err := c.decryptAny(val)
			if err != nil {
				return x, total, err
			}
			x[i] = nv
			total += n
		}
		return x, total, nil
	default:
		return v, 0, nil
	}
}

func (c *AdminSecretCipher) decryptV2(stored string) (string, error) {
	parts := strings.Split(stored, ":")
	if len(parts) != 5 || parts[0] != "enc" || parts[1] != "v2" {
		return "", fmt.Errorf("malformed enc:v2 envelope")
	}
	keyFP := parts[2]
	var key []byte
	switch {
	case c != nil && len(c.activeKey) > 0 && c.activeKeyFP == keyFP:
		key = c.activeKey
	case c != nil && len(c.prevKey) > 0 && c.prevKeyFP == keyFP:
		key = c.prevKey
	default:
		return "", fmt.Errorf("key fingerprint mismatch (stored=%s, active=%s, prev=%s)", keyFP, c.ActiveKeyFingerprint(), c.PreviousKeyFingerprint())
	}

	iv, err := base64.StdEncoding.DecodeString(parts[3])
	if err != nil || len(iv) != 12 {
		return "", fmt.Errorf("invalid enc:v2 iv")
	}
	ct, err := base64.StdEncoding.DecodeString(parts[4])
	if err != nil || len(ct) < 16 {
		return "", fmt.Errorf("invalid enc:v2 ciphertext")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	plain, err := gcm.Open(nil, iv, ct, []byte(adminEncV2Prefix+keyFP))
	if err != nil {
		return "", fmt.Errorf("aes-gcm decrypt failed: %w", err)
	}
	return string(plain), nil
}

func (c *AdminSecretCipher) decryptLegacyV1(stored string) (string, error) {
	parts := strings.Split(stored, ":")
	if len(parts) != 3 || parts[0] != "v1" {
		return "", fmt.Errorf("malformed legacy v1 envelope")
	}
	iv, err := base64.StdEncoding.DecodeString(parts[1])
	if err != nil || len(iv) != 12 {
		return "", fmt.Errorf("invalid v1 iv")
	}
	ct, err := base64.StdEncoding.DecodeString(parts[2])
	if err != nil || len(ct) < 16 {
		return "", fmt.Errorf("invalid v1 ciphertext")
	}
	tryKey := func(key []byte) (string, bool) {
		if len(key) == 0 {
			return "", false
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return "", false
		}
		gcm, err := cipher.NewGCM(block)
		if err != nil {
			return "", false
		}
		plain, err := gcm.Open(nil, iv, ct, nil)
		if err != nil {
			return "", false
		}
		return string(plain), true
	}
	if c != nil {
		if p, ok := tryKey(c.legacyAlert); ok {
			return p, nil
		}
		if p, ok := tryKey(c.legacyJWTKey); ok {
			return p, nil
		}
	}
	return "", fmt.Errorf("legacy v1 decrypt failed: configure ALERT_SECRET_KEY or JWT_SECRET")
}

func deriveAdminV2Key(trimmedRawKey string) ([]byte, string) {
	dk := sha256.Sum256([]byte("addax-secret:v2:" + trimmedRawKey))
	fpIn := append([]byte("addax-key-fp:v2:"), dk[:]...)
	fpHash := sha256.Sum256(fpIn)
	return dk[:], hex.EncodeToString(fpHash[:])[:8]
}

func deriveAdminLegacyV1Key(trimmedLegacyKey string) []byte {
	h := sha256.Sum256([]byte("addax-alert-config:" + trimmedLegacyKey))
	return h[:]
}
