package config

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/pbkdf2"
	"crypto/sha512"
	"encoding/base64"
	"fmt"
	"strings"
	"sync"
)

// Constants intentionally match Java Addax's EncryptUtil.java so existing
// ${enc:...} secrets in production job files decrypt identically.
const (
	encSecretKey   = "F3M0PxSWod6cyCejYUkpccU9gMsWwgrM"
	encSalt        = "G2PuhRinJqKKFcBUT4eMaK3FKMx9iGmx"
	encPBKDF2Iter  = 40000
	encKeyLenBytes = 16 // AES-128
	encPrefix      = "${enc:"
)

var (
	encKeyOnce sync.Once
	encKey     []byte
	encKeyErr  error
)

func deriveEncKey() ([]byte, error) {
	encKeyOnce.Do(func() {
		encKey, encKeyErr = pbkdf2.Key(sha512.New, encSecretKey, []byte(encSalt), encPBKDF2Iter, encKeyLenBytes)
	})
	return encKey, encKeyErr
}

// EncryptPassword encrypts plaintext using the same PBKDF2-HMAC-SHA512 +
// AES-128-GCM scheme as Java Addax's EncryptUtil and returns the Base64 body
// (without the surrounding "${enc:" and "}").
func EncryptPassword(plaintext string) (string, error) {
	key, err := deriveEncKey()
	if err != nil {
		return "", fmt.Errorf("derive encryption key: %w", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", fmt.Errorf("init aes cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("init aes-gcm: %w", err)
	}
	nonce := []byte(encSecretKey)[:12]
	ct := gcm.Seal(nil, nonce, []byte(plaintext), nil)
	return base64.StdEncoding.EncodeToString(ct), nil
}

// DecryptPassword decrypts a Base64-encoded ciphertext produced by Java Addax's
// EncryptUtil or EncryptPassword.
func DecryptPassword(encoded string) (string, error) {
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil {
		return "", fmt.Errorf("decode encrypted secret base64: %w", err)
	}
	key, err := deriveEncKey()
	if err != nil {
		return "", fmt.Errorf("derive encryption key: %w", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", fmt.Errorf("init aes cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("init aes-gcm: %w", err)
	}
	nonce := []byte(encSecretKey)[:12]
	pt, err := gcm.Open(nil, nonce, raw, nil)
	if err != nil {
		return "", fmt.Errorf("decrypt secret: %w", err)
	}
	return string(pt), nil
}

// ResolveEncrypted replaces every "${enc:<base64>}" token in input with its
// decrypted plaintext. Malformed or undecryptable tokens fail fast.
func ResolveEncrypted(input string) (string, error) {
	if !strings.Contains(input, encPrefix) {
		return input, nil
	}
	var out strings.Builder
	out.Grow(len(input))

	i := 0
	for i < len(input) {
		idx := strings.Index(input[i:], encPrefix)
		if idx < 0 {
			out.WriteString(input[i:])
			break
		}
		out.WriteString(input[i : i+idx])
		bodyStart := i + idx + len(encPrefix)
		endRel := strings.IndexByte(input[bodyStart:], '}')
		if endRel < 0 {
			return "", fmt.Errorf("unterminated %s token", encPrefix)
		}
		cipherText := input[bodyStart : bodyStart+endRel]
		plain, err := DecryptPassword(cipherText)
		if err != nil {
			return "", fmt.Errorf("resolve %s...}: %w", encPrefix, err)
		}
		out.WriteString(plain)
		i = bodyStart + endRel + 1
	}
	return out.String(), nil
}
