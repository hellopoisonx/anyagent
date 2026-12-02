// Package authutil provides shared HTTP Bearer token extraction and
// constant-time secret comparison with zero external dependencies.
package authutil

import (
	"crypto/subtle"
	"errors"
	"strings"
)

var (
	ErrMissingAuthHeader = errors.New("missing Authorization header")
	ErrInvalidBearer     = errors.New("Authorization header must be a non-empty Bearer token")
)

// ParseBearer extracts the token from a "Bearer <token>" Authorization header.
// The scheme is matched case-insensitively and surrounding whitespace is trimmed.
func ParseBearer(header string) (string, error) {
	raw := strings.TrimSpace(header)
	if raw == "" {
		return "", ErrMissingAuthHeader
	}
	scheme, rest, ok := strings.Cut(raw, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", ErrInvalidBearer
	}
	token := strings.TrimSpace(rest)
	if token == "" {
		return "", ErrInvalidBearer
	}
	return token, nil
}

// ConstantTimeEqual reports whether a and b are equal non-empty secrets.
func ConstantTimeEqual(a, b string) bool {
	return len(a) > 0 && subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}
