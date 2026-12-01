package resource

import (
	"fmt"
	"net/url"
	"strings"
)

type Link struct {
	Type     string     `json:"type"`
	Path     string     `json:"path"`
	Query    url.Values `json:"query,omitempty"`
	Fragment string     `json:"fragment,omitempty"`
	Raw      string     `json:"raw"`
}

func (l Link) String() string {
	var b strings.Builder
	b.WriteString(strings.ToLower(l.Type))
	b.WriteString("://")
	b.WriteString(l.Path)
	if len(l.Query) > 0 {
		b.WriteByte('?')
		b.WriteString(l.Query.Encode())
	}
	if l.Fragment != "" {
		b.WriteByte('#')
		b.WriteString(l.Fragment)
	}
	return b.String()
}

func Format(typ, path string) string {
	return strings.ToLower(typ) + "://" + path
}

func IsLink(raw string) bool {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return false
	}
	typ, _, ok := strings.Cut(raw, "://")
	return ok && validType(typ)
}

// Normalize parses raw as a Link when it already has a <type>:// scheme,
// or wraps it as a plain path under defaultType otherwise.
func Normalize(raw, defaultType string) (Link, error) {
	if IsLink(raw) {
		return Parse(raw)
	}
	typ := strings.ToLower(defaultType)
	if raw == "" || !validType(typ) {
		return Link{}, fmt.Errorf("%w: %q", ErrInvalidLink, raw)
	}
	return Link{
		Type: typ,
		Path: raw,
		Raw:  Format(typ, raw),
	}, nil
}

func Parse(raw string) (Link, error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return Link{}, fmt.Errorf("%w: %q", ErrInvalidLink, raw)
	}
	typ, rest, ok := strings.Cut(raw, "://")
	if !ok || !validType(typ) {
		return Link{}, fmt.Errorf("%w: %q", ErrInvalidLink, raw)
	}
	beforeFrag, frag, _ := strings.Cut(rest, "#")
	path, rawQuery, hasQuery := strings.Cut(beforeFrag, "?")
	if path == "" {
		return Link{}, fmt.Errorf("%w: empty path in %q", ErrInvalidLink, raw)
	}
	var q url.Values
	if hasQuery {
		parsed, err := url.ParseQuery(rawQuery)
		if err != nil {
			return Link{}, fmt.Errorf("%w: query in %q: %v", ErrInvalidLink, raw, err)
		}
		q = parsed
	}
	return Link{
		Type:     strings.ToLower(typ),
		Path:     path,
		Query:    q,
		Fragment: frag,
		Raw:      raw,
	}, nil
}

func validType(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		letter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		if i == 0 {
			if !letter {
				return false
			}
			continue
		}
		digit := c >= '0' && c <= '9'
		if !letter && !digit && c != '+' && c != '.' && c != '-' && c != '_' {
			return false
		}
	}
	return true
}
