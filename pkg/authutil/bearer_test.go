package authutil

import (
	"errors"
	"testing"
)

func TestParseBearer(t *testing.T) {
	cases := []struct {
		name    string
		header  string
		want    string
		wantErr error
	}{
		{name: "empty", header: "", wantErr: ErrMissingAuthHeader},
		{name: "whitespace", header: "   \t ", wantErr: ErrMissingAuthHeader},
		{name: "wrong scheme", header: "Basic abc", wantErr: ErrInvalidBearer},
		{name: "scheme only", header: "Bearer", wantErr: ErrInvalidBearer},
		{name: "empty token", header: "Bearer    ", wantErr: ErrInvalidBearer},
		{name: "standard", header: "Bearer secret-123", want: "secret-123"},
		{name: "lowercase scheme", header: "bearer secret-123", want: "secret-123"},
		{name: "mixed case and extra spaces", header: "  BeArEr   tok-xyz  ", want: "tok-xyz"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseBearer(tc.header)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("ParseBearer(%q) err = %v, want %v", tc.header, err, tc.wantErr)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("ParseBearer(%q) = (%q, %v), want (%q, nil)", tc.header, got, err, tc.want)
			}
		})
	}
}

func TestConstantTimeEqual(t *testing.T) {
	if ConstantTimeEqual("", "") {
		t.Fatal("empty secrets must not match")
	}
	if ConstantTimeEqual("abc", "abd") {
		t.Fatal("distinct secrets must not match")
	}
	if !ConstantTimeEqual("secret-token", "secret-token") {
		t.Fatal("identical non-empty secrets must match")
	}
}
