package resource_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"anyagent/pkg/resource"
)

type stubResolver struct {
	typ string
	fn  func(context.Context, resource.Link) (resource.Result, error)
}

func (s stubResolver) Type() string { return s.typ }

func (s stubResolver) Resolve(ctx context.Context, link resource.Link) (resource.Result, error) {
	return s.fn(ctx, link)
}

type stubReadWriter struct {
	stubResolver
	writeFn func(context.Context, resource.Link, string) (resource.Result, error)
}

func (s stubReadWriter) Write(ctx context.Context, link resource.Link, content string) (resource.Result, error) {
	return s.writeFn(ctx, link, content)
}

func TestParseLink(t *testing.T) {
	cases := []struct {
		raw      string
		typ      string
		path     string
		queryKey string
		queryVal string
		frag     string
	}{
		{raw: "manifest://call_42", typ: "manifest", path: "call_42"},
		{raw: "MANIFEST://call_42?offset=10&limit=20#head", typ: "manifest", path: "call_42", queryKey: "offset", queryVal: "10", frag: "head"},
		{raw: "file:///tmp/a.txt", typ: "file", path: "/tmp/a.txt"},
		{raw: "file://rel/sub.go", typ: "file", path: "rel/sub.go"},
		{raw: "agent://agt-1/review", typ: "agent", path: "agt-1/review"},
		{raw: "time://2026-11-27T10:00:00Z/agent://agt-2", typ: "time", path: "2026-11-27T10:00:00Z/agent://agt-2"},
		{raw: "time://+5m?to=agent://agt-2", typ: "time", path: "+5m", queryKey: "to", queryVal: "agent://agt-2"},
		{raw: "custom_v1+x://a/b", typ: "custom_v1+x", path: "a/b"},
	}
	for _, tc := range cases {
		if !resource.IsLink(tc.raw) {
			t.Errorf("IsLink(%q) = false, want true", tc.raw)
		}
		link, err := resource.Parse(tc.raw)
		if err != nil {
			t.Fatalf("Parse(%q) error = %v", tc.raw, err)
		}
		if link.Type != tc.typ || link.Path != tc.path || link.Fragment != tc.frag {
			t.Errorf("Parse(%q) = %+v, want type=%q path=%q frag=%q", tc.raw, link, tc.typ, tc.path, tc.frag)
		}
		if tc.queryKey != "" && link.Query.Get(tc.queryKey) != tc.queryVal {
			t.Errorf("Parse(%q) query[%q] = %q, want %q", tc.raw, tc.queryKey, link.Query.Get(tc.queryKey), tc.queryVal)
		}
	}

	invalid := []string{
		"",
		"   ",
		"/plain/path",
		"relative/file.go",
		"manifest://",
		"manifest://?offset=1",
		"manifest://#frag",
		"://missing-type",
		"1bad://path",
		" manifest://a",
		"manifest://a?bad=%zz",
	}
	for _, raw := range invalid {
		if _, err := resource.Parse(raw); !errors.Is(err, resource.ErrInvalidLink) {
			t.Errorf("Parse(%q) err = %v, want ErrInvalidLink", raw, err)
		}
	}

	for _, plain := range []string{"", "/tmp/a.txt", "./rel.go", "1bad://x"} {
		if resource.IsLink(plain) {
			t.Errorf("IsLink(%q) = true, want false", plain)
		}
	}
}

func TestRegistryDispatchAndInvariants(t *testing.T) {
	reg := resource.NewRegistry()
	reg.Register(stubResolver{
		typ: "Alpha",
		fn: func(_ context.Context, link resource.Link) (resource.Result, error) {
			return resource.Result{Link: link, Content: "read:" + link.Path}, nil
		},
	})
	reg.Register(stubReadWriter{
		stubResolver: stubResolver{
			typ: "beta",
			fn: func(_ context.Context, link resource.Link) (resource.Result, error) {
				return resource.Result{Link: link, Content: "beta:" + link.Path}, nil
			},
		},
		writeFn: func(_ context.Context, link resource.Link, content string) (resource.Result, error) {
			return resource.Result{Link: link, Content: "wrote:" + link.Path + ":" + content}, nil
		},
	})

	if got, want := reg.Types(), []string{"alpha", "beta"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Types() = %v, want %v", got, want)
	}
	if _, ok := reg.Lookup("ALPHA"); !ok {
		t.Fatal("Lookup(ALPHA) = false, want true")
	}

	res, err := reg.Resolve(context.Background(), "ALPHA://item/1")
	if err != nil || res.Content != "read:item/1" {
		t.Fatalf("Resolve = (%+v, %v), want content read:item/1", res, err)
	}

	if _, err := reg.Write(context.Background(), "alpha://item/1", "x"); !errors.Is(err, resource.ErrReadOnly) {
		t.Errorf("Write read-only err = %v, want ErrReadOnly", err)
	}

	res, err = reg.Write(context.Background(), "beta://x", "payload")
	if err != nil || res.Content != "wrote:x:payload" {
		t.Fatalf("Write = (%+v, %v), want wrote:x:payload", res, err)
	}

	if _, err := reg.Resolve(context.Background(), "unknown://x"); !errors.Is(err, resource.ErrUnknownType) {
		t.Errorf("Resolve unknown err = %v, want ErrUnknownType", err)
	}

	assertPanics := func(label string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s: expected panic", label)
			}
		}()
		fn()
	}
	assertPanics("nil resolver", func() { reg.Register(nil) })
	assertPanics("invalid type", func() { reg.Register(stubResolver{typ: "1bad"}) })
	assertPanics("duplicate type", func() { reg.Register(stubResolver{typ: "ALPHA"}) })
}
