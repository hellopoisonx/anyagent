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

type stubFullBackend struct {
	stubReadWriter
	editFn func(context.Context, resource.Link, resource.EditRequest) (resource.Result, error)
	globFn func(context.Context, resource.Link, resource.GlobRequest) (resource.Result, error)
	grepFn func(context.Context, resource.Link, resource.GrepRequest) (resource.Result, error)
	execFn func(context.Context, resource.Link, resource.ExecRequest) (resource.Result, error)
}

func (s stubFullBackend) Edit(ctx context.Context, link resource.Link, req resource.EditRequest) (resource.Result, error) {
	return s.editFn(ctx, link, req)
}

func (s stubFullBackend) Glob(ctx context.Context, link resource.Link, req resource.GlobRequest) (resource.Result, error) {
	return s.globFn(ctx, link, req)
}

func (s stubFullBackend) Grep(ctx context.Context, link resource.Link, req resource.GrepRequest) (resource.Result, error) {
	return s.grepFn(ctx, link, req)
}

func (s stubFullBackend) Exec(ctx context.Context, link resource.Link, req resource.ExecRequest) (resource.Result, error) {
	return s.execFn(ctx, link, req)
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

func TestNormalizeLink(t *testing.T) {
	uri, err := resource.Normalize("agent://agt-1/topic?limit=5", "file")
	if err != nil || uri.Type != "agent" || uri.Path != "agt-1/topic" || uri.Query.Get("limit") != "5" {
		t.Fatalf("Normalize(uri) = (%+v, %v)", uri, err)
	}

	plain, err := resource.Normalize("/tmp/a?b#c.txt", "file")
	if err != nil || plain.Type != "file" || plain.Path != "/tmp/a?b#c.txt" || len(plain.Query) != 0 || plain.Fragment != "" {
		t.Fatalf("Normalize(plain with ?/#) = (%+v, %v)", plain, err)
	}

	if _, err := resource.Normalize("", "file"); !errors.Is(err, resource.ErrInvalidLink) {
		t.Errorf("Normalize(empty) err = %v, want ErrInvalidLink", err)
	}
	if _, err := resource.Normalize("file://", "file"); !errors.Is(err, resource.ErrInvalidLink) {
		t.Errorf("Normalize(empty scheme path) err = %v, want ErrInvalidLink", err)
	}
}

func TestRegistryCapabilityDispatch(t *testing.T) {
	reg := resource.NewRegistry()
	reg.Register(stubResolver{
		typ: "readonly",
		fn: func(_ context.Context, link resource.Link) (resource.Result, error) {
			return resource.Result{Link: link, Content: "ro"}, nil
		},
	})
	reg.Register(stubFullBackend{
		stubReadWriter: stubReadWriter{
			stubResolver: stubResolver{
				typ: "full",
				fn: func(_ context.Context, link resource.Link) (resource.Result, error) {
					return resource.Result{Link: link, Content: "read:" + link.Path}, nil
				},
			},
			writeFn: func(_ context.Context, link resource.Link, content string) (resource.Result, error) {
				return resource.Result{Link: link, Content: "write:" + content}, nil
			},
		},
		editFn: func(_ context.Context, link resource.Link, req resource.EditRequest) (resource.Result, error) {
			return resource.Result{Link: link, Content: "edit:" + req.Old + "->" + req.New}, nil
		},
		globFn: func(_ context.Context, link resource.Link, req resource.GlobRequest) (resource.Result, error) {
			return resource.Result{Link: link, Content: "glob:" + link.Path + ":" + req.Pattern}, nil
		},
		grepFn: func(_ context.Context, link resource.Link, req resource.GrepRequest) (resource.Result, error) {
			return resource.Result{Link: link, Content: "grep:" + link.Path + ":" + req.Pattern}, nil
		},
		execFn: func(_ context.Context, link resource.Link, req resource.ExecRequest) (resource.Result, error) {
			return resource.Result{Link: link, Content: "exec:" + link.Path + ":" + req.Command}, nil
		},
	})

	ctx := context.Background()
	if res, err := reg.Edit(ctx, "full://doc", resource.EditRequest{Old: "a", New: "b"}); err != nil || res.Content != "edit:a->b" {
		t.Fatalf("Edit = (%+v, %v)", res, err)
	}
	if res, err := reg.Glob(ctx, "full://dir", resource.GlobRequest{Pattern: "*.go"}); err != nil || res.Content != "glob:dir:*.go" {
		t.Fatalf("Glob = (%+v, %v)", res, err)
	}
	if res, err := reg.Grep(ctx, "full://dir", resource.GrepRequest{Pattern: "foo"}); err != nil || res.Content != "grep:dir:foo" {
		t.Fatalf("Grep = (%+v, %v)", res, err)
	}
	if res, err := reg.Exec(ctx, "full://work", resource.ExecRequest{Command: "pwd"}); err != nil || res.Content != "exec:work:pwd" {
		t.Fatalf("Exec = (%+v, %v)", res, err)
	}

	if _, err := reg.Edit(ctx, "readonly://x", resource.EditRequest{Old: "a", New: "b"}); !errors.Is(err, resource.ErrUnsupported) {
		t.Errorf("Edit unsupported err = %v, want ErrUnsupported", err)
	}
	if _, err := reg.Glob(ctx, "readonly://x", resource.GlobRequest{Pattern: "*"}); !errors.Is(err, resource.ErrUnsupported) {
		t.Errorf("Glob unsupported err = %v, want ErrUnsupported", err)
	}
	if _, err := reg.Grep(ctx, "readonly://x", resource.GrepRequest{Pattern: "a"}); !errors.Is(err, resource.ErrUnsupported) {
		t.Errorf("Grep unsupported err = %v, want ErrUnsupported", err)
	}
	if _, err := reg.Exec(ctx, "readonly://x", resource.ExecRequest{Command: "ls"}); !errors.Is(err, resource.ErrUnsupported) {
		t.Errorf("Exec unsupported err = %v, want ErrUnsupported", err)
	}
}
