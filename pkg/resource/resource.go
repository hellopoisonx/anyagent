package resource

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	ErrInvalidLink = errors.New("resource: invalid link")
	ErrUnknownType = errors.New("resource: unknown type")
	ErrNotFound    = errors.New("resource: not found")
	ErrReadOnly    = errors.New("resource: type is read-only")
	ErrUnsupported = errors.New("resource: operation not supported")
	ErrUnavailable = errors.New("resource: runtime dependency unavailable")
)

type Result struct {
	Link    Link           `json:"link"`
	Content string         `json:"content"`
	Meta    map[string]any `json:"meta,omitempty"`
}

type Resolver interface {
	Type() string
	Resolve(ctx context.Context, link Link) (Result, error)
}

type Writer interface {
	Write(ctx context.Context, link Link, content string) (Result, error)
}

type EditRequest struct {
	Old string `json:"old"`
	New string `json:"new"`
	All bool   `json:"all,omitempty"`
}

type Editor interface {
	Edit(ctx context.Context, link Link, req EditRequest) (Result, error)
}

type GlobRequest struct {
	Pattern string `json:"pattern"`
	Hidden  bool   `json:"hidden,omitempty"`
}

type Globber interface {
	Glob(ctx context.Context, link Link, req GlobRequest) (Result, error)
}

type GrepRequest struct {
	Pattern    string `json:"pattern"`
	IgnoreCase bool   `json:"ignoreCase,omitempty"`
	Hidden     bool   `json:"hidden,omitempty"`
	Include    string `json:"include,omitempty"`
}

type Grepper interface {
	Grep(ctx context.Context, link Link, req GrepRequest) (Result, error)
}

type ExecRequest struct {
	Command string        `json:"command"`
	Timeout time.Duration `json:"timeout,omitempty"`
}

type Execer interface {
	Exec(ctx context.Context, link Link, req ExecRequest) (Result, error)
}

type Registry struct {
	mu        sync.RWMutex
	resolvers map[string]Resolver
}

func NewRegistry() *Registry {
	return &Registry{resolvers: make(map[string]Resolver)}
}

func (reg *Registry) Register(r Resolver) {
	if r == nil {
		panic("resource: Register: nil resolver")
	}
	typ := strings.ToLower(r.Type())
	if !validType(typ) {
		panic(fmt.Sprintf("resource: Register: invalid type %q", r.Type()))
	}
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if _, exists := reg.resolvers[typ]; exists {
		panic(fmt.Sprintf("resource: Register: duplicate type %q", typ))
	}
	reg.resolvers[typ] = r
}

func (reg *Registry) Lookup(typ string) (Resolver, bool) {
	reg.mu.RLock()
	r, ok := reg.resolvers[strings.ToLower(typ)]
	reg.mu.RUnlock()
	return r, ok
}

func (reg *Registry) Types() []string {
	reg.mu.RLock()
	out := make([]string, 0, len(reg.resolvers))
	for typ := range reg.resolvers {
		out = append(out, typ)
	}
	reg.mu.RUnlock()
	sort.Strings(out)
	return out
}

func (reg *Registry) Resolve(ctx context.Context, raw string) (Result, error) {
	link, err := Parse(raw)
	if err != nil {
		return Result{}, err
	}
	return reg.ResolveLink(ctx, link)
}

func (reg *Registry) ResolveLink(ctx context.Context, link Link) (Result, error) {
	link, r, err := reg.dispatch(link)
	if err != nil {
		return Result{}, err
	}
	return r.Resolve(ctx, link)
}

func (reg *Registry) Write(ctx context.Context, raw, content string) (Result, error) {
	link, err := Parse(raw)
	if err != nil {
		return Result{}, err
	}
	return reg.WriteLink(ctx, link, content)
}

func (reg *Registry) WriteLink(ctx context.Context, link Link, content string) (Result, error) {
	link, r, err := reg.dispatch(link)
	if err != nil {
		return Result{}, err
	}
	w, ok := r.(Writer)
	if !ok {
		return Result{}, fmt.Errorf("%w: %s", ErrReadOnly, link.Type)
	}
	return w.Write(ctx, link, content)
}

func (reg *Registry) Edit(ctx context.Context, raw string, req EditRequest) (Result, error) {
	link, err := Parse(raw)
	if err != nil {
		return Result{}, err
	}
	return reg.EditLink(ctx, link, req)
}

func (reg *Registry) EditLink(ctx context.Context, link Link, req EditRequest) (Result, error) {
	link, r, err := reg.dispatch(link)
	if err != nil {
		return Result{}, err
	}
	ed, ok := r.(Editor)
	if !ok {
		return Result{}, fmt.Errorf("%w: edit on %s", ErrUnsupported, link.Type)
	}
	return ed.Edit(ctx, link, req)
}

func (reg *Registry) Glob(ctx context.Context, raw string, req GlobRequest) (Result, error) {
	link, err := Parse(raw)
	if err != nil {
		return Result{}, err
	}
	return reg.GlobLink(ctx, link, req)
}

func (reg *Registry) GlobLink(ctx context.Context, link Link, req GlobRequest) (Result, error) {
	link, r, err := reg.dispatch(link)
	if err != nil {
		return Result{}, err
	}
	g, ok := r.(Globber)
	if !ok {
		return Result{}, fmt.Errorf("%w: glob on %s", ErrUnsupported, link.Type)
	}
	return g.Glob(ctx, link, req)
}

func (reg *Registry) Grep(ctx context.Context, raw string, req GrepRequest) (Result, error) {
	link, err := Parse(raw)
	if err != nil {
		return Result{}, err
	}
	return reg.GrepLink(ctx, link, req)
}

func (reg *Registry) GrepLink(ctx context.Context, link Link, req GrepRequest) (Result, error) {
	link, r, err := reg.dispatch(link)
	if err != nil {
		return Result{}, err
	}
	g, ok := r.(Grepper)
	if !ok {
		return Result{}, fmt.Errorf("%w: grep on %s", ErrUnsupported, link.Type)
	}
	return g.Grep(ctx, link, req)
}

func (reg *Registry) Exec(ctx context.Context, raw string, req ExecRequest) (Result, error) {
	link, err := Parse(raw)
	if err != nil {
		return Result{}, err
	}
	return reg.ExecLink(ctx, link, req)
}

func (reg *Registry) ExecLink(ctx context.Context, link Link, req ExecRequest) (Result, error) {
	link, r, err := reg.dispatch(link)
	if err != nil {
		return Result{}, err
	}
	ex, ok := r.(Execer)
	if !ok {
		return Result{}, fmt.Errorf("%w: exec on %s", ErrUnsupported, link.Type)
	}
	return ex.Exec(ctx, link, req)
}

func (reg *Registry) dispatch(link Link) (Link, Resolver, error) {
	if !validType(link.Type) || link.Path == "" {
		return Link{}, nil, fmt.Errorf("%w: %q", ErrInvalidLink, link.Raw)
	}
	link.Type = strings.ToLower(link.Type)
	if link.Raw == "" {
		link.Raw = link.String()
	}
	r, ok := reg.Lookup(link.Type)
	if !ok {
		return Link{}, nil, fmt.Errorf("%w: %s", ErrUnknownType, link.Type)
	}
	return link, r, nil
}

var defaultRegistry = NewRegistry()

func Register(r Resolver) { defaultRegistry.Register(r) }

func Lookup(typ string) (Resolver, bool) { return defaultRegistry.Lookup(typ) }

func Types() []string { return defaultRegistry.Types() }

func Resolve(ctx context.Context, raw string) (Result, error) {
	return defaultRegistry.Resolve(ctx, raw)
}

func ResolveLink(ctx context.Context, link Link) (Result, error) {
	return defaultRegistry.ResolveLink(ctx, link)
}

func Write(ctx context.Context, raw, content string) (Result, error) {
	return defaultRegistry.Write(ctx, raw, content)
}

func WriteLink(ctx context.Context, link Link, content string) (Result, error) {
	return defaultRegistry.WriteLink(ctx, link, content)
}

func Edit(ctx context.Context, raw string, req EditRequest) (Result, error) {
	return defaultRegistry.Edit(ctx, raw, req)
}

func EditLink(ctx context.Context, link Link, req EditRequest) (Result, error) {
	return defaultRegistry.EditLink(ctx, link, req)
}

func Glob(ctx context.Context, raw string, req GlobRequest) (Result, error) {
	return defaultRegistry.Glob(ctx, raw, req)
}

func GlobLink(ctx context.Context, link Link, req GlobRequest) (Result, error) {
	return defaultRegistry.GlobLink(ctx, link, req)
}

func Grep(ctx context.Context, raw string, req GrepRequest) (Result, error) {
	return defaultRegistry.Grep(ctx, raw, req)
}

func GrepLink(ctx context.Context, link Link, req GrepRequest) (Result, error) {
	return defaultRegistry.GrepLink(ctx, link, req)
}

func Exec(ctx context.Context, raw string, req ExecRequest) (Result, error) {
	return defaultRegistry.Exec(ctx, raw, req)
}

func ExecLink(ctx context.Context, link Link, req ExecRequest) (Result, error) {
	return defaultRegistry.ExecLink(ctx, link, req)
}
