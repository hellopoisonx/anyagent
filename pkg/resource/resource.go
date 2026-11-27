package resource

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
)

var (
	ErrInvalidLink = errors.New("resource: invalid link")
	ErrUnknownType = errors.New("resource: unknown type")
	ErrNotFound    = errors.New("resource: not found")
	ErrReadOnly    = errors.New("resource: type is read-only")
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
