package builtin

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/resource"
)

const (
	TypeTime                    = "time"
	EventTimeDelivered bus.Type = "time.delivered"

	DeliveryPending   = "pending"
	DeliveryDelivered = "delivered"
	DeliveryFailed    = "failed"
	DeliveryCancelled = "cancelled"

	maxTrackedDeliveries = 512
)

type TimeDelivered struct {
	ID        string    `json:"id"`
	Target    string    `json:"target,omitempty"`
	DeliverAt time.Time `json:"deliverAt"`
	Content   string    `json:"content"`
}

func (d TimeDelivered) Message() ai.Message {
	return ai.Message{
		Role:    ai.RoleNotification,
		Content: fmt.Sprintf("scheduled delivery arrived: %s\n%s", d.ID, d.Content),
	}
}

type Delivery struct {
	ID          string    `json:"id"`
	Target      string    `json:"target,omitempty"`
	Content     string    `json:"content"`
	DeliverAt   time.Time `json:"deliverAt"`
	DeliveredAt time.Time `json:"deliveredAt,omitempty"`
	Status      string    `json:"status"`
	Error       string    `json:"error,omitempty"`
}

type scheduledItem struct {
	delivery Delivery
	timer    *time.Timer
}

type Scheduler struct {
	mu     sync.Mutex
	items  map[string]*scheduledItem
	order  []string
	closed bool
}

func NewScheduler() *Scheduler {
	return &Scheduler{items: make(map[string]*scheduledItem)}
}

func (s *Scheduler) Load(id string) (Delivery, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	it, ok := s.items[id]
	if !ok {
		return Delivery{}, false
	}
	return it.delivery, true
}

func (s *Scheduler) Cancel(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	it, ok := s.items[id]
	if !ok || it.delivery.Status != DeliveryPending {
		return false
	}
	if it.timer != nil && !it.timer.Stop() {
		return false
	}
	it.delivery.Status = DeliveryCancelled
	return true
}

func (s *Scheduler) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for _, it := range s.items {
		if it.delivery.Status == DeliveryPending && it.timer != nil {
			if it.timer.Stop() {
				it.delivery.Status = DeliveryCancelled
			}
		}
	}
}

func (s *Scheduler) schedule(ctx context.Context, deliverAt time.Time, target, content string) (Delivery, error) {
	id := newDeliveryID()
	d := Delivery{
		ID:        id,
		Target:    target,
		Content:   content,
		DeliverAt: deliverAt,
		Status:    DeliveryPending,
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return Delivery{}, fmt.Errorf("%w: time scheduler is closed", resource.ErrUnavailable)
	}
	it := &scheduledItem{delivery: d}
	s.items[id] = it
	s.order = append(s.order, id)
	s.evictFinishedLocked()

	delay := time.Until(deliverAt)
	if delay < 0 {
		delay = 0
	}
	deliveryCtx := context.WithoutCancel(ctx)
	it.timer = time.AfterFunc(delay, func() {
		var err error
		if target != "" {
			_, err = resource.Write(deliveryCtx, target, content)
		} else {
			b, ok := bus.FromContext(deliveryCtx)
			if !ok {
				err = fmt.Errorf("%w: time delivery requires bus in context", resource.ErrUnavailable)
			} else {
				_, err = bus.Publish(b, deliveryCtx, EventTimeDelivered, resource.AgentIDFrom(deliveryCtx), TimeDelivered{
					ID:        id,
					DeliverAt: deliverAt,
					Content:   content,
				})
			}
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if it.delivery.Status != DeliveryPending {
			return
		}
		it.delivery.DeliveredAt = time.Now().UTC()
		if err != nil {
			it.delivery.Status = DeliveryFailed
			it.delivery.Error = err.Error()
		} else {
			it.delivery.Status = DeliveryDelivered
		}
	})
	s.mu.Unlock()
	return d, nil
}

func (s *Scheduler) evictFinishedLocked() {
	if len(s.order) <= maxTrackedDeliveries {
		return
	}
	kept := s.order[:0]
	excess := len(s.order) - maxTrackedDeliveries
	for _, id := range s.order {
		if excess > 0 {
			if ev, ok := s.items[id]; ok && ev.delivery.Status != DeliveryPending {
				delete(s.items, id)
				excess--
				continue
			}
		}
		kept = append(kept, id)
	}
	s.order = kept
}

type schedulerKey struct{}

var (
	defaultScheduler = NewScheduler()
	busSchedulersMu  sync.Mutex
	busSchedulers    = map[*bus.Bus]*Scheduler{}
)

func WithScheduler(ctx context.Context, s *Scheduler) context.Context {
	return context.WithValue(ctx, schedulerKey{}, s)
}

func schedulerFrom(ctx context.Context) *Scheduler {
	if ctx != nil {
		if s, ok := ctx.Value(schedulerKey{}).(*Scheduler); ok && s != nil {
			return s
		}
		if b, ok := bus.FromContext(ctx); ok {
			busSchedulersMu.Lock()
			s := busSchedulers[b]
			created := false
			if s == nil {
				s = NewScheduler()
				busSchedulers[b] = s
				created = true
			}
			busSchedulersMu.Unlock()
			if created {
				b.OnClose(func() {
					busSchedulersMu.Lock()
					delete(busSchedulers, b)
					busSchedulersMu.Unlock()
					s.Close()
				})
			}
			return s
		}
	}
	return defaultScheduler
}

type timeResolver struct{}

func (timeResolver) Type() string { return TypeTime }

func (timeResolver) Resolve(ctx context.Context, link resource.Link) (resource.Result, error) {
	trimmed := strings.TrimPrefix(link.Path, "/")
	if id, ok := strings.CutPrefix(trimmed, "delivery/"); ok {
		if id == "" {
			return resource.Result{}, fmt.Errorf("%w: empty delivery id in %q", resource.ErrInvalidLink, link.Raw)
		}
		d, found := schedulerFrom(ctx).Load(id)
		if !found {
			return resource.Result{}, fmt.Errorf("%w: delivery %q", resource.ErrNotFound, id)
		}
		meta := map[string]any{
			"id":        d.ID,
			"target":    d.Target,
			"deliverAt": d.DeliverAt.UTC().Format(time.RFC3339Nano),
			"status":    d.Status,
		}
		if !d.DeliveredAt.IsZero() {
			meta["deliveredAt"] = d.DeliveredAt.UTC().Format(time.RFC3339Nano)
		}
		if d.Error != "" {
			meta["error"] = d.Error
		}
		summary := fmt.Sprintf("delivery %s: status=%s deliver_at=%s", d.ID, d.Status, d.DeliverAt.UTC().Format(time.RFC3339))
		if d.Target != "" {
			summary += " target=" + d.Target
		}
		if d.Error != "" {
			summary += " error=" + d.Error
		}
		return resource.Result{Link: link, Content: summary, Meta: meta}, nil
	}

	deliverAt, target, err := parseTimeLink(link, time.Now().UTC())
	if err != nil {
		return resource.Result{}, err
	}
	if err := validateWritableTarget(target); err != nil {
		return resource.Result{}, err
	}
	delay := time.Until(deliverAt)
	if delay < 0 {
		delay = 0
	}
	meta := map[string]any{
		"deliverAt": deliverAt.UTC().Format(time.RFC3339Nano),
		"delayMs":   delay.Milliseconds(),
		"target":    target,
	}
	content := fmt.Sprintf("deliver_at=%s", deliverAt.UTC().Format(time.RFC3339))
	if target != "" {
		content += " target=" + target
	}
	return resource.Result{Link: link, Content: content, Meta: meta}, nil
}

func (timeResolver) Write(ctx context.Context, link resource.Link, content string) (resource.Result, error) {
	trimmed := strings.TrimPrefix(link.Path, "/")
	if strings.HasPrefix(trimmed, "delivery/") {
		return resource.Result{}, fmt.Errorf("%w: cannot schedule onto delivery handle %q", resource.ErrInvalidLink, link.Raw)
	}
	deliverAt, target, err := parseTimeLink(link, time.Now().UTC())
	if err != nil {
		return resource.Result{}, err
	}
	if err := validateWritableTarget(target); err != nil {
		return resource.Result{}, err
	}
	if target == "" {
		if _, ok := bus.FromContext(ctx); !ok {
			return resource.Result{}, fmt.Errorf("%w: time link without target requires bus in context", resource.ErrUnavailable)
		}
	}

	d, err := schedulerFrom(ctx).schedule(ctx, deliverAt, target, content)
	if err != nil {
		return resource.Result{}, err
	}
	handle := resource.Link{
		Type: TypeTime,
		Path: "delivery/" + d.ID,
		Raw:  resource.Format(TypeTime, "delivery/"+d.ID),
	}
	summary := fmt.Sprintf("scheduled delivery %s at %s", d.ID, d.DeliverAt.UTC().Format(time.RFC3339))
	if d.Target != "" {
		summary += " -> " + d.Target
	}
	return resource.Result{
		Link:    handle,
		Content: summary,
		Meta: map[string]any{
			"id":        d.ID,
			"deliverAt": d.DeliverAt.UTC().Format(time.RFC3339Nano),
			"target":    d.Target,
			"status":    d.Status,
		},
	}, nil
}

func validateWritableTarget(target string) error {
	if target == "" {
		return nil
	}
	targetLink, err := resource.Parse(target)
	if err != nil {
		return fmt.Errorf("%w: target %q: %v", resource.ErrInvalidLink, target, err)
	}
	r, ok := resource.Lookup(targetLink.Type)
	if !ok {
		return fmt.Errorf("%w: %s", resource.ErrUnknownType, targetLink.Type)
	}
	if _, writable := r.(resource.Writer); !writable {
		return fmt.Errorf("%w: %s", resource.ErrReadOnly, targetLink.Type)
	}
	return nil
}

func parseTimeLink(link resource.Link, now time.Time) (time.Time, string, error) {
	p := strings.TrimPrefix(link.Path, "/")
	if p == "" {
		return time.Time{}, "", fmt.Errorf("%w: empty time spec in %q", resource.ErrInvalidLink, link.Raw)
	}
	mode := ""
	switch {
	case strings.HasPrefix(p, "after/"):
		mode = "after"
		p = strings.TrimPrefix(p, "after/")
	case strings.HasPrefix(p, "at/"):
		mode = "at"
		p = strings.TrimPrefix(p, "at/")
	}

	whenSpec, pathTarget, _ := strings.Cut(p, "/")
	queryTarget := link.Query.Get("to")
	if pathTarget != "" && queryTarget != "" {
		return time.Time{}, "", fmt.Errorf("%w: target specified in both path and query in %q", resource.ErrInvalidLink, link.Raw)
	}
	target := pathTarget
	if target != "" && len(link.Query) > 0 {
		forwarded := url.Values{}
		for k, vs := range link.Query {
			if k != "to" {
				forwarded[k] = vs
			}
		}
		if len(forwarded) > 0 {
			target += "?" + forwarded.Encode()
		}
	}
	if target == "" {
		target = queryTarget
	}
	if whenSpec == "" {
		return time.Time{}, "", fmt.Errorf("%w: empty time spec in %q", resource.ErrInvalidLink, link.Raw)
	}

	deliverAt, err := parseWhen(mode, whenSpec, now)
	if err != nil {
		return time.Time{}, "", fmt.Errorf("%w: %v", resource.ErrInvalidLink, err)
	}
	return deliverAt, target, nil
}

func parseWhen(mode, spec string, now time.Time) (time.Time, error) {
	parseDelay := func(raw string) (time.Time, error) {
		raw = strings.TrimPrefix(raw, "+")
		d, err := time.ParseDuration(raw)
		if err != nil {
			return time.Time{}, fmt.Errorf("invalid duration %q: %w", spec, err)
		}
		if d < 0 {
			return time.Time{}, fmt.Errorf("negative duration %q", spec)
		}
		return now.Add(d).UTC(), nil
	}
	parseTimestamp := func(raw string) (time.Time, error) {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return time.Time{}, fmt.Errorf("invalid timestamp %q: %w", spec, err)
		}
		return t.UTC(), nil
	}

	switch mode {
	case "after":
		return parseDelay(spec)
	case "at":
		return parseTimestamp(spec)
	default:
		if strings.HasPrefix(spec, "+") {
			return parseDelay(spec)
		}
		if t, err := parseTimestamp(spec); err == nil {
			return t, nil
		}
		return parseDelay(spec)
	}
}

func newDeliveryID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		binary.BigEndian.PutUint64(b[:], uint64(time.Now().UnixNano()))
	}
	return "dlv_" + hex.EncodeToString(b[:])
}

func init() { resource.Register(timeResolver{}) }
