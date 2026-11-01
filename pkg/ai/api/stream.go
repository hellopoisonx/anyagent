package api

import (
	"context"

	"anyagent/pkg/ai"
)

// Stream consumes one streamed generation. Next drives the event loop;
// Event returns the latest delta; after Next returns false, Result
// carries the terminal state and Err any failure. The implementation is
// unexported; adapters surface it as ai.Streamer.
type Stream interface {
	Next() bool
	Event() ai.Event
	Result() ai.Result
	Err() error
	Close() error
}

// eventSource adapts one wire protocol's event feed onto the generic
// stream contract. Every transport supplies its own implementation over
// its SDK types (OpenAI Responses here; Chat Completions and Anthropic
// Messages land alongside).
//
// next delivers the next event: a delta in ev; the terminal generation
// in result; a failure as err. A clean connection end without a
// terminal event is a protocol violation the source reports as an
// error, never a partial success.
type eventSource interface {
	next() (ev ai.Event, result *ai.Result, err error)
	close() error
}

// stream drives the protocol-independent event loop shared by every
// eventSource.
type stream struct {
	src    eventSource
	cur    ai.Event
	result ai.Result
	done   bool // terminal event seen
	err    error
}

var _ Stream = (*stream)(nil)

// newStream binds a protocol source to the shared event loop.
func newStream(src eventSource) Stream { return &stream{src: src} }

// GenerateStream sends the input items to the model and returns a Stream
// of text/reasoning deltas ending in the same Result as Generate.
// Parameter errors fail fast; HTTP errors surface via Stream.Err.
func (c *Client) GenerateStream(ctx context.Context, inputs ...ai.Input) (Stream, error) {
	params, err := c.buildParams(inputs...)
	if err != nil {
		return nil, err
	}
	return newStream(&responsesSource{sse: c.api.Responses.NewStreaming(ctx, params)}), nil
}

// Next advances to the next delta, returning false at the terminal event,
// on error, or when the stream ends prematurely. Idempotent: once it has
// returned false it stays false.
func (s *stream) Next() bool {
	if s.err != nil || s.done {
		return false
	}
	ev, result, err := s.src.next()
	switch {
	case err != nil:
		s.err = err
		return false
	case result != nil:
		s.result = *result
		s.done = true
		return false
	default:
		s.cur = ev
		return true
	}
}

// Event returns the most recent delta delivered by Next.
func (s *stream) Event() ai.Event { return s.cur }

// Result returns the terminal generation; meaningful only after Next has
// returned false without error.
func (s *stream) Result() ai.Result { return s.result }

// Err reports the first failure encountered while streaming, if any.
func (s *stream) Err() error { return s.err }

// Close releases the underlying connection. Safe to call more than once.
func (s *stream) Close() error { return s.src.close() }
