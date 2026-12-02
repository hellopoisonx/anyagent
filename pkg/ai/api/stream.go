package api

import (
	"context"
	"errors"
	"fmt"

	"github.com/openai/openai-go/v3/packages/ssestream"
	"github.com/openai/openai-go/v3/responses"

	"anyagent/pkg/ai"
)

// GenerateStream sends the input items to the model and returns an ai.Streamer
// of text/reasoning deltas ending in the same Result as Generate.
// Parameter errors fail fast; HTTP errors surface via Streamer.Err.
func (c *Client) GenerateStream(ctx context.Context, inputs ...ai.Input) (ai.Streamer, error) {
	params, err := c.buildParams(inputs...)
	if err != nil {
		return nil, err
	}
	return &responsesStream{sse: c.api.Responses.NewStreaming(ctx, params)}, nil
}

// responsesStream adapts OpenAI Responses SSE events onto ai.Streamer.
type responsesStream struct {
	sse    *ssestream.Stream[responses.ResponseStreamEventUnion]
	cur    ai.Event
	result ai.Result
	done   bool // terminal event seen
	err    error
}

var _ ai.Streamer = (*responsesStream)(nil)

// Next advances to the next delta, returning false at the terminal event,
// on error, or when the stream ends prematurely. Idempotent: once it has
// returned false it stays false.
func (s *responsesStream) Next() bool {
	if s.err != nil || s.done {
		return false
	}
	for s.sse.Next() {
		e := s.sse.Current()
		switch e.Type {
		case "response.output_text.delta":
			s.cur = ai.Event{Kind: ai.EventText, Delta: e.Delta}
			return true
		case "response.reasoning_text.delta", "response.reasoning_summary_text.delta":
			s.cur = ai.Event{Kind: ai.EventReasoning, Delta: e.Delta}
			return true
		case "response.completed", "response.incomplete":
			var r responses.Response
			if e.Type == "response.incomplete" {
				r = e.AsResponseIncomplete().Response
			} else {
				r = e.AsResponseCompleted().Response
			}
			s.result = ai.Result{Text: r.OutputText(), Outputs: outputItems(r.Output)}
			s.done = true
			return false
		case "response.failed":
			r := e.AsResponseFailed().Response
			code := string(r.Error.Code)
			if code == "" {
				code = "response_failed"
			}
			s.err = fmt.Errorf("ai: generate stream: response failed (%s)", code)
			return false
		case "error":
			code := e.AsError().Code
			if code == "" {
				code = "stream_error"
			}
			s.err = fmt.Errorf("ai: generate stream: upstream error (%s)", code)
			return false
		}
	}
	if err := s.sse.Err(); err != nil {
		s.err = fmt.Errorf("ai: generate stream: %w", sanitizeAPIError(err))
		return false
	}
	s.err = errors.New("ai: generate stream: ended without a terminal event")
	return false
}

// Event returns the most recent delta delivered by Next.
func (s *responsesStream) Event() ai.Event { return s.cur }

// Result returns the terminal generation; meaningful only after Next has
// returned false without error.
func (s *responsesStream) Result() ai.Result { return s.result }

// Err reports the first failure encountered while streaming, if any.
func (s *responsesStream) Err() error { return s.err }

// Close releases the underlying connection. Safe to call more than once.
func (s *responsesStream) Close() error { return s.sse.Close() }
