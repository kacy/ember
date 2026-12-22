package ember

import (
	"context"
	"errors"
	"io"

	pb "github.com/kacy/ember-go/proto/ember/v1"
)

// Publish sends a message to a channel. Returns the number of subscribers
// that received the message.
func (c *Client) Publish(ctx context.Context, channel string, message []byte) (int64, error) {
	return callInt(c, ctx, c.rpc.Publish, &pb.PublishRequest{
		Channel: channel,
		Message: message,
	})
}

// SubscribeEvent represents a message received on a subscription.
type SubscribeEvent struct {
	Kind    string // "message" or "pmessage"
	Channel string
	Data    []byte
	Pattern string // only set for pmessage
}

// Subscription holds the channels returned by [Client.Subscribe].
// Events are read from C; any stream error that ends the subscription
// is retrievable via Err() after C is closed.
type Subscription struct {
	// C receives events until the stream ends or the context is cancelled.
	C    <-chan SubscribeEvent
	done chan struct{}
	err  error
}

// Err returns the first error that caused the subscription stream to close,
// or nil if the stream ended cleanly (context cancellation or EOF).
// Err may be called multiple times; subsequent calls return the same error.
func (s *Subscription) Err() error {
	if s == nil {
		return nil
	}
	<-s.done
	return s.err
}

// Subscribe opens a server-streaming subscription for the given channels
// and/or patterns. Returns a Subscription whose C field yields events
// until the context is cancelled or the stream ends. Use sub.Err() after
// the channel closes to check whether the stream ended due to an error.
func (c *Client) Subscribe(ctx context.Context, channels []string, patterns []string) (*Subscription, error) {
	stream, err := c.rpc.Subscribe(c.ctx(ctx), &pb.SubscribeRequest{
		Channels: channels,
		Patterns: patterns,
	})
	if err != nil {
		return nil, wrapErr(err)
	}

	ch := make(chan SubscribeEvent, 64)
	sub := &Subscription{C: ch, done: make(chan struct{})}
	go func() {
		defer close(ch)
		defer close(sub.done)
		for {
			evt, recvErr := stream.Recv()
			if recvErr != nil {
				if !errors.Is(recvErr, io.EOF) && ctx.Err() == nil {
					sub.err = wrapErr(recvErr)
				}
				return
			}
			se := SubscribeEvent{
				Kind:    evt.Kind,
				Channel: evt.Channel,
				Data:    evt.Data,
			}
			if evt.Pattern != nil {
				se.Pattern = *evt.Pattern
			}
			select {
			case ch <- se:
			case <-ctx.Done():
				return
			}
		}
	}()

	return sub, nil
}

// PubSubChannels returns active channel names, optionally filtered by pattern.
func (c *Client) PubSubChannels(ctx context.Context, pattern *string) ([]string, error) {
	return callKeys(c, ctx, c.rpc.PubSubChannels, &pb.PubSubChannelsRequest{Pattern: pattern})
}

// PubSubNumSub returns subscriber counts for the given channels.
func (c *Client) PubSubNumSub(ctx context.Context, channels ...string) (map[string]int64, error) {
	resp, err := callRPC(c, ctx, c.rpc.PubSubNumSub, &pb.PubSubNumSubRequest{Channels: channels})
	if err != nil {
		return nil, err
	}
	result := make(map[string]int64, len(resp.Counts))
	for _, cnt := range resp.Counts {
		result[cnt.Channel] = cnt.Count
	}
	return result, nil
}

// PubSubNumPat returns the number of active pattern subscriptions across all clients.
func (c *Client) PubSubNumPat(ctx context.Context) (int64, error) {
	return callInt(c, ctx, c.rpc.PubSubNumPat, &pb.PubSubNumPatRequest{})
}
