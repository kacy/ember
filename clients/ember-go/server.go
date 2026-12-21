package ember

import (
	"context"

	pb "github.com/kacy/ember-go/proto/ember/v1"
)

// ServerTime is the server clock returned by Time.
type ServerTime struct {
	Seconds      int64
	Microseconds int64
}

// Ping sends a PING and returns the response.
func (c *Client) Ping(ctx context.Context) (string, error) {
	resp, err := callRPC(c, ctx, c.rpc.Ping, &pb.PingRequest{})
	if err != nil {
		return "", err
	}
	return resp.Message, nil
}

// PingMessage sends a PING with a custom message and returns the echoed response.
func (c *Client) PingMessage(ctx context.Context, message string) (string, error) {
	resp, err := callRPC(c, ctx, c.rpc.Ping, &pb.PingRequest{Message: &message})
	if err != nil {
		return "", err
	}
	return resp.Message, nil
}

// Echo sends a message and returns it back.
func (c *Client) Echo(ctx context.Context, message string) (string, error) {
	resp, err := callRPC(c, ctx, c.rpc.Echo, &pb.EchoRequest{Message: message})
	if err != nil {
		return "", err
	}
	return resp.Message, nil
}

// FlushDB removes all keys from the database.
func (c *Client) FlushDB(ctx context.Context) error {
	return callStatus(c, ctx, c.rpc.FlushDb, &pb.FlushDbRequest{})
}

// FlushDBAsync removes all keys from the database asynchronously.
func (c *Client) FlushDBAsync(ctx context.Context) error {
	return callStatus(c, ctx, c.rpc.FlushDb, &pb.FlushDbRequest{Async: true})
}

// DBSize returns the total number of keys across all shards.
func (c *Client) DBSize(ctx context.Context) (int64, error) {
	return callInt(c, ctx, c.rpc.DbSize, &pb.DbSizeRequest{})
}

// Info returns server statistics, optionally filtered to a single section.
func (c *Client) Info(ctx context.Context, section *string) (string, error) {
	resp, err := callRPC(c, ctx, c.rpc.Info, &pb.InfoRequest{Section: section})
	if err != nil {
		return "", err
	}
	return resp.Info, nil
}

// BgSave triggers a background snapshot.
func (c *Client) BgSave(ctx context.Context) (string, error) {
	return callStatusString(c, ctx, c.rpc.BgSave, &pb.BgSaveRequest{})
}

// BgRewriteAof triggers a background AOF rewrite.
func (c *Client) BgRewriteAof(ctx context.Context) (string, error) {
	return callStatusString(c, ctx, c.rpc.BgRewriteAof, &pb.BgRewriteAofRequest{})
}

// Time returns the current server time.
func (c *Client) Time(ctx context.Context) (ServerTime, error) {
	resp, err := callRPC(c, ctx, c.rpc.Time, &pb.TimeRequest{})
	if err != nil {
		return ServerTime{}, err
	}
	return ServerTime{Seconds: resp.Seconds, Microseconds: resp.Microseconds}, nil
}

// LastSave returns the Unix timestamp of the last successful BGSAVE.
func (c *Client) LastSave(ctx context.Context) (int64, error) {
	return callInt(c, ctx, c.rpc.LastSave, &pb.LastSaveRequest{})
}

// --- slowlog ---

// SlowLogEntry represents a single entry in the slow log.
type SlowLogEntry struct {
	ID            uint64
	TimestampUnix uint64
	DurationMicro uint64
	Command       string
}

// SlowLogGet returns slow log entries.
func (c *Client) SlowLogGet(ctx context.Context, count *uint32) ([]SlowLogEntry, error) {
	resp, err := callRPC(c, ctx, c.rpc.SlowLogGet, &pb.SlowLogGetRequest{Count: count})
	if err != nil {
		return nil, err
	}
	entries := make([]SlowLogEntry, len(resp.Entries))
	for i, e := range resp.Entries {
		entries[i] = SlowLogEntry{
			ID:            e.Id,
			TimestampUnix: e.TimestampUnix,
			DurationMicro: e.DurationMicros,
			Command:       e.Command,
		}
	}
	return entries, nil
}

// SlowLogLen returns the number of slow log entries.
func (c *Client) SlowLogLen(ctx context.Context) (int64, error) {
	return callInt(c, ctx, c.rpc.SlowLogLen, &pb.SlowLogLenRequest{})
}

// SlowLogReset clears the slow log.
func (c *Client) SlowLogReset(ctx context.Context) error {
	return callStatus(c, ctx, c.rpc.SlowLogReset, &pb.SlowLogResetRequest{})
}
