package ember

import (
	"context"

	pb "github.com/kacy/ember-go/proto/ember/v1"
)

// Get returns the value for a key, or nil if the key does not exist.
func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	return callBytes(c, ctx, c.rpc.Get, &pb.GetRequest{Key: key})
}

// SetOption configures a SET command.
type SetOption func(*pb.SetRequest)

// WithEX sets the expiration in seconds.
func WithEX(seconds uint64) SetOption {
	return func(r *pb.SetRequest) {
		r.ExpireSeconds = seconds
	}
}

// WithPX sets the expiration in milliseconds.
func WithPX(millis uint64) SetOption {
	return func(r *pb.SetRequest) {
		r.ExpireMillis = millis
	}
}

// WithNX only sets the key if it does not already exist.
func WithNX() SetOption {
	return func(r *pb.SetRequest) {
		r.Nx = true
	}
}

// WithXX only sets the key if it already exists.
func WithXX() SetOption {
	return func(r *pb.SetRequest) {
		r.Xx = true
	}
}

func buildSetRequest(key string, value []byte, opts []SetOption) *pb.SetRequest {
	req := &pb.SetRequest{Key: key, Value: value}
	for _, opt := range opts {
		opt(req)
	}
	return req
}

// Set stores a key-value pair. Returns true if the key was set.
func (c *Client) Set(ctx context.Context, key string, value []byte, opts ...SetOption) (bool, error) {
	resp, err := callRPC(c, ctx, c.rpc.Set, buildSetRequest(key, value, opts))
	if err != nil {
		return false, err
	}
	return resp.Ok, nil
}

// MGet returns the values for the specified keys. Missing keys have nil entries.
func (c *Client) MGet(ctx context.Context, keys ...string) ([][]byte, error) {
	resp, err := callRPC(c, ctx, c.rpc.MGet, &pb.MGetRequest{Keys: keys})
	if err != nil {
		return nil, err
	}
	return optValuesSlice(resp.Values), nil
}

// MSet atomically sets multiple key-value pairs.
func (c *Client) MSet(ctx context.Context, pairs map[string][]byte) error {
	_, err := callRPC(c, ctx, c.rpc.MSet, &pb.MSetRequest{Pairs: pbKeyValues(pairs)})
	return err
}

// Getset sets key to value and returns the old value. Returns nil if the key didn't exist.
func (c *Client) Getset(ctx context.Context, key string, value []byte) ([]byte, error) {
	return callBytes(c, ctx, c.rpc.Getset, &pb.GetsetRequest{Key: key, Value: value})
}

// Msetnx sets multiple key-value pairs only if none exist. Returns true if all were set.
func (c *Client) Msetnx(ctx context.Context, pairs map[string][]byte) (bool, error) {
	return callBool(c, ctx, c.rpc.Msetnx, &pb.MsetnxRequest{Pairs: pbKeyValues(pairs)})
}

// Incr increments a key by 1 and returns the new value.
func (c *Client) Incr(ctx context.Context, key string) (int64, error) {
	return callInt(c, ctx, c.rpc.Incr, &pb.IncrRequest{Key: key})
}

// IncrBy increments a key by delta and returns the new value.
func (c *Client) IncrBy(ctx context.Context, key string, delta int64) (int64, error) {
	return callInt(c, ctx, c.rpc.IncrBy, &pb.IncrByRequest{Key: key, Delta: delta})
}

// Decr decrements a key by 1 and returns the new value.
func (c *Client) Decr(ctx context.Context, key string) (int64, error) {
	return callInt(c, ctx, c.rpc.Decr, &pb.DecrRequest{Key: key})
}

// DecrBy decrements a key by delta and returns the new value.
func (c *Client) DecrBy(ctx context.Context, key string, delta int64) (int64, error) {
	return callInt(c, ctx, c.rpc.DecrBy, &pb.DecrByRequest{Key: key, Delta: delta})
}

// IncrByFloat increments a key by a floating-point delta and returns the new value.
func (c *Client) IncrByFloat(ctx context.Context, key string, delta float64) (float64, error) {
	return callFloat(c, ctx, c.rpc.IncrByFloat, &pb.IncrByFloatRequest{Key: key, Delta: delta})
}

// Append appends value to the string at key and returns the new byte length.
func (c *Client) Append(ctx context.Context, key string, value []byte) (int64, error) {
	return callInt(c, ctx, c.rpc.Append, &pb.AppendRequest{Key: key, Value: value})
}

// Strlen returns the byte length of the string at key, or 0 if it does not exist.
func (c *Client) Strlen(ctx context.Context, key string) (int64, error) {
	return callInt(c, ctx, c.rpc.Strlen, &pb.StrlenRequest{Key: key})
}

// GetDel atomically returns the value of key and deletes it, or nil if absent.
func (c *Client) GetDel(ctx context.Context, key string) ([]byte, error) {
	return callBytes(c, ctx, c.rpc.GetDel, &pb.GetDelRequest{Key: key})
}

// GetExOption configures a GETEX command.
type GetExOption func(*pb.GetExRequest)

// WithGetExEX sets the expiry in seconds.
func WithGetExEX(seconds uint64) GetExOption {
	return func(r *pb.GetExRequest) {
		r.ExpireSeconds = seconds
	}
}

// WithGetExPX sets the expiry in milliseconds. Takes precedence over WithGetExEX.
func WithGetExPX(millis uint64) GetExOption {
	return func(r *pb.GetExRequest) {
		r.ExpireMillis = millis
	}
}

// WithGetExPersist removes the existing expiry, making the key persistent.
func WithGetExPersist() GetExOption {
	return func(r *pb.GetExRequest) {
		r.Persist = true
	}
}

// GetEx returns the value of key and optionally updates or clears its expiration.
func (c *Client) GetEx(ctx context.Context, key string, opts ...GetExOption) ([]byte, error) {
	req := &pb.GetExRequest{Key: key}
	for _, opt := range opts {
		opt(req)
	}
	return callBytes(c, ctx, c.rpc.GetEx, req)
}

// GetRange returns the byte substring [start, end] of the string stored at key.
func (c *Client) GetRange(ctx context.Context, key string, start, end int64) ([]byte, error) {
	return callBytes(c, ctx, c.rpc.GetRange, &pb.GetRangeRequest{
		Key:   key,
		Start: start,
		End:   end,
	})
}

// SetRange overwrites part of the string at key starting at offset and returns the new byte length.
func (c *Client) SetRange(ctx context.Context, key string, offset int64, value []byte) (int64, error) {
	return callInt(c, ctx, c.rpc.SetRange, &pb.SetRangeRequest{
		Key:    key,
		Offset: offset,
		Value:  value,
	})
}

// --- bitmaps ---

// Getbit returns the bit at offset in the string stored at key.
func (c *Client) Getbit(ctx context.Context, key string, offset uint64) (int64, error) {
	return callInt(c, ctx, c.rpc.Getbit, &pb.GetbitRequest{Key: key, Offset: offset})
}

// Setbit sets or clears the bit at offset. Returns the original bit value.
func (c *Client) Setbit(ctx context.Context, key string, offset uint64, value uint32) (int64, error) {
	return callInt(c, ctx, c.rpc.Setbit, &pb.SetbitRequest{Key: key, Offset: offset, Value: value})
}

// Bitcount counts set bits in the string at key. Set hasRange to true to restrict
// counting to [start, end] in the given unit ("BYTE" or "BIT").
func (c *Client) Bitcount(ctx context.Context, key string, start, end int64, unit string, hasRange bool) (int64, error) {
	return callInt(c, ctx, c.rpc.Bitcount, &pb.BitcountRequest{
		Key:      key,
		HasRange: hasRange,
		Start:    start,
		End:      end,
		Unit:     unit,
	})
}

// Bitpos finds the first set (bit=1) or clear (bit=0) bit in the string at key.
// Set hasRange to true to restrict the search to [start, end] in the given unit ("BYTE" or "BIT").
func (c *Client) Bitpos(ctx context.Context, key string, bit uint32, start, end int64, unit string, hasRange bool) (int64, error) {
	return callInt(c, ctx, c.rpc.Bitpos, &pb.BitposRequest{
		Key:      key,
		Bit:      bit,
		HasRange: hasRange,
		Start:    start,
		End:      end,
		Unit:     unit,
	})
}

// Bitop performs a bitwise operation between strings. op is "AND", "OR", "XOR", or "NOT".
func (c *Client) Bitop(ctx context.Context, op, dest string, keys []string) (int64, error) {
	return callInt(c, ctx, c.rpc.Bitop, &pb.BitopRequest{Op: op, Dest: dest, Keys: keys})
}
