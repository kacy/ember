package ember

import (
	"context"

	pb "github.com/kacy/ember-go/proto/ember/v1"
)

// ScanPage is a single page of results from SCAN.
type ScanPage struct {
	Cursor uint64
	Keys   []string
}

// Del removes the specified keys and returns the number deleted.
func (c *Client) Del(ctx context.Context, keys ...string) (int64, error) {
	resp, err := callRPC(c, ctx, c.rpc.Del, &pb.DelRequest{Keys: keys})
	if err != nil {
		return 0, err
	}
	return resp.Deleted, nil
}

// Unlink removes keys asynchronously (background deallocation). Returns the
// number of keys removed.
func (c *Client) Unlink(ctx context.Context, keys ...string) (int64, error) {
	resp, err := callRPC(c, ctx, c.rpc.Unlink, &pb.UnlinkRequest{Keys: keys})
	if err != nil {
		return 0, err
	}
	return resp.Deleted, nil
}

// Exists returns the number of keys that exist.
func (c *Client) Exists(ctx context.Context, keys ...string) (int64, error) {
	return callInt(c, ctx, c.rpc.Exists, &pb.ExistsRequest{Keys: keys})
}

// Expire sets a timeout on a key in seconds. Returns true if the timeout was set.
func (c *Client) Expire(ctx context.Context, key string, seconds uint64) (bool, error) {
	return callBool(c, ctx, c.rpc.Expire, &pb.ExpireRequest{Key: key, Seconds: seconds})
}

// PExpire sets a timeout on a key in milliseconds. Returns true if the timeout was set.
func (c *Client) PExpire(ctx context.Context, key string, millis uint64) (bool, error) {
	return callBool(c, ctx, c.rpc.PExpire, &pb.PExpireRequest{Key: key, Milliseconds: millis})
}

// Persist removes the existing timeout on key. Returns true if an expiry was removed.
func (c *Client) Persist(ctx context.Context, key string) (bool, error) {
	return callBool(c, ctx, c.rpc.Persist, &pb.PersistRequest{Key: key})
}

// TTL returns the remaining time to live in seconds. Returns -1 if the key
// has no expiry, -2 if the key does not exist.
func (c *Client) TTL(ctx context.Context, key string) (int64, error) {
	resp, err := callRPC(c, ctx, c.rpc.Ttl, &pb.TtlRequest{Key: key})
	if err != nil {
		return 0, err
	}
	return resp.Value, nil
}

// PTTL returns the remaining time to live in milliseconds. Returns -1 if the key
// has no expiry, -2 if the key does not exist.
func (c *Client) PTTL(ctx context.Context, key string) (int64, error) {
	resp, err := callRPC(c, ctx, c.rpc.PTtl, &pb.PTtlRequest{Key: key})
	if err != nil {
		return 0, err
	}
	return resp.Value, nil
}

// Expiretime returns the absolute unix expiry timestamp in seconds (-1 = no expiry, -2 = missing).
func (c *Client) Expiretime(ctx context.Context, key string) (int64, error) {
	return callInt(c, ctx, c.rpc.Expiretime, &pb.ExpiretimeRequest{Key: key})
}

// Pexpiretime returns the absolute unix expiry timestamp in milliseconds (-1 = no expiry, -2 = missing).
func (c *Client) Pexpiretime(ctx context.Context, key string) (int64, error) {
	return callInt(c, ctx, c.rpc.Pexpiretime, &pb.PexpiretimeRequest{Key: key})
}

// Expireat sets the expiry at an absolute unix timestamp (seconds). Returns true if set.
func (c *Client) Expireat(ctx context.Context, key string, timestamp uint64) (bool, error) {
	return callBool(c, ctx, c.rpc.Expireat, &pb.ExpireatRequest{Key: key, Timestamp: timestamp})
}

// Pexpireat sets the expiry at an absolute unix timestamp (milliseconds). Returns true if set.
func (c *Client) Pexpireat(ctx context.Context, key string, timestampMs uint64) (bool, error) {
	return callBool(c, ctx, c.rpc.Pexpireat, &pb.PexpireatRequest{Key: key, TimestampMs: timestampMs})
}

// Type returns the type of the value stored at key ("string", "list", "set", "zset", "hash", or "none").
func (c *Client) Type(ctx context.Context, key string) (string, error) {
	resp, err := callRPC(c, ctx, c.rpc.Type, &pb.TypeRequest{Key: key})
	if err != nil {
		return "", err
	}
	return resp.TypeName, nil
}

// Keys returns all keys matching the glob pattern. Prefer Scan on large datasets.
func (c *Client) Keys(ctx context.Context, pattern string) ([]string, error) {
	return callKeys(c, ctx, c.rpc.Keys, &pb.KeysRequest{Pattern: pattern})
}

// Rename renames key to newKey.
func (c *Client) Rename(ctx context.Context, key, newKey string) error {
	return callStatus(c, ctx, c.rpc.Rename, &pb.RenameRequest{Key: key, NewKey: newKey})
}

// Scan iterates over keys in the keyspace one page at a time; complete when Cursor == 0.
func (c *Client) Scan(ctx context.Context, cursor uint64, opts ...ScanOption) (*ScanPage, error) {
	cfg := applyScanOptions(opts)
	resp, err := callRPC(c, ctx, c.rpc.Scan, &pb.ScanRequest{
		Cursor:  cursor,
		Count:   cfg.count,
		Pattern: cfg.pattern,
	})
	if err != nil {
		return nil, err
	}
	return &ScanPage{Cursor: resp.Cursor, Keys: resp.Keys}, nil
}

// Copy copies the value stored at source to destination. Set replace to true to
// overwrite destination if it already exists.
func (c *Client) Copy(ctx context.Context, source, destination string, replace bool) (bool, error) {
	return callBool(c, ctx, c.rpc.Copy, &pb.CopyRequest{
		Source:      source,
		Destination: destination,
		Replace:     replace,
	})
}

// RandomKey returns a random key from the database, or nil if the database is empty.
func (c *Client) RandomKey(ctx context.Context) (*string, error) {
	val, err := callBytes(c, ctx, c.rpc.RandomKey, &pb.RandomKeyRequest{})
	if err != nil || val == nil {
		return nil, err
	}
	key := string(val)
	return &key, nil
}

// Touch updates the last-access time of the specified keys and returns how many exist.
func (c *Client) Touch(ctx context.Context, keys ...string) (int64, error) {
	return callInt(c, ctx, c.rpc.Touch, &pb.TouchRequest{Keys: keys})
}
