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
	resp, err := c.rpc.Del(c.ctx(ctx), &pb.DelRequest{Keys: keys})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Deleted, nil
}

// Unlink removes keys asynchronously (background deallocation). Returns the
// number of keys removed.
func (c *Client) Unlink(ctx context.Context, keys ...string) (int64, error) {
	resp, err := c.rpc.Unlink(c.ctx(ctx), &pb.UnlinkRequest{Keys: keys})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Deleted, nil
}

// Exists returns the number of keys that exist.
func (c *Client) Exists(ctx context.Context, keys ...string) (int64, error) {
	resp, err := c.rpc.Exists(c.ctx(ctx), &pb.ExistsRequest{Keys: keys})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// Expire sets a timeout on a key in seconds. Returns true if the timeout was set.
func (c *Client) Expire(ctx context.Context, key string, seconds uint64) (bool, error) {
	resp, err := c.rpc.Expire(c.ctx(ctx), &pb.ExpireRequest{Key: key, Seconds: seconds})
	if err != nil {
		return false, wrapErr(err)
	}
	return resp.Value, nil
}

// PExpire sets a timeout on a key in milliseconds. Returns true if the timeout was set.
func (c *Client) PExpire(ctx context.Context, key string, millis uint64) (bool, error) {
	resp, err := c.rpc.PExpire(c.ctx(ctx), &pb.PExpireRequest{Key: key, Milliseconds: millis})
	if err != nil {
		return false, wrapErr(err)
	}
	return resp.Value, nil
}

// Persist removes the existing timeout on key. Returns true if an expiry was removed.
func (c *Client) Persist(ctx context.Context, key string) (bool, error) {
	resp, err := c.rpc.Persist(c.ctx(ctx), &pb.PersistRequest{Key: key})
	if err != nil {
		return false, wrapErr(err)
	}
	return resp.Value, nil
}

// TTL returns the remaining time to live in seconds. Returns -1 if the key
// has no expiry, -2 if the key does not exist.
func (c *Client) TTL(ctx context.Context, key string) (int64, error) {
	resp, err := c.rpc.Ttl(c.ctx(ctx), &pb.TtlRequest{Key: key})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// PTTL returns the remaining time to live in milliseconds. Returns -1 if the key
// has no expiry, -2 if the key does not exist.
func (c *Client) PTTL(ctx context.Context, key string) (int64, error) {
	resp, err := c.rpc.PTtl(c.ctx(ctx), &pb.PTtlRequest{Key: key})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// Expiretime returns the absolute unix expiry timestamp in seconds (-1 = no expiry, -2 = missing).
func (c *Client) Expiretime(ctx context.Context, key string) (int64, error) {
	resp, err := c.rpc.Expiretime(c.ctx(ctx), &pb.ExpiretimeRequest{Key: key})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// Pexpiretime returns the absolute unix expiry timestamp in milliseconds (-1 = no expiry, -2 = missing).
func (c *Client) Pexpiretime(ctx context.Context, key string) (int64, error) {
	resp, err := c.rpc.Pexpiretime(c.ctx(ctx), &pb.PexpiretimeRequest{Key: key})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// Expireat sets the expiry at an absolute unix timestamp (seconds). Returns true if set.
func (c *Client) Expireat(ctx context.Context, key string, timestamp uint64) (bool, error) {
	resp, err := c.rpc.Expireat(c.ctx(ctx), &pb.ExpireatRequest{Key: key, Timestamp: timestamp})
	if err != nil {
		return false, wrapErr(err)
	}
	return resp.Value, nil
}

// Pexpireat sets the expiry at an absolute unix timestamp (milliseconds). Returns true if set.
func (c *Client) Pexpireat(ctx context.Context, key string, timestampMs uint64) (bool, error) {
	resp, err := c.rpc.Pexpireat(c.ctx(ctx), &pb.PexpireatRequest{Key: key, TimestampMs: timestampMs})
	if err != nil {
		return false, wrapErr(err)
	}
	return resp.Value, nil
}

// Type returns the type of the value stored at key ("string", "list", "set", "zset", "hash", or "none").
func (c *Client) Type(ctx context.Context, key string) (string, error) {
	resp, err := c.rpc.Type(c.ctx(ctx), &pb.TypeRequest{Key: key})
	if err != nil {
		return "", wrapErr(err)
	}
	return resp.TypeName, nil
}

// Keys returns all keys matching the glob pattern. Prefer Scan on large datasets.
func (c *Client) Keys(ctx context.Context, pattern string) ([]string, error) {
	resp, err := c.rpc.Keys(c.ctx(ctx), &pb.KeysRequest{Pattern: pattern})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Keys, nil
}

// Rename renames key to newKey.
func (c *Client) Rename(ctx context.Context, key, newKey string) error {
	_, err := c.rpc.Rename(c.ctx(ctx), &pb.RenameRequest{Key: key, NewKey: newKey})
	return wrapErr(err)
}

// Scan iterates over keys in the keyspace one page at a time; complete when Cursor == 0.
func (c *Client) Scan(ctx context.Context, cursor uint64, opts ...ScanOption) (*ScanPage, error) {
	cfg := applyScanOptions(opts)
	resp, err := c.rpc.Scan(c.ctx(ctx), &pb.ScanRequest{
		Cursor:  cursor,
		Count:   cfg.count,
		Pattern: cfg.pattern,
	})
	if err != nil {
		return nil, wrapErr(err)
	}
	return &ScanPage{Cursor: resp.Cursor, Keys: resp.Keys}, nil
}

// Copy copies the value stored at source to destination. Set replace to true to
// overwrite destination if it already exists.
func (c *Client) Copy(ctx context.Context, source, destination string, replace bool) (bool, error) {
	resp, err := c.rpc.Copy(c.ctx(ctx), &pb.CopyRequest{
		Source:      source,
		Destination: destination,
		Replace:     replace,
	})
	if err != nil {
		return false, wrapErr(err)
	}
	return resp.Value, nil
}

// RandomKey returns a random key from the database, or nil if the database is empty.
func (c *Client) RandomKey(ctx context.Context) (*string, error) {
	resp, err := c.rpc.RandomKey(c.ctx(ctx), &pb.RandomKeyRequest{})
	if err != nil {
		return nil, wrapErr(err)
	}
	if resp.Value == nil {
		return nil, nil
	}
	key := string(resp.Value)
	return &key, nil
}

// Touch updates the last-access time of the specified keys and returns how many exist.
func (c *Client) Touch(ctx context.Context, keys ...string) (int64, error) {
	resp, err := c.rpc.Touch(c.ctx(ctx), &pb.TouchRequest{Keys: keys})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}
