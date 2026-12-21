package ember

import (
	"context"

	pb "github.com/kacy/ember-go/proto/ember/v1"
)

// HScanPage is a single page of results from HSCAN.
type HScanPage struct {
	Cursor uint64
	Fields map[string][]byte
}

// HSet sets fields in a hash. Returns the number of new fields added.
func (c *Client) HSet(ctx context.Context, key string, fields map[string][]byte) (int64, error) {
	resp, err := c.rpc.HSet(c.ctx(ctx), &pb.HSetRequest{
		Key:    key,
		Fields: pbFieldValues(fields),
	})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// HGet returns the value for a field in a hash, or nil if it doesn't exist.
func (c *Client) HGet(ctx context.Context, key, field string) ([]byte, error) {
	resp, err := c.rpc.HGet(c.ctx(ctx), &pb.HGetRequest{Key: key, Field: field})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Value, nil
}

// HGetAll returns all fields and values in a hash.
func (c *Client) HGetAll(ctx context.Context, key string) (map[string][]byte, error) {
	resp, err := c.rpc.HGetAll(c.ctx(ctx), &pb.HGetAllRequest{Key: key})
	if err != nil {
		return nil, wrapErr(err)
	}
	return fieldValuesMap(resp.Fields), nil
}

// HDel removes fields from a hash. Returns the number of fields removed.
func (c *Client) HDel(ctx context.Context, key string, fields ...string) (int64, error) {
	resp, err := c.rpc.HDel(c.ctx(ctx), &pb.HDelRequest{Key: key, Fields: fields})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// HExists returns true if field exists in the hash at key.
func (c *Client) HExists(ctx context.Context, key, field string) (bool, error) {
	resp, err := c.rpc.HExists(c.ctx(ctx), &pb.HExistsRequest{Key: key, Field: field})
	if err != nil {
		return false, wrapErr(err)
	}
	return resp.Value, nil
}

// HLen returns the number of fields in the hash at key.
func (c *Client) HLen(ctx context.Context, key string) (int64, error) {
	resp, err := c.rpc.HLen(c.ctx(ctx), &pb.HLenRequest{Key: key})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// HIncrBy increments the integer value of field in the hash at key by delta.
func (c *Client) HIncrBy(ctx context.Context, key, field string, delta int64) (int64, error) {
	resp, err := c.rpc.HIncrBy(c.ctx(ctx), &pb.HIncrByRequest{
		Key:   key,
		Field: field,
		Delta: delta,
	})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// HKeys returns all field names in the hash at key.
func (c *Client) HKeys(ctx context.Context, key string) ([]string, error) {
	resp, err := c.rpc.HKeys(c.ctx(ctx), &pb.HKeysRequest{Key: key})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Keys, nil
}

// HVals returns all values in the hash at key.
func (c *Client) HVals(ctx context.Context, key string) ([][]byte, error) {
	resp, err := c.rpc.HVals(c.ctx(ctx), &pb.HValsRequest{Key: key})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Values, nil
}

// HMGet returns the values for the specified fields in the hash at key.
// Missing fields have nil entries.
func (c *Client) HMGet(ctx context.Context, key string, fields ...string) ([][]byte, error) {
	resp, err := c.rpc.HMGet(c.ctx(ctx), &pb.HMGetRequest{Key: key, Fields: fields})
	if err != nil {
		return nil, wrapErr(err)
	}
	return optValuesSlice(resp.Values), nil
}

// HScan iterates over fields of a hash; complete when Cursor == 0.
func (c *Client) HScan(ctx context.Context, key string, cursor uint64, opts ...ScanOption) (*HScanPage, error) {
	cfg := applyScanOptions(opts)
	resp, err := c.rpc.HScan(c.ctx(ctx), &pb.HScanRequest{
		Key:     key,
		Cursor:  cursor,
		Pattern: cfg.pattern,
		Count:   cfg.count,
	})
	if err != nil {
		return nil, wrapErr(err)
	}
	return &HScanPage{Cursor: resp.Cursor, Fields: fieldValuesMap(resp.Fields)}, nil
}

// Hrandfield returns random fields from the hash at key.
// count=nil returns a single field; positive = distinct fields, negative = allow repeats.
func (c *Client) Hrandfield(ctx context.Context, key string, count *int32, withValues bool) ([][]byte, error) {
	req := &pb.HrandfieldRequest{Key: key, WithValues: withValues}
	if count != nil {
		req.HasCount = true
		req.Count = *count
	}
	resp, err := c.rpc.Hrandfield(c.ctx(ctx), req)
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Values, nil
}
