package ember

import (
	"context"

	pb "github.com/kacy/ember-go/proto/ember/v1"
)

// LPush prepends values to a list and returns the new length.
func (c *Client) LPush(ctx context.Context, key string, values ...[]byte) (int64, error) {
	resp, err := c.rpc.LPush(c.ctx(ctx), &pb.LPushRequest{Key: key, Values: values})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// RPush appends values to a list and returns the new length.
func (c *Client) RPush(ctx context.Context, key string, values ...[]byte) (int64, error) {
	resp, err := c.rpc.RPush(c.ctx(ctx), &pb.RPushRequest{Key: key, Values: values})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// LPop removes and returns the first element of a list, or nil if empty.
func (c *Client) LPop(ctx context.Context, key string) ([]byte, error) {
	resp, err := c.rpc.LPop(c.ctx(ctx), &pb.LPopRequest{Key: key})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Value, nil
}

// RPop removes and returns the last element of a list, or nil if empty.
func (c *Client) RPop(ctx context.Context, key string) ([]byte, error) {
	resp, err := c.rpc.RPop(c.ctx(ctx), &pb.RPopRequest{Key: key})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Value, nil
}

// LRange returns elements from a list in the given range.
func (c *Client) LRange(ctx context.Context, key string, start, stop int64) ([][]byte, error) {
	resp, err := c.rpc.LRange(c.ctx(ctx), &pb.LRangeRequest{Key: key, Start: start, Stop: stop})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Values, nil
}

// LLen returns the length of a list.
func (c *Client) LLen(ctx context.Context, key string) (int64, error) {
	resp, err := c.rpc.LLen(c.ctx(ctx), &pb.LLenRequest{Key: key})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// LIndex returns the element at index in the list at key, or nil if out of range.
func (c *Client) LIndex(ctx context.Context, key string, index int64) ([]byte, error) {
	resp, err := c.rpc.LIndex(c.ctx(ctx), &pb.LIndexRequest{Key: key, Index: index})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Value, nil
}

// LSet sets the list element at index to value.
func (c *Client) LSet(ctx context.Context, key string, index int64, value []byte) error {
	_, err := c.rpc.LSet(c.ctx(ctx), &pb.LSetRequest{Key: key, Index: index, Value: value})
	return wrapErr(err)
}

// LTrim trims the list at key so that it contains only elements in [start, stop].
func (c *Client) LTrim(ctx context.Context, key string, start, stop int64) error {
	_, err := c.rpc.LTrim(c.ctx(ctx), &pb.LTrimRequest{Key: key, Start: start, Stop: stop})
	return wrapErr(err)
}

// LInsert inserts value before (before=true) or after (before=false) the first
// occurrence of pivot. Returns the new list length, or -1 if pivot is not found.
func (c *Client) LInsert(ctx context.Context, key string, before bool, pivot, value []byte) (int64, error) {
	resp, err := c.rpc.LInsert(c.ctx(ctx), &pb.LInsertRequest{
		Key:    key,
		Before: before,
		Pivot:  pivot,
		Value:  value,
	})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// LRem removes occurrences of value from the list at key (count > 0 from head,
// count < 0 from tail, 0 removes all). Returns the number of elements removed.
func (c *Client) LRem(ctx context.Context, key string, count int64, value []byte) (int64, error) {
	resp, err := c.rpc.LRem(c.ctx(ctx), &pb.LRemRequest{
		Key:   key,
		Count: count,
		Value: value,
	})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// LPos returns the index of the first matching element in the list at key, or nil if not found.
func (c *Client) LPos(ctx context.Context, key string, value []byte, count *uint32) (*int64, error) {
	resp, err := c.rpc.LPos(c.ctx(ctx), &pb.LPosRequest{
		Key:   key,
		Value: value,
		Count: count,
	})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Value, nil
}

// LMove atomically pops an element from source (head if srcLeft, tail otherwise)
// and pushes it to destination (head if dstLeft, tail otherwise).
func (c *Client) LMove(ctx context.Context, source, destination string, srcLeft, dstLeft bool) ([]byte, error) {
	resp, err := c.rpc.LMove(c.ctx(ctx), &pb.LMoveRequest{
		Source:      source,
		Destination: destination,
		SrcLeft:     srcLeft,
		DstLeft:     dstLeft,
	})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Value, nil
}

// LmpopResult is the result of an LMPOP command.
type LmpopResult struct {
	Key      string
	Elements [][]byte
}

// Lmpop pops elements from the first non-empty list. left=true for LEFT, false for RIGHT.
// Returns nil if all lists are empty.
func (c *Client) Lmpop(ctx context.Context, left bool, count uint32, keys ...string) (*LmpopResult, error) {
	resp, err := c.rpc.Lmpop(c.ctx(ctx), &pb.LmpopRequest{
		Keys:  keys,
		Left:  left,
		Count: count,
	})
	if err != nil {
		return nil, wrapErr(err)
	}
	if !resp.Found {
		return nil, nil
	}
	return &LmpopResult{Key: resp.Key, Elements: resp.Elements}, nil
}
