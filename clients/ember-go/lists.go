package ember

import (
	"context"

	pb "github.com/kacy/ember-go/proto/ember/v1"
)

// LPush prepends values to a list and returns the new length.
func (c *Client) LPush(ctx context.Context, key string, values ...[]byte) (int64, error) {
	return callInt(c, ctx, c.rpc.LPush, &pb.LPushRequest{Key: key, Values: values})
}

// RPush appends values to a list and returns the new length.
func (c *Client) RPush(ctx context.Context, key string, values ...[]byte) (int64, error) {
	return callInt(c, ctx, c.rpc.RPush, &pb.RPushRequest{Key: key, Values: values})
}

// LPop removes and returns the first element of a list, or nil if empty.
func (c *Client) LPop(ctx context.Context, key string) ([]byte, error) {
	return callBytes(c, ctx, c.rpc.LPop, &pb.LPopRequest{Key: key})
}

// RPop removes and returns the last element of a list, or nil if empty.
func (c *Client) RPop(ctx context.Context, key string) ([]byte, error) {
	return callBytes(c, ctx, c.rpc.RPop, &pb.RPopRequest{Key: key})
}

// LRange returns elements from a list in the given range.
func (c *Client) LRange(ctx context.Context, key string, start, stop int64) ([][]byte, error) {
	return callArray(c, ctx, c.rpc.LRange, &pb.LRangeRequest{Key: key, Start: start, Stop: stop})
}

// LLen returns the length of a list.
func (c *Client) LLen(ctx context.Context, key string) (int64, error) {
	return callInt(c, ctx, c.rpc.LLen, &pb.LLenRequest{Key: key})
}

// LIndex returns the element at index in the list at key, or nil if out of range.
func (c *Client) LIndex(ctx context.Context, key string, index int64) ([]byte, error) {
	return callBytes(c, ctx, c.rpc.LIndex, &pb.LIndexRequest{Key: key, Index: index})
}

// LSet sets the list element at index to value.
func (c *Client) LSet(ctx context.Context, key string, index int64, value []byte) error {
	return callStatus(c, ctx, c.rpc.LSet, &pb.LSetRequest{Key: key, Index: index, Value: value})
}

// LTrim trims the list at key so that it contains only elements in [start, stop].
func (c *Client) LTrim(ctx context.Context, key string, start, stop int64) error {
	return callStatus(c, ctx, c.rpc.LTrim, &pb.LTrimRequest{Key: key, Start: start, Stop: stop})
}

// LInsert inserts value before (before=true) or after (before=false) the first
// occurrence of pivot. Returns the new list length, or -1 if pivot is not found.
func (c *Client) LInsert(ctx context.Context, key string, before bool, pivot, value []byte) (int64, error) {
	return callInt(c, ctx, c.rpc.LInsert, &pb.LInsertRequest{
		Key:    key,
		Before: before,
		Pivot:  pivot,
		Value:  value,
	})
}

// LRem removes occurrences of value from the list at key (count > 0 from head,
// count < 0 from tail, 0 removes all). Returns the number of elements removed.
func (c *Client) LRem(ctx context.Context, key string, count int64, value []byte) (int64, error) {
	return callInt(c, ctx, c.rpc.LRem, &pb.LRemRequest{
		Key:   key,
		Count: count,
		Value: value,
	})
}

// LPos returns the index of the first matching element in the list at key, or nil if not found.
func (c *Client) LPos(ctx context.Context, key string, value []byte, count *uint32) (*int64, error) {
	return callOptInt(c, ctx, c.rpc.LPos, &pb.LPosRequest{
		Key:   key,
		Value: value,
		Count: count,
	})
}

// LMove atomically pops an element from source (head if srcLeft, tail otherwise)
// and pushes it to destination (head if dstLeft, tail otherwise).
func (c *Client) LMove(ctx context.Context, source, destination string, srcLeft, dstLeft bool) ([]byte, error) {
	return callBytes(c, ctx, c.rpc.LMove, &pb.LMoveRequest{
		Source:      source,
		Destination: destination,
		SrcLeft:     srcLeft,
		DstLeft:     dstLeft,
	})
}

// LmpopResult is the result of an LMPOP command.
type LmpopResult struct {
	Key      string
	Elements [][]byte
}

// Lmpop pops elements from the first non-empty list. left=true for LEFT, false for RIGHT.
// Returns nil if all lists are empty.
func (c *Client) Lmpop(ctx context.Context, left bool, count uint32, keys ...string) (*LmpopResult, error) {
	resp, err := callRPC(c, ctx, c.rpc.Lmpop, &pb.LmpopRequest{
		Keys:  keys,
		Left:  left,
		Count: count,
	})
	if err != nil || !resp.Found {
		return nil, err
	}
	return &LmpopResult{Key: resp.Key, Elements: resp.Elements}, nil
}
