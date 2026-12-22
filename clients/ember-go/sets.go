package ember

import (
	"context"

	pb "github.com/kacy/ember-go/proto/ember/v1"
)

// SScanPage is a single page of results from SSCAN.
type SScanPage struct {
	Cursor  uint64
	Members []string
}

// SAdd adds members to a set. Returns the number of new members added.
func (c *Client) SAdd(ctx context.Context, key string, members ...string) (int64, error) {
	return callInt(c, ctx, c.rpc.SAdd, &pb.SAddRequest{Key: key, Members: members})
}

// SRem removes members from a set. Returns the number of members removed.
func (c *Client) SRem(ctx context.Context, key string, members ...string) (int64, error) {
	return callInt(c, ctx, c.rpc.SRem, &pb.SRemRequest{Key: key, Members: members})
}

// SMembers returns all members of a set.
func (c *Client) SMembers(ctx context.Context, key string) ([]string, error) {
	return callKeys(c, ctx, c.rpc.SMembers, &pb.SMembersRequest{Key: key})
}

// SIsMember returns true if member belongs to the set at key.
func (c *Client) SIsMember(ctx context.Context, key, member string) (bool, error) {
	return callBool(c, ctx, c.rpc.SIsMember, &pb.SIsMemberRequest{Key: key, Member: member})
}

// SCard returns the number of members in a set.
func (c *Client) SCard(ctx context.Context, key string) (int64, error) {
	return callInt(c, ctx, c.rpc.SCard, &pb.SCardRequest{Key: key})
}

// SUnion returns the union of the given sets.
func (c *Client) SUnion(ctx context.Context, keys ...string) ([]string, error) {
	return callKeys(c, ctx, c.rpc.SUnion, &pb.SUnionRequest{Keys: keys})
}

// SInter returns the intersection of the given sets.
func (c *Client) SInter(ctx context.Context, keys ...string) ([]string, error) {
	return callKeys(c, ctx, c.rpc.SInter, &pb.SInterRequest{Keys: keys})
}

// SDiff returns members in the first set that are not in any subsequent set.
func (c *Client) SDiff(ctx context.Context, keys ...string) ([]string, error) {
	return callKeys(c, ctx, c.rpc.SDiff, &pb.SDiffRequest{Keys: keys})
}

// SUnionStore stores the union of keys at destination and returns the resulting set size.
func (c *Client) SUnionStore(ctx context.Context, destination string, keys ...string) (int64, error) {
	return callInt(c, ctx, c.rpc.SUnionStore, &pb.SUnionStoreRequest{
		Destination: destination,
		Keys:        keys,
	})
}

// SInterStore stores the intersection of keys at destination and returns the resulting set size.
func (c *Client) SInterStore(ctx context.Context, destination string, keys ...string) (int64, error) {
	return callInt(c, ctx, c.rpc.SInterStore, &pb.SInterStoreRequest{
		Destination: destination,
		Keys:        keys,
	})
}

// SDiffStore stores the difference of keys at destination and returns the resulting set size.
func (c *Client) SDiffStore(ctx context.Context, destination string, keys ...string) (int64, error) {
	return callInt(c, ctx, c.rpc.SDiffStore, &pb.SDiffStoreRequest{
		Destination: destination,
		Keys:        keys,
	})
}

// SRandMember returns count random members from the set at key.
// Positive count returns distinct members; negative count allows repeats.
func (c *Client) SRandMember(ctx context.Context, key string, count int32) ([]string, error) {
	values, err := callArray(c, ctx, c.rpc.SRandMember, &pb.SRandMemberRequest{Key: key, Count: count})
	if err != nil {
		return nil, err
	}
	return bytesToStrings(values), nil
}

// SPop removes and returns up to count random members from the set at key.
func (c *Client) SPop(ctx context.Context, key string, count uint32) ([]string, error) {
	values, err := callArray(c, ctx, c.rpc.SPop, &pb.SPopRequest{Key: key, Count: count})
	if err != nil {
		return nil, err
	}
	return bytesToStrings(values), nil
}

// SMisMember returns a boolean slice indicating whether each member is in the set at key.
func (c *Client) SMisMember(ctx context.Context, key string, members ...string) ([]bool, error) {
	resp, err := callRPC(c, ctx, c.rpc.SMisMember, &pb.SMisMemberRequest{Key: key, Members: members})
	if err != nil {
		return nil, err
	}
	return resp.Values, nil
}

// SScan iterates over members of a set; complete when Cursor == 0.
func (c *Client) SScan(ctx context.Context, key string, cursor uint64, opts ...ScanOption) (*SScanPage, error) {
	cfg := applyScanOptions(opts)
	resp, err := callRPC(c, ctx, c.rpc.SScan, &pb.SScanRequest{
		Key:     key,
		Cursor:  cursor,
		Pattern: cfg.pattern,
		Count:   cfg.count,
	})
	if err != nil {
		return nil, err
	}
	return &SScanPage{Cursor: resp.Cursor, Members: resp.Members}, nil
}

// Smove atomically moves member from source to destination. Returns true if moved.
func (c *Client) Smove(ctx context.Context, source, destination, member string) (bool, error) {
	return callBool(c, ctx, c.rpc.Smove, &pb.SmoveRequest{
		Source:      source,
		Destination: destination,
		Member:      member,
	})
}

// Sintercard returns the cardinality of the set intersection. limit=0 means no limit.
func (c *Client) Sintercard(ctx context.Context, limit uint64, keys ...string) (int64, error) {
	return callInt(c, ctx, c.rpc.Sintercard, &pb.SintercardRequest{Keys: keys, Limit: limit})
}
