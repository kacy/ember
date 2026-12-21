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
	resp, err := c.rpc.SAdd(c.ctx(ctx), &pb.SAddRequest{Key: key, Members: members})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// SRem removes members from a set. Returns the number of members removed.
func (c *Client) SRem(ctx context.Context, key string, members ...string) (int64, error) {
	resp, err := c.rpc.SRem(c.ctx(ctx), &pb.SRemRequest{Key: key, Members: members})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// SMembers returns all members of a set.
func (c *Client) SMembers(ctx context.Context, key string) ([]string, error) {
	resp, err := c.rpc.SMembers(c.ctx(ctx), &pb.SMembersRequest{Key: key})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Keys, nil
}

// SIsMember returns true if member belongs to the set at key.
func (c *Client) SIsMember(ctx context.Context, key, member string) (bool, error) {
	resp, err := c.rpc.SIsMember(c.ctx(ctx), &pb.SIsMemberRequest{Key: key, Member: member})
	if err != nil {
		return false, wrapErr(err)
	}
	return resp.Value, nil
}

// SCard returns the number of members in a set.
func (c *Client) SCard(ctx context.Context, key string) (int64, error) {
	resp, err := c.rpc.SCard(c.ctx(ctx), &pb.SCardRequest{Key: key})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// SUnion returns the union of the given sets.
func (c *Client) SUnion(ctx context.Context, keys ...string) ([]string, error) {
	resp, err := c.rpc.SUnion(c.ctx(ctx), &pb.SUnionRequest{Keys: keys})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Keys, nil
}

// SInter returns the intersection of the given sets.
func (c *Client) SInter(ctx context.Context, keys ...string) ([]string, error) {
	resp, err := c.rpc.SInter(c.ctx(ctx), &pb.SInterRequest{Keys: keys})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Keys, nil
}

// SDiff returns members in the first set that are not in any subsequent set.
func (c *Client) SDiff(ctx context.Context, keys ...string) ([]string, error) {
	resp, err := c.rpc.SDiff(c.ctx(ctx), &pb.SDiffRequest{Keys: keys})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Keys, nil
}

// SUnionStore stores the union of keys at destination and returns the resulting set size.
func (c *Client) SUnionStore(ctx context.Context, destination string, keys ...string) (int64, error) {
	resp, err := c.rpc.SUnionStore(c.ctx(ctx), &pb.SUnionStoreRequest{
		Destination: destination,
		Keys:        keys,
	})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// SInterStore stores the intersection of keys at destination and returns the resulting set size.
func (c *Client) SInterStore(ctx context.Context, destination string, keys ...string) (int64, error) {
	resp, err := c.rpc.SInterStore(c.ctx(ctx), &pb.SInterStoreRequest{
		Destination: destination,
		Keys:        keys,
	})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// SDiffStore stores the difference of keys at destination and returns the resulting set size.
func (c *Client) SDiffStore(ctx context.Context, destination string, keys ...string) (int64, error) {
	resp, err := c.rpc.SDiffStore(c.ctx(ctx), &pb.SDiffStoreRequest{
		Destination: destination,
		Keys:        keys,
	})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}

// SRandMember returns count random members from the set at key.
// Positive count returns distinct members; negative count allows repeats.
func (c *Client) SRandMember(ctx context.Context, key string, count int32) ([]string, error) {
	resp, err := c.rpc.SRandMember(c.ctx(ctx), &pb.SRandMemberRequest{Key: key, Count: count})
	if err != nil {
		return nil, wrapErr(err)
	}
	return bytesToStrings(resp.Values), nil
}

// SPop removes and returns up to count random members from the set at key.
func (c *Client) SPop(ctx context.Context, key string, count uint32) ([]string, error) {
	resp, err := c.rpc.SPop(c.ctx(ctx), &pb.SPopRequest{Key: key, Count: count})
	if err != nil {
		return nil, wrapErr(err)
	}
	return bytesToStrings(resp.Values), nil
}

// SMisMember returns a boolean slice indicating whether each member is in the set at key.
func (c *Client) SMisMember(ctx context.Context, key string, members ...string) ([]bool, error) {
	resp, err := c.rpc.SMisMember(c.ctx(ctx), &pb.SMisMemberRequest{Key: key, Members: members})
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp.Values, nil
}

// SScan iterates over members of a set; complete when Cursor == 0.
func (c *Client) SScan(ctx context.Context, key string, cursor uint64, opts ...ScanOption) (*SScanPage, error) {
	cfg := applyScanOptions(opts)
	resp, err := c.rpc.SScan(c.ctx(ctx), &pb.SScanRequest{
		Key:     key,
		Cursor:  cursor,
		Pattern: cfg.pattern,
		Count:   cfg.count,
	})
	if err != nil {
		return nil, wrapErr(err)
	}
	return &SScanPage{Cursor: resp.Cursor, Members: resp.Members}, nil
}

// Smove atomically moves member from source to destination. Returns true if moved.
func (c *Client) Smove(ctx context.Context, source, destination, member string) (bool, error) {
	resp, err := c.rpc.Smove(c.ctx(ctx), &pb.SmoveRequest{
		Source:      source,
		Destination: destination,
		Member:      member,
	})
	if err != nil {
		return false, wrapErr(err)
	}
	return resp.Value, nil
}

// Sintercard returns the cardinality of the set intersection. limit=0 means no limit.
func (c *Client) Sintercard(ctx context.Context, limit uint64, keys ...string) (int64, error) {
	resp, err := c.rpc.Sintercard(c.ctx(ctx), &pb.SintercardRequest{Keys: keys, Limit: limit})
	if err != nil {
		return 0, wrapErr(err)
	}
	return resp.Value, nil
}
