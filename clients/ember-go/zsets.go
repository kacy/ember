package ember

import (
	"context"

	pb "github.com/kacy/ember-go/proto/ember/v1"
	"google.golang.org/grpc"
)

// ScoreMember is a member with its score for sorted set operations.
type ScoreMember struct {
	Member string
	Score  float64
}

// ScoreMemberResult is an alias for ScoreMember kept for backwards compatibility.
type ScoreMemberResult = ScoreMember

// ZScanPage is a single page of results from ZSCAN.
type ZScanPage struct {
	Cursor  uint64
	Members []ScoreMember
}

// ZAddOption configures flags for ZAddWithOptions.
type ZAddOption func(*pb.ZAddRequest)

// WithZAddNX only adds new elements and does not update existing scores.
func WithZAddNX() ZAddOption {
	return func(r *pb.ZAddRequest) { r.Nx = true }
}

// WithZAddXX only updates existing elements and does not add new ones.
func WithZAddXX() ZAddOption {
	return func(r *pb.ZAddRequest) { r.Xx = true }
}

// WithZAddGT only updates existing elements when the new score is greater.
func WithZAddGT() ZAddOption {
	return func(r *pb.ZAddRequest) { r.Gt = true }
}

// WithZAddLT only updates existing elements when the new score is less.
func WithZAddLT() ZAddOption {
	return func(r *pb.ZAddRequest) { r.Lt = true }
}

// WithZAddCH returns the count of changed elements (added + updated) instead of added only.
func WithZAddCH() ZAddOption {
	return func(r *pb.ZAddRequest) { r.Ch = true }
}

func callZRange[Req any](c *Client, ctx context.Context, fn func(context.Context, *Req, ...grpc.CallOption) (*pb.ZRangeResponse, error), req *Req) ([]ScoreMember, error) {
	resp, err := callRPC(c, ctx, fn, req)
	if err != nil {
		return nil, err
	}
	return scoreMembersFromPB(resp.Members), nil
}

// ZAdd adds members to a sorted set. Returns the number added.
func (c *Client) ZAdd(ctx context.Context, key string, members ...ScoreMember) (int64, error) {
	return c.ZAddWithOptions(ctx, key, members)
}

// ZAddWithOptions adds members to a sorted set with optional NX/XX/GT/LT/CH flags.
func (c *Client) ZAddWithOptions(ctx context.Context, key string, members []ScoreMember, opts ...ZAddOption) (int64, error) {
	req := &pb.ZAddRequest{
		Key:     key,
		Members: scoreMembersToPB(members),
	}
	for _, opt := range opts {
		opt(req)
	}
	return callInt(c, ctx, c.rpc.ZAdd, req)
}

// ZRem removes members from a sorted set. Returns the number removed.
func (c *Client) ZRem(ctx context.Context, key string, members ...string) (int64, error) {
	return callInt(c, ctx, c.rpc.ZRem, &pb.ZRemRequest{Key: key, Members: members})
}

// ZScore returns the score of member in the sorted set at key, or nil if absent.
func (c *Client) ZScore(ctx context.Context, key, member string) (*float64, error) {
	resp, err := callRPC(c, ctx, c.rpc.ZScore, &pb.ZScoreRequest{Key: key, Member: member})
	if err != nil {
		return nil, err
	}
	return resp.Value, nil
}

// ZRank returns the 0-based ascending rank of member in the sorted set, or nil if absent.
func (c *Client) ZRank(ctx context.Context, key, member string) (*int64, error) {
	return callOptInt(c, ctx, c.rpc.ZRank, &pb.ZRankRequest{Key: key, Member: member})
}

// ZRevRank returns the 0-based descending rank of member in the sorted set, or nil if absent.
func (c *Client) ZRevRank(ctx context.Context, key, member string) (*int64, error) {
	return callOptInt(c, ctx, c.rpc.ZRevRank, &pb.ZRevRankRequest{Key: key, Member: member})
}

// ZCard returns the number of members in a sorted set.
func (c *Client) ZCard(ctx context.Context, key string) (int64, error) {
	return callInt(c, ctx, c.rpc.ZCard, &pb.ZCardRequest{Key: key})
}

// ZRange returns members in a sorted set within the given rank range in ascending order.
func (c *Client) ZRange(ctx context.Context, key string, start, stop int64, withScores bool) ([]ScoreMember, error) {
	return callZRange(c, ctx, c.rpc.ZRange, &pb.ZRangeRequest{
		Key:        key,
		Start:      start,
		Stop:       stop,
		WithScores: withScores,
	})
}

// ZRevRange returns members in a sorted set within the given rank range in descending order.
func (c *Client) ZRevRange(ctx context.Context, key string, start, stop int64, withScores bool) ([]ScoreMember, error) {
	return callZRange(c, ctx, c.rpc.ZRevRange, &pb.ZRevRangeRequest{
		Key:        key,
		Start:      start,
		Stop:       stop,
		WithScores: withScores,
	})
}

// ZCount counts members with scores between min and max (supports "-inf", "+inf", "(5").
func (c *Client) ZCount(ctx context.Context, key, min, max string) (int64, error) {
	return callInt(c, ctx, c.rpc.ZCount, &pb.ZCountRequest{Key: key, Min: min, Max: max})
}

// ZIncrBy increments the score of member in the sorted set by delta and returns the new score.
func (c *Client) ZIncrBy(ctx context.Context, key string, delta float64, member string) (float64, error) {
	return callFloat(c, ctx, c.rpc.ZIncrBy, &pb.ZIncrByRequest{
		Key:    key,
		Delta:  delta,
		Member: member,
	})
}

// ZRangeByScoreOption configures ZRangeByScore and ZRevRangeByScore requests.
type ZRangeByScoreOption func(*zRangeByScoreConfig)

type zRangeByScoreConfig struct {
	offset     *int64
	count      *int64
	withScores bool
}

// WithZScoreOffset sets the pagination offset for score-range queries.
func WithZScoreOffset(offset int64) ZRangeByScoreOption {
	return func(cfg *zRangeByScoreConfig) {
		cfg.offset = &offset
	}
}

// WithZScoreCount sets the maximum number of items returned by score-range queries.
func WithZScoreCount(count int64) ZRangeByScoreOption {
	return func(cfg *zRangeByScoreConfig) {
		cfg.count = &count
	}
}

// WithZScores includes scores in the returned ScoreMember slice.
func WithZScores() ZRangeByScoreOption {
	return func(cfg *zRangeByScoreConfig) {
		cfg.withScores = true
	}
}

func applyZRangeByScoreOptions(opts []ZRangeByScoreOption) zRangeByScoreConfig {
	var cfg zRangeByScoreConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}

// ZRangeByScore returns members with scores in [min, max] in ascending order.
func (c *Client) ZRangeByScore(ctx context.Context, key, min, max string, opts ...ZRangeByScoreOption) ([]ScoreMember, error) {
	cfg := applyZRangeByScoreOptions(opts)
	return callZRange(c, ctx, c.rpc.ZRangeByScore, &pb.ZRangeByScoreRequest{
		Key:        key,
		Min:        min,
		Max:        max,
		Offset:     cfg.offset,
		Count:      cfg.count,
		WithScores: cfg.withScores,
	})
}

// ZRevRangeByScore returns members with scores in [min, max] in descending order (max before min).
func (c *Client) ZRevRangeByScore(ctx context.Context, key, max, min string, opts ...ZRangeByScoreOption) ([]ScoreMember, error) {
	cfg := applyZRangeByScoreOptions(opts)
	return callZRange(c, ctx, c.rpc.ZRevRangeByScore, &pb.ZRevRangeByScoreRequest{
		Key:        key,
		Max:        max,
		Min:        min,
		Offset:     cfg.offset,
		Count:      cfg.count,
		WithScores: cfg.withScores,
	})
}

// ZPopMin removes and returns up to count members with the lowest scores.
func (c *Client) ZPopMin(ctx context.Context, key string, count uint32) ([]ScoreMember, error) {
	return callZRange(c, ctx, c.rpc.ZPopMin, &pb.ZPopMinRequest{Key: key, Count: count})
}

// ZPopMax removes and returns up to count members with the highest scores.
func (c *Client) ZPopMax(ctx context.Context, key string, count uint32) ([]ScoreMember, error) {
	return callZRange(c, ctx, c.rpc.ZPopMax, &pb.ZPopMaxRequest{Key: key, Count: count})
}

// ZDiff returns members in the first sorted set not present in any subsequent set.
func (c *Client) ZDiff(ctx context.Context, withScores bool, keys ...string) ([]ScoreMember, error) {
	return callZRange(c, ctx, c.rpc.ZDiff, &pb.ZDiffRequest{Keys: keys, WithScores: withScores})
}

// ZInter returns the intersection of the given sorted sets.
func (c *Client) ZInter(ctx context.Context, withScores bool, keys ...string) ([]ScoreMember, error) {
	return callZRange(c, ctx, c.rpc.ZInter, &pb.ZInterRequest{Keys: keys, WithScores: withScores})
}

// ZUnion returns the union of the given sorted sets.
func (c *Client) ZUnion(ctx context.Context, withScores bool, keys ...string) ([]ScoreMember, error) {
	return callZRange(c, ctx, c.rpc.ZUnion, &pb.ZUnionRequest{Keys: keys, WithScores: withScores})
}

// ZScan iterates over members of a sorted set; complete when Cursor == 0.
func (c *Client) ZScan(ctx context.Context, key string, cursor uint64, opts ...ScanOption) (*ZScanPage, error) {
	cfg := applyScanOptions(opts)
	resp, err := callRPC(c, ctx, c.rpc.ZScan, &pb.ZScanRequest{
		Key:     key,
		Cursor:  cursor,
		Pattern: cfg.pattern,
		Count:   cfg.count,
	})
	if err != nil {
		return nil, err
	}
	return &ZScanPage{Cursor: resp.Cursor, Members: scoreMembersFromPB(resp.Members)}, nil
}

// ZmpopResult is the result of a ZMPOP command.
type ZmpopResult struct {
	Key     string
	Members []ScoreMember
}

// Zmpop pops elements from the first non-empty sorted set. min=true for MIN, false for MAX.
// Returns nil if all sorted sets are empty.
func (c *Client) Zmpop(ctx context.Context, min bool, count uint32, keys ...string) (*ZmpopResult, error) {
	resp, err := callRPC(c, ctx, c.rpc.Zmpop, &pb.ZmpopRequest{
		Keys:  keys,
		Min:   min,
		Count: count,
	})
	if err != nil || !resp.Found {
		return nil, err
	}
	return &ZmpopResult{Key: resp.Key, Members: scoreMembersFromPB(resp.Members)}, nil
}

// Zrandmember returns random members from the sorted set at key.
// count=nil returns a single member; positive = distinct members, negative = allow repeats.
func (c *Client) Zrandmember(ctx context.Context, key string, count *int32, withScores bool) ([][]byte, error) {
	req := &pb.ZrandmemberRequest{Key: key, WithScores: withScores}
	if count != nil {
		req.HasCount = true
		req.Count = *count
	}
	return callArray(c, ctx, c.rpc.Zrandmember, req)
}
