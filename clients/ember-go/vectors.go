package ember

import (
	"context"

	pb "github.com/kacy/ember-go/proto/ember/v1"
)

// VSimResult holds a vector similarity search result.
type VSimResult struct {
	Element  string
	Distance float32
}

// VAddBatchEntry is a single element-vector pair for VAddBatch.
type VAddBatchEntry struct {
	Element string
	Vector  []float32
}

// VGetResult holds the result of VGet.
type VGetResult struct {
	Exists bool
	Vector []float32
}

// VInfoResult holds metadata for a vector set returned by VInfo.
type VInfoResult struct {
	Exists bool
	Info   map[string]string
}

// VAddOption configures a VADD or VADD_BATCH command.
type VAddOption func(*pb.VAddRequest)

// WithMetric sets the distance metric for the vector set.
func WithMetric(metric pb.VectorMetric) VAddOption {
	return func(r *pb.VAddRequest) {
		r.Metric = metric
	}
}

// WithQuantization sets the vector storage quantization mode.
func WithQuantization(q pb.VectorQuantization) VAddOption {
	return func(r *pb.VAddRequest) {
		r.Quantization = q
	}
}

// WithConnectivity sets the HNSW M parameter.
func WithConnectivity(m uint32) VAddOption {
	return func(r *pb.VAddRequest) {
		r.Connectivity = &m
	}
}

// WithEfConstruction sets the HNSW ef_construction parameter.
func WithEfConstruction(ef uint32) VAddOption {
	return func(r *pb.VAddRequest) {
		r.EfConstruction = &ef
	}
}

func buildVAddRequest(key, element string, vector []float32, opts []VAddOption) *pb.VAddRequest {
	req := &pb.VAddRequest{
		Key:     key,
		Element: element,
		Vector:  vector,
	}
	for _, opt := range opts {
		opt(req)
	}
	return req
}

func buildVSimRequest(key string, query []float32, count uint32, opts []VSimOption) *pb.VSimRequest {
	req := &pb.VSimRequest{
		Key:   key,
		Query: query,
		Count: count,
	}
	for _, opt := range opts {
		opt(req)
	}
	return req
}

func vSimResultsFromPB(items []*pb.VSimResult) []VSimResult {
	results := make([]VSimResult, len(items))
	for i, r := range items {
		results[i] = VSimResult{Element: r.Element, Distance: r.Distance}
	}
	return results
}

// VAdd adds a vector to a vector set. The vector is passed as raw float32
// values with no string parsing overhead.
func (c *Client) VAdd(ctx context.Context, key, element string, vector []float32, opts ...VAddOption) (bool, error) {
	return callBool(c, ctx, c.rpc.VAdd, buildVAddRequest(key, element, vector, opts))
}

// VAddBatch adds multiple vectors to a vector set in a single RPC.
// Returns the number of newly added elements.
func (c *Client) VAddBatch(ctx context.Context, key string, entries []VAddBatchEntry, opts ...VAddOption) (int64, error) {
	var cfg pb.VAddRequest
	for _, opt := range opts {
		opt(&cfg)
	}
	pbEntries := make([]*pb.VAddBatchEntry, len(entries))
	for i, e := range entries {
		pbEntries[i] = &pb.VAddBatchEntry{Element: e.Element, Vector: e.Vector}
	}
	return callInt(c, ctx, c.rpc.VAddBatch, &pb.VAddBatchRequest{
		Key:            key,
		Entries:        pbEntries,
		Metric:         cfg.Metric,
		Quantization:   cfg.Quantization,
		Connectivity:   cfg.Connectivity,
		EfConstruction: cfg.EfConstruction,
	})
}

// VSimOption configures a VSIM command.
type VSimOption func(*pb.VSimRequest)

// WithEfSearch sets the ef_search parameter for the query.
func WithEfSearch(ef uint32) VSimOption {
	return func(r *pb.VSimRequest) {
		r.EfSearch = &ef
	}
}

// VSim searches for the nearest neighbors to a query vector.
func (c *Client) VSim(ctx context.Context, key string, query []float32, count uint32, opts ...VSimOption) ([]VSimResult, error) {
	resp, err := callRPC(c, ctx, c.rpc.VSim, buildVSimRequest(key, query, count, opts))
	if err != nil {
		return nil, err
	}
	return vSimResultsFromPB(resp.Results), nil
}

// VRem removes an element from a vector set. Returns true if removed.
func (c *Client) VRem(ctx context.Context, key, element string) (bool, error) {
	return callBool(c, ctx, c.rpc.VRem, &pb.VRemRequest{Key: key, Element: element})
}

// VGet returns the stored vector for element in a vector set.
func (c *Client) VGet(ctx context.Context, key, element string) (*VGetResult, error) {
	resp, err := callRPC(c, ctx, c.rpc.VGet, &pb.VGetRequest{Key: key, Element: element})
	if err != nil {
		return nil, err
	}
	exists := resp.Exists != nil && *resp.Exists
	return &VGetResult{Exists: exists, Vector: resp.Vector}, nil
}

// VCard returns the number of elements in a vector set.
func (c *Client) VCard(ctx context.Context, key string) (int64, error) {
	return callInt(c, ctx, c.rpc.VCard, &pb.VCardRequest{Key: key})
}

// VDim returns the dimensionality of vectors in the vector set.
func (c *Client) VDim(ctx context.Context, key string) (int64, error) {
	return callInt(c, ctx, c.rpc.VDim, &pb.VDimRequest{Key: key})
}

// VInfo returns metadata about a vector set.
func (c *Client) VInfo(ctx context.Context, key string) (*VInfoResult, error) {
	resp, err := callRPC(c, ctx, c.rpc.VInfo, &pb.VInfoRequest{Key: key})
	if err != nil {
		return nil, err
	}
	info := make(map[string]string, len(resp.Info))
	for _, fv := range resp.Info {
		info[fv.Field] = string(fv.Value)
	}
	return &VInfoResult{Exists: resp.Exists, Info: info}, nil
}
