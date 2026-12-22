// Package ember provides a Go client for the ember cache server over gRPC.
//
// The client wraps the generated gRPC stubs with an idiomatic Go API,
// handling connection management and type conversions.
package ember

import (
	"context"
	"crypto/tls"
	"fmt"
	"strconv"

	pb "github.com/kacy/ember-go/proto/ember/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// Client is a gRPC client for ember.
type Client struct {
	conn *grpc.ClientConn
	rpc  pb.EmberCacheClient
	opts clientOptions
}

type clientOptions struct {
	username string
	password string
	tls      *tls.Config
}

// Option configures the client.
type Option func(*clientOptions)

// WithPassword sets the authentication password.
func WithPassword(password string) Option {
	return func(o *clientOptions) {
		o.password = password
	}
}

// WithUsername sets the ACL user to authenticate as. Without it the
// password is checked against the default user.
func WithUsername(username string) Option {
	return func(o *clientOptions) {
		o.username = username
	}
}

// WithTLS connects over TLS with the given configuration. A server with
// tls-port set serves gRPC over TLS only. A nil RootCAs uses the system's
// certificate authorities.
func WithTLS(cfg *tls.Config) Option {
	return func(o *clientOptions) {
		o.tls = cfg
	}
}

// Dial connects to an ember server at the given address.
func Dial(addr string, opts ...Option) (*Client, error) {
	var o clientOptions
	for _, opt := range opts {
		opt(&o)
	}

	creds := insecure.NewCredentials()
	if o.tls != nil {
		creds = credentials.NewTLS(o.tls)
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, fmt.Errorf("ember: dial %s: %w", addr, err)
	}

	return &Client{
		conn: conn,
		rpc:  pb.NewEmberCacheClient(conn),
		opts: o,
	}, nil
}

// Close releases the underlying gRPC connection.
func (c *Client) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

// ctx adds auth metadata if a password is configured.
func (c *Client) ctx(parent context.Context) context.Context {
	if c.opts.password == "" {
		return parent
	}
	if c.opts.username != "" {
		return metadata.AppendToOutgoingContext(parent, "username", c.opts.username, "authorization", c.opts.password)
	}
	return metadata.AppendToOutgoingContext(parent, "authorization", c.opts.password)
}

// ScanOption configures SCAN, HSCAN, SSCAN, and ZSCAN requests.
type ScanOption func(*scanConfig)

type scanConfig struct {
	pattern *string
	count   uint32
}

// WithScanPattern filters scan results by a glob-style pattern.
func WithScanPattern(pattern string) ScanOption {
	return func(cfg *scanConfig) {
		cfg.pattern = &pattern
	}
}

// WithScanCount sets the page-size hint for a scan call.
func WithScanCount(count uint32) ScanOption {
	return func(cfg *scanConfig) {
		cfg.count = count
	}
}

func applyScanOptions(opts []ScanOption) scanConfig {
	var cfg scanConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}

func pbKeyValues(pairs map[string][]byte) []*pb.KeyValue {
	kvs := make([]*pb.KeyValue, 0, len(pairs))
	for k, v := range pairs {
		kvs = append(kvs, &pb.KeyValue{Key: k, Value: v})
	}
	return kvs
}

func pbFieldValues(fields map[string][]byte) []*pb.FieldValue {
	fvs := make([]*pb.FieldValue, 0, len(fields))
	for f, v := range fields {
		fvs = append(fvs, &pb.FieldValue{Field: f, Value: v})
	}
	return fvs
}

func fieldValuesMap(fields []*pb.FieldValue) map[string][]byte {
	result := make(map[string][]byte, len(fields))
	for _, fv := range fields {
		result[fv.Field] = fv.Value
	}
	return result
}

func optValuesSlice(values []*pb.OptionalValue) [][]byte {
	result := make([][]byte, len(values))
	for i, v := range values {
		result[i] = v.Value
	}
	return result
}

func bytesToStrings(values [][]byte) []string {
	result := make([]string, len(values))
	for i, v := range values {
		result[i] = string(v)
	}
	return result
}

func scoreMembersToPB(members []ScoreMember) []*pb.ScoreMember {
	pbMembers := make([]*pb.ScoreMember, len(members))
	for i, m := range members {
		pbMembers[i] = &pb.ScoreMember{Score: m.Score, Member: m.Member}
	}
	return pbMembers
}

func scoreMembersFromPB(members []*pb.ScoreMember) []ScoreMember {
	result := make([]ScoreMember, len(members))
	for i, m := range members {
		result[i] = ScoreMember{Member: m.Member, Score: m.Score}
	}
	return result
}

func parseFloat(prefix, raw string) (float64, error) {
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: parse float %q: %w", prefix, raw, err)
	}
	return v, nil
}

func callRPC[Req, Resp any](
	c *Client,
	ctx context.Context,
	fn func(context.Context, *Req, ...grpc.CallOption) (*Resp, error),
	req *Req,
) (*Resp, error) {
	resp, err := fn(c.ctx(ctx), req)
	if err != nil {
		return nil, wrapErr(err)
	}
	return resp, nil
}

func callInt[Req any](c *Client, ctx context.Context, fn func(context.Context, *Req, ...grpc.CallOption) (*pb.IntResponse, error), req *Req) (int64, error) {
	resp, err := callRPC(c, ctx, fn, req)
	if err != nil {
		return 0, err
	}
	return resp.Value, nil
}

func callBool[Req any](c *Client, ctx context.Context, fn func(context.Context, *Req, ...grpc.CallOption) (*pb.BoolResponse, error), req *Req) (bool, error) {
	resp, err := callRPC(c, ctx, fn, req)
	if err != nil {
		return false, err
	}
	return resp.Value, nil
}

func callBytes[Req any](c *Client, ctx context.Context, fn func(context.Context, *Req, ...grpc.CallOption) (*pb.GetResponse, error), req *Req) ([]byte, error) {
	resp, err := callRPC(c, ctx, fn, req)
	if err != nil {
		return nil, err
	}
	return resp.Value, nil
}

func callArray[Req any](c *Client, ctx context.Context, fn func(context.Context, *Req, ...grpc.CallOption) (*pb.ArrayResponse, error), req *Req) ([][]byte, error) {
	resp, err := callRPC(c, ctx, fn, req)
	if err != nil {
		return nil, err
	}
	return resp.Values, nil
}

func callKeys[Req any](c *Client, ctx context.Context, fn func(context.Context, *Req, ...grpc.CallOption) (*pb.KeysResponse, error), req *Req) ([]string, error) {
	resp, err := callRPC(c, ctx, fn, req)
	if err != nil {
		return nil, err
	}
	return resp.Keys, nil
}

func callStatus[Req any](c *Client, ctx context.Context, fn func(context.Context, *Req, ...grpc.CallOption) (*pb.StatusResponse, error), req *Req) error {
	_, err := callRPC(c, ctx, fn, req)
	return err
}

func callStatusString[Req any](c *Client, ctx context.Context, fn func(context.Context, *Req, ...grpc.CallOption) (*pb.StatusResponse, error), req *Req) (string, error) {
	resp, err := callRPC(c, ctx, fn, req)
	if err != nil {
		return "", err
	}
	return resp.Status, nil
}

func callOptInt[Req any](c *Client, ctx context.Context, fn func(context.Context, *Req, ...grpc.CallOption) (*pb.OptionalIntResponse, error), req *Req) (*int64, error) {
	resp, err := callRPC(c, ctx, fn, req)
	if err != nil {
		return nil, err
	}
	return resp.Value, nil
}

func callFloat[Req any](c *Client, ctx context.Context, fn func(context.Context, *Req, ...grpc.CallOption) (*pb.FloatResponse, error), req *Req) (float64, error) {
	resp, err := callRPC(c, ctx, fn, req)
	if err != nil {
		return 0, err
	}
	return parseFloat("ember", resp.Value)
}
