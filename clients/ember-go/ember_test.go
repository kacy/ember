package ember

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"testing"
	"time"

	pb "github.com/kacy/ember-go/proto/ember/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type mockEmberRPC struct {
	pb.EmberCacheClient

	getFn         func(context.Context, *pb.GetRequest, ...grpc.CallOption) (*pb.GetResponse, error)
	setFn         func(context.Context, *pb.SetRequest, ...grpc.CallOption) (*pb.SetResponse, error)
	hsetFn        func(context.Context, *pb.HSetRequest, ...grpc.CallOption) (*pb.IntResponse, error)
	hgetallFn     func(context.Context, *pb.HGetAllRequest, ...grpc.CallOption) (*pb.HashResponse, error)
	hrandfieldFn  func(context.Context, *pb.HrandfieldRequest, ...grpc.CallOption) (*pb.ArrayResponse, error)
	zaddFn        func(context.Context, *pb.ZAddRequest, ...grpc.CallOption) (*pb.IntResponse, error)
	zrangeFn      func(context.Context, *pb.ZRangeRequest, ...grpc.CallOption) (*pb.ZRangeResponse, error)
	zmpopFn       func(context.Context, *pb.ZmpopRequest, ...grpc.CallOption) (*pb.ZmpopResponse, error)
	zrandmemberFn func(context.Context, *pb.ZrandmemberRequest, ...grpc.CallOption) (*pb.ArrayResponse, error)
	lmpopFn       func(context.Context, *pb.LmpopRequest, ...grpc.CallOption) (*pb.LmpopResponse, error)
	bitcountFn    func(context.Context, *pb.BitcountRequest, ...grpc.CallOption) (*pb.IntResponse, error)
	vaddFn        func(context.Context, *pb.VAddRequest, ...grpc.CallOption) (*pb.BoolResponse, error)
	vsimFn        func(context.Context, *pb.VSimRequest, ...grpc.CallOption) (*pb.VSimResponse, error)
	subscribeFn   func(context.Context, *pb.SubscribeRequest, ...grpc.CallOption) (grpc.ServerStreamingClient[pb.SubscribeEvent], error)
	slowLogGetFn  func(context.Context, *pb.SlowLogGetRequest, ...grpc.CallOption) (*pb.SlowLogGetResponse, error)
	pubsubNumFn   func(context.Context, *pb.PubSubNumSubRequest, ...grpc.CallOption) (*pb.PubSubNumSubResponse, error)
}

func (m *mockEmberRPC) Get(ctx context.Context, in *pb.GetRequest, opts ...grpc.CallOption) (*pb.GetResponse, error) {
	return m.getFn(ctx, in, opts...)
}

func (m *mockEmberRPC) Set(ctx context.Context, in *pb.SetRequest, opts ...grpc.CallOption) (*pb.SetResponse, error) {
	return m.setFn(ctx, in, opts...)
}

func (m *mockEmberRPC) HSet(ctx context.Context, in *pb.HSetRequest, opts ...grpc.CallOption) (*pb.IntResponse, error) {
	return m.hsetFn(ctx, in, opts...)
}

func (m *mockEmberRPC) HGetAll(ctx context.Context, in *pb.HGetAllRequest, opts ...grpc.CallOption) (*pb.HashResponse, error) {
	return m.hgetallFn(ctx, in, opts...)
}

func (m *mockEmberRPC) Hrandfield(ctx context.Context, in *pb.HrandfieldRequest, opts ...grpc.CallOption) (*pb.ArrayResponse, error) {
	return m.hrandfieldFn(ctx, in, opts...)
}

func (m *mockEmberRPC) ZAdd(ctx context.Context, in *pb.ZAddRequest, opts ...grpc.CallOption) (*pb.IntResponse, error) {
	return m.zaddFn(ctx, in, opts...)
}

func (m *mockEmberRPC) ZRange(ctx context.Context, in *pb.ZRangeRequest, opts ...grpc.CallOption) (*pb.ZRangeResponse, error) {
	return m.zrangeFn(ctx, in, opts...)
}

func (m *mockEmberRPC) Zmpop(ctx context.Context, in *pb.ZmpopRequest, opts ...grpc.CallOption) (*pb.ZmpopResponse, error) {
	return m.zmpopFn(ctx, in, opts...)
}

func (m *mockEmberRPC) Zrandmember(ctx context.Context, in *pb.ZrandmemberRequest, opts ...grpc.CallOption) (*pb.ArrayResponse, error) {
	return m.zrandmemberFn(ctx, in, opts...)
}

func (m *mockEmberRPC) Lmpop(ctx context.Context, in *pb.LmpopRequest, opts ...grpc.CallOption) (*pb.LmpopResponse, error) {
	return m.lmpopFn(ctx, in, opts...)
}

func (m *mockEmberRPC) Bitcount(ctx context.Context, in *pb.BitcountRequest, opts ...grpc.CallOption) (*pb.IntResponse, error) {
	return m.bitcountFn(ctx, in, opts...)
}

func (m *mockEmberRPC) VAdd(ctx context.Context, in *pb.VAddRequest, opts ...grpc.CallOption) (*pb.BoolResponse, error) {
	return m.vaddFn(ctx, in, opts...)
}

func (m *mockEmberRPC) VSim(ctx context.Context, in *pb.VSimRequest, opts ...grpc.CallOption) (*pb.VSimResponse, error) {
	return m.vsimFn(ctx, in, opts...)
}

func (m *mockEmberRPC) Subscribe(ctx context.Context, in *pb.SubscribeRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[pb.SubscribeEvent], error) {
	return m.subscribeFn(ctx, in, opts...)
}

func (m *mockEmberRPC) SlowLogGet(ctx context.Context, in *pb.SlowLogGetRequest, opts ...grpc.CallOption) (*pb.SlowLogGetResponse, error) {
	return m.slowLogGetFn(ctx, in, opts...)
}

func (m *mockEmberRPC) PubSubNumSub(ctx context.Context, in *pb.PubSubNumSubRequest, opts ...grpc.CallOption) (*pb.PubSubNumSubResponse, error) {
	return m.pubsubNumFn(ctx, in, opts...)
}

type mockSubStream struct {
	grpc.ServerStreamingClient[pb.SubscribeEvent]
	events []*pb.SubscribeEvent
	idx    int
	endErr error
}

func (s *mockSubStream) Recv() (*pb.SubscribeEvent, error) {
	if s.idx < len(s.events) {
		evt := s.events[s.idx]
		s.idx++
		return evt, nil
	}
	if s.endErr != nil {
		return nil, s.endErr
	}
	return nil, io.EOF
}

func TestDialOptions(t *testing.T) {
	c, err := Dial(
		"localhost:0",
		WithUsername("alice"),
		WithPassword("secret"),
		WithTLS(&tls.Config{MinVersion: tls.VersionTLS12}),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer c.Close()

	if c.opts.username != "alice" || c.opts.password != "secret" || c.opts.tls == nil {
		t.Fatalf("unexpected client options: %+v", c.opts)
	}
}

func TestAuthContextMetadata(t *testing.T) {
	base := context.Background()

	t.Run("no password", func(t *testing.T) {
		c := &Client{}
		if _, ok := metadata.FromOutgoingContext(c.ctx(base)); ok {
			t.Fatal("expected no outgoing metadata")
		}
	})

	t.Run("username without password", func(t *testing.T) {
		c := &Client{opts: clientOptions{username: "alice"}}
		md, ok := metadata.FromOutgoingContext(c.ctx(base))
		if !ok {
			t.Fatal("expected outgoing metadata with username")
		}
		if got := md.Get("username"); len(got) != 1 || got[0] != "alice" {
			t.Fatalf("unexpected username metadata: %v", got)
		}
		if got := md.Get("authorization"); len(got) != 0 {
			t.Fatalf("expected no authorization metadata, got %v", got)
		}
	})

	t.Run("password only", func(t *testing.T) {
		c := &Client{opts: clientOptions{password: "secret"}}
		md, ok := metadata.FromOutgoingContext(c.ctx(base))
		if !ok {
			t.Fatal("expected outgoing metadata")
		}
		if got := md.Get("authorization"); len(got) != 1 || got[0] != "secret" {
			t.Fatalf("unexpected authorization metadata: %v", got)
		}
		if got := md.Get("username"); len(got) != 0 {
			t.Fatalf("expected no username metadata, got %v", got)
		}
	})

	t.Run("username and password", func(t *testing.T) {
		c := &Client{opts: clientOptions{username: "alice", password: "secret"}}
		md, ok := metadata.FromOutgoingContext(c.ctx(base))
		if !ok {
			t.Fatal("expected outgoing metadata")
		}
		if got := md.Get("username"); len(got) != 1 || got[0] != "alice" {
			t.Fatalf("unexpected username metadata: %v", got)
		}
		if got := md.Get("authorization"); len(got) != 1 || got[0] != "secret" {
			t.Fatalf("unexpected authorization metadata: %v", got)
		}
	})
}

func TestSetAndVectorOptionBuilders(t *testing.T) {
	var gotSet *pb.SetRequest
	var gotVAdd *pb.VAddRequest
	var gotVSim *pb.VSimRequest

	mock := &mockEmberRPC{
		setFn: func(ctx context.Context, req *pb.SetRequest, _ ...grpc.CallOption) (*pb.SetResponse, error) {
			gotSet = req
			return &pb.SetResponse{Ok: true}, nil
		},
		vaddFn: func(ctx context.Context, req *pb.VAddRequest, _ ...grpc.CallOption) (*pb.BoolResponse, error) {
			gotVAdd = req
			return &pb.BoolResponse{Value: true}, nil
		},
		vsimFn: func(ctx context.Context, req *pb.VSimRequest, _ ...grpc.CallOption) (*pb.VSimResponse, error) {
			gotVSim = req
			return &pb.VSimResponse{
				Results: []*pb.VSimResult{{Element: "doc1", Distance: 0.25}},
			}, nil
		},
	}

	c := &Client{rpc: mock}
	ctx := context.Background()

	ok, err := c.Set(ctx, "k", []byte("v"), WithEX(60), WithPX(500), WithNX(), WithXX())
	if err != nil || !ok {
		t.Fatalf("Set failed: ok=%v err=%v", ok, err)
	}
	if gotSet.Key != "k" || !bytes.Equal(gotSet.Value, []byte("v")) ||
		gotSet.ExpireSeconds != 60 || gotSet.ExpireMillis != 500 || !gotSet.Nx || !gotSet.Xx {
		t.Fatalf("unexpected SetRequest: %+v", gotSet)
	}

	added, err := c.VAdd(
		ctx,
		"vecs",
		"doc1",
		[]float32{1, 2},
		WithMetric(pb.VectorMetric_VECTOR_METRIC_EUCLIDEAN),
		WithConnectivity(32),
		WithEfConstruction(128),
	)
	if err != nil || !added {
		t.Fatalf("VAdd failed: added=%v err=%v", added, err)
	}
	if gotVAdd.Metric != pb.VectorMetric_VECTOR_METRIC_EUCLIDEAN ||
		gotVAdd.Connectivity == nil || *gotVAdd.Connectivity != 32 ||
		gotVAdd.EfConstruction == nil || *gotVAdd.EfConstruction != 128 {
		t.Fatalf("unexpected VAddRequest: %+v", gotVAdd)
	}

	results, err := c.VSim(ctx, "vecs", []float32{1, 2}, 5, WithEfSearch(64))
	if err != nil {
		t.Fatalf("VSim failed: %v", err)
	}
	if gotVSim.EfSearch == nil || *gotVSim.EfSearch != 64 {
		t.Fatalf("unexpected VSimRequest: %+v", gotVSim)
	}
	if len(results) != 1 || results[0] != (VSimResult{Element: "doc1", Distance: 0.25}) {
		t.Fatalf("unexpected VSim results: %+v", results)
	}
}

func TestCoreRPCWrappers(t *testing.T) {
	wantErr := errors.New("rpc unavailable")
	var gotBitcount *pb.BitcountRequest
	var gotHrand *pb.HrandfieldRequest

	mock := &mockEmberRPC{
		getFn: func(ctx context.Context, req *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
			md, _ := metadata.FromOutgoingContext(ctx)
			if len(md.Get("authorization")) != 1 || md.Get("authorization")[0] != "pw" {
				t.Errorf("missing auth metadata on Get")
			}
			if req.Key == "err" {
				return nil, wantErr
			}
			return &pb.GetResponse{Value: []byte("hello")}, nil
		},
		hgetallFn: func(_ context.Context, _ *pb.HGetAllRequest, _ ...grpc.CallOption) (*pb.HashResponse, error) {
			return &pb.HashResponse{
				Fields: []*pb.FieldValue{{Field: "f1", Value: []byte("v1")}},
			}, nil
		},
		hrandfieldFn: func(_ context.Context, req *pb.HrandfieldRequest, _ ...grpc.CallOption) (*pb.ArrayResponse, error) {
			gotHrand = req
			return &pb.ArrayResponse{Values: [][]byte{[]byte("f1"), []byte("v1")}}, nil
		},
		zmpopFn: func(_ context.Context, req *pb.ZmpopRequest, _ ...grpc.CallOption) (*pb.ZmpopResponse, error) {
			if req.Keys[0] == "empty" {
				return &pb.ZmpopResponse{Found: false}, nil
			}
			return &pb.ZmpopResponse{
				Found:   true,
				Key:     "z",
				Members: []*pb.ScoreMember{{Member: "a", Score: 3.5}},
			}, nil
		},
		lmpopFn: func(_ context.Context, _ *pb.LmpopRequest, _ ...grpc.CallOption) (*pb.LmpopResponse, error) {
			return &pb.LmpopResponse{Found: false}, nil
		},
		bitcountFn: func(_ context.Context, req *pb.BitcountRequest, _ ...grpc.CallOption) (*pb.IntResponse, error) {
			gotBitcount = req
			return &pb.IntResponse{Value: 7}, nil
		},
		slowLogGetFn: func(_ context.Context, _ *pb.SlowLogGetRequest, _ ...grpc.CallOption) (*pb.SlowLogGetResponse, error) {
			return &pb.SlowLogGetResponse{
				Entries: []*pb.SlowLogEntry{{Id: 1, TimestampUnix: 100, DurationMicros: 50, Command: "GET k"}},
			}, nil
		},
		pubsubNumFn: func(_ context.Context, _ *pb.PubSubNumSubRequest, _ ...grpc.CallOption) (*pb.PubSubNumSubResponse, error) {
			return &pb.PubSubNumSubResponse{
				Counts: []*pb.ChannelCount{{Channel: "news", Count: 2}},
			}, nil
		},
	}

	c := &Client{rpc: mock, opts: clientOptions{password: "pw"}}
	ctx := context.Background()

	val, err := c.Get(ctx, "k")
	if err != nil || !bytes.Equal(val, []byte("hello")) {
		t.Fatalf("unexpected Get result: val=%q err=%v", val, err)
	}
	if _, err := c.Get(ctx, "err"); !errors.Is(err, wantErr) {
		t.Fatalf("expected error %v, got %v", wantErr, err)
	}

	h, err := c.HGetAll(ctx, "h")
	if err != nil || !bytes.Equal(h["f1"], []byte("v1")) {
		t.Fatalf("unexpected HGetAll result: %v err=%v", h, err)
	}

	cnt := int32(1)
	rf, err := c.Hrandfield(ctx, "h", &cnt, true)
	if err != nil || len(rf) != 2 || !gotHrand.HasCount || gotHrand.Count != 1 {
		t.Fatalf("unexpected Hrandfield result: rf=%v req=%+v err=%v", rf, gotHrand, err)
	}

	emptyZ, err := c.Zmpop(ctx, true, 1, "empty")
	if err != nil || emptyZ != nil {
		t.Fatalf("expected nil ZmpopResult, got %+v err=%v", emptyZ, err)
	}
	zres, err := c.Zmpop(ctx, true, 1, "z")
	if err != nil || zres == nil || zres.Key != "z" || len(zres.Members) != 1 {
		t.Fatalf("unexpected Zmpop result: %+v err=%v", zres, err)
	}
	// Verify ScoreMemberResult remains assignable to ScoreMember.
	var aliasCheck ScoreMemberResult = zres.Members[0]
	if aliasCheck.Member != "a" || aliasCheck.Score != 3.5 {
		t.Fatalf("unexpected ScoreMemberResult: %+v", aliasCheck)
	}

	if lres, err := c.Lmpop(ctx, true, 1, "l"); err != nil || lres != nil {
		t.Fatalf("expected nil LmpopResult, got %+v err=%v", lres, err)
	}

	bc, err := c.Bitcount(ctx, "bm", 0, 1, "BYTE", true)
	if err != nil || bc != 7 || !gotBitcount.HasRange || gotBitcount.Unit != "BYTE" {
		t.Fatalf("unexpected Bitcount result: %d req=%+v err=%v", bc, gotBitcount, err)
	}

	slow, err := c.SlowLogGet(ctx, nil)
	if err != nil || len(slow) != 1 || slow[0].Command != "GET k" {
		t.Fatalf("unexpected SlowLogGet result: %+v err=%v", slow, err)
	}

	counts, err := c.PubSubNumSub(ctx, "news")
	if err != nil || counts["news"] != 2 {
		t.Fatalf("unexpected PubSubNumSub result: %+v err=%v", counts, err)
	}
}

func TestSubscriptionEventForwardingAndEOF(t *testing.T) {
	pat := "u:*"
	stream := &mockSubStream{
		events: []*pb.SubscribeEvent{
			{Kind: "message", Channel: "news", Data: []byte("one")},
			{Kind: "pmessage", Channel: "u:1", Data: []byte("two"), Pattern: &pat},
		},
		endErr: io.EOF,
	}

	c := &Client{
		rpc: &mockEmberRPC{
			subscribeFn: func(_ context.Context, _ *pb.SubscribeRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[pb.SubscribeEvent], error) {
				return stream, nil
			},
		},
	}

	sub, err := c.Subscribe(context.Background(), []string{"news"}, []string{"u:*"})
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}

	var got []SubscribeEvent
	for evt := range sub.C {
		got = append(got, evt)
	}

	if err := sub.Err(); err != nil {
		t.Fatalf("expected nil error on clean io.EOF, got %v", err)
	}
	if err := sub.Err(); err != nil {
		t.Fatalf("expected second Err() call to return nil, got %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 events, got %d", len(got))
	}
	if got[0].Kind != "message" || got[0].Channel != "news" || string(got[0].Data) != "one" || got[0].Pattern != "" {
		t.Fatalf("unexpected first event: %+v", got[0])
	}
	if got[1].Kind != "pmessage" || got[1].Channel != "u:1" || string(got[1].Data) != "two" || got[1].Pattern != "u:*" {
		t.Fatalf("unexpected second event: %+v", got[1])
	}
}

func TestSubscriptionPropagatesStreamErrorAndIgnoresCancel(t *testing.T) {
	streamErr := errors.New("connection reset")
	c := &Client{
		rpc: &mockEmberRPC{
			subscribeFn: func(_ context.Context, _ *pb.SubscribeRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[pb.SubscribeEvent], error) {
				return &mockSubStream{endErr: streamErr}, nil
			},
		},
	}

	sub, err := c.Subscribe(context.Background(), []string{"news"}, nil)
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}
	for range sub.C {
	}
	if !errors.Is(sub.Err(), streamErr) {
		t.Fatalf("expected %v, got %v", streamErr, sub.Err())
	}
	// Err() must be idempotent across repeated calls.
	if !errors.Is(sub.Err(), streamErr) {
		t.Fatalf("second sub.Err() call = %v, want %v", sub.Err(), streamErr)
	}

	var nilSub *Subscription
	if err := nilSub.Err(); err != nil {
		t.Fatalf("nil Subscription.Err() = %v, want nil", err)
	}

	var nilClient *Client
	if err := nilClient.Close(); err != nil {
		t.Fatalf("nil Client.Close() = %v, want nil", err)
	}

	// Context cancellation suppresses Recv errors as a clean shutdown.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	subCancel, err := c.Subscribe(ctx, []string{"news"}, nil)
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}
	for range subCancel.C {
	}
	if err := subCancel.Err(); err != nil {
		t.Fatalf("expected nil error on cancelled context, got %v", err)
	}
}

type parityMockRPC struct {
	pb.EmberCacheClient
}

func (m *parityMockRPC) MGet(_ context.Context, _ *pb.MGetRequest, _ ...grpc.CallOption) (*pb.MGetResponse, error) {
	return &pb.MGetResponse{
		Values: []*pb.OptionalValue{{Value: []byte("a")}, {}},
	}, nil
}

func (m *parityMockRPC) IncrByFloat(_ context.Context, _ *pb.IncrByFloatRequest, _ ...grpc.CallOption) (*pb.FloatResponse, error) {
	return &pb.FloatResponse{Value: "3.25"}, nil
}

func (m *parityMockRPC) Scan(_ context.Context, req *pb.ScanRequest, _ ...grpc.CallOption) (*pb.ScanResponse, error) {
	if req.Pattern == nil || *req.Pattern != "u:*" || req.Count != 10 {
		return nil, errors.New("bad scan request")
	}
	return &pb.ScanResponse{Cursor: 4, Keys: []string{"u:1"}}, nil
}

func (m *parityMockRPC) ZScore(_ context.Context, req *pb.ZScoreRequest, _ ...grpc.CallOption) (*pb.OptionalFloatResponse, error) {
	if req.Member == "missing" {
		return &pb.OptionalFloatResponse{}, nil
	}
	v := 9.5
	return &pb.OptionalFloatResponse{Value: &v}, nil
}

func (m *parityMockRPC) VGet(_ context.Context, _ *pb.VGetRequest, _ ...grpc.CallOption) (*pb.VGetResponse, error) {
	ok := true
	return &pb.VGetResponse{Exists: &ok, Vector: []float32{1, 2}}, nil
}

func (m *parityMockRPC) VInfo(_ context.Context, _ *pb.VInfoRequest, _ ...grpc.CallOption) (*pb.VInfoResponse, error) {
	return &pb.VInfoResponse{
		Exists: true,
		Info:   []*pb.FieldValue{{Field: "dim", Value: []byte("2")}},
	}, nil
}

func (m *parityMockRPC) Time(_ context.Context, _ *pb.TimeRequest, _ ...grpc.CallOption) (*pb.TimeResponse, error) {
	return &pb.TimeResponse{Seconds: 1700, Microseconds: 42}, nil
}

func TestExtendedParityRPCs(t *testing.T) {
	c := &Client{rpc: &parityMockRPC{}}
	ctx := context.Background()

	vals, err := c.MGet(ctx, "k1", "k2")
	if err != nil || len(vals) != 2 || string(vals[0]) != "a" || vals[1] != nil {
		t.Fatalf("MGet: %v err=%v", vals, err)
	}
	f, err := c.IncrByFloat(ctx, "f", 0.25)
	if err != nil || f != 3.25 {
		t.Fatalf("IncrByFloat: %v err=%v", f, err)
	}
	page, err := c.Scan(ctx, 0, WithScanPattern("u:*"), WithScanCount(10))
	if err != nil || page.Cursor != 4 || len(page.Keys) != 1 {
		t.Fatalf("Scan: %+v err=%v", page, err)
	}
	sc, err := c.ZScore(ctx, "z", "a")
	if err != nil || sc == nil || *sc != 9.5 {
		t.Fatalf("ZScore: %v err=%v", sc, err)
	}
	missing, err := c.ZScore(ctx, "z", "missing")
	if err != nil || missing != nil {
		t.Fatalf("ZScore missing: %v err=%v", missing, err)
	}
	vg, err := c.VGet(ctx, "v", "a")
	if err != nil || !vg.Exists || len(vg.Vector) != 2 {
		t.Fatalf("VGet: %+v err=%v", vg, err)
	}
	vi, err := c.VInfo(ctx, "v")
	if err != nil || !vi.Exists || vi.Info["dim"] != "2" {
		t.Fatalf("VInfo: %+v err=%v", vi, err)
	}
	tm, err := c.Time(ctx)
	if err != nil || tm.Seconds != 1700 || tm.Microseconds != 42 {
		t.Fatalf("Time: %+v err=%v", tm, err)
	}
}

func generateTestCertPEM(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "ember-go-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		IsCA:         true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM
}

func TestNewMutualTLSConfig(t *testing.T) {
	certPEM, keyPEM := generateTestCertPEM(t)

	cfg, err := NewMutualTLSConfig(certPEM, certPEM, keyPEM)
	if err != nil {
		t.Fatalf("NewMutualTLSConfig with CA failed: %v", err)
	}
	if len(cfg.Certificates) != 1 || cfg.RootCAs == nil || cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("unexpected mTLS config: certs=%d rootCAs=%v minVer=%x", len(cfg.Certificates), cfg.RootCAs != nil, cfg.MinVersion)
	}

	c, err := Dial("localhost:0", WithTLS(cfg))
	if err != nil {
		t.Fatalf("Dial with mTLS config failed: %v", err)
	}
	defer c.Close()
	if c.opts.tls != cfg || len(c.opts.tls.Certificates) != 1 {
		t.Fatalf("Dial did not retain mTLS client certificates")
	}

	// Nil CA falls back to system trust store while keeping client certs.
	sysCfg, err := NewMutualTLSConfig(nil, certPEM, keyPEM)
	if err != nil {
		t.Fatalf("NewMutualTLSConfig without CA failed: %v", err)
	}
	if len(sysCfg.Certificates) != 1 || sysCfg.RootCAs != nil {
		t.Fatalf("expected 1 cert and nil RootCAs, got certs=%d rootCAs=%v", len(sysCfg.Certificates), sysCfg.RootCAs != nil)
	}

	// Invalid keypair or CA PEM returns an error.
	if _, err := NewMutualTLSConfig(certPEM, []byte("not-a-cert"), keyPEM); err == nil {
		t.Fatal("expected error for invalid client cert PEM")
	}
	if _, err := NewMutualTLSConfig([]byte("not-a-ca"), certPEM, keyPEM); err == nil {
		t.Fatal("expected error for invalid CA PEM")
	}
}
