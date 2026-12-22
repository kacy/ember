package ember

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"

	pb "github.com/kacy/ember-go/proto/ember/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type mockPipelineStream struct {
	grpc.BidiStreamingClient[pb.PipelineRequest, pb.PipelineResponse]

	mu         sync.Mutex
	sent       []*pb.PipelineRequest
	closedSend bool
	responses  []*pb.PipelineResponse
	recvIdx    int
	sendErr    error
	recvErr    error
	ready      chan struct{}
}

func newMockPipelineStream(responses []*pb.PipelineResponse) *mockPipelineStream {
	return &mockPipelineStream{
		responses: responses,
		ready:     make(chan struct{}),
	}
}

func (m *mockPipelineStream) Send(req *pb.PipelineRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sendErr != nil {
		return m.sendErr
	}
	m.sent = append(m.sent, req)
	return nil
}

func (m *mockPipelineStream) CloseSend() error {
	m.mu.Lock()
	if !m.closedSend {
		m.closedSend = true
		close(m.ready)
	}
	m.mu.Unlock()
	return nil
}

func (m *mockPipelineStream) Recv() (*pb.PipelineResponse, error) {
	<-m.ready
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.recvIdx < len(m.responses) {
		resp := m.responses[m.recvIdx]
		m.recvIdx++
		return resp, nil
	}
	if m.recvErr != nil {
		return nil, m.recvErr
	}
	return nil, io.EOF
}

type pipelineMockRPC struct {
	pb.EmberCacheClient
	pipelineFn func(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[pb.PipelineRequest, pb.PipelineResponse], error)
}

func (m *pipelineMockRPC) Pipeline(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[pb.PipelineRequest, pb.PipelineResponse], error) {
	return m.pipelineFn(ctx, opts...)
}

func TestPipelineEmptyNoOp(t *testing.T) {
	called := false
	c := &Client{
		rpc: &pipelineMockRPC{
			pipelineFn: func(_ context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[pb.PipelineRequest, pb.PipelineResponse], error) {
				called = true
				return nil, nil
			},
		},
	}

	pipe := c.Pipeline()
	if err := pipe.Exec(context.Background()); err != nil {
		t.Fatalf("empty Exec failed: %v", err)
	}
	if called {
		t.Fatal("expected empty pipeline not to open gRPC stream")
	}
}

func TestPipelineBatchAndAuthMetadata(t *testing.T) {
	score := 42.5
	rank := int64(1)
	stream := newMockPipelineStream([]*pb.PipelineResponse{
		{Id: 1, Result: &pb.PipelineResponse_Set{Set: &pb.SetResponse{Ok: true}}},
		{Id: 2, Result: &pb.PipelineResponse_Get{Get: &pb.GetResponse{Value: []byte("hello")}}},
		{Id: 3, Result: &pb.PipelineResponse_IntVal{IntVal: &pb.IntResponse{Value: 10}}},
		{Id: 4, Result: &pb.PipelineResponse_BoolVal{BoolVal: &pb.BoolResponse{Value: true}}},
		{Id: 5, Result: &pb.PipelineResponse_OptionalFloat{OptionalFloat: &pb.OptionalFloatResponse{Value: &score}}},
		{Id: 6, Result: &pb.PipelineResponse_OptionalInt{OptionalInt: &pb.OptionalIntResponse{Value: &rank}}},
		{Id: 7, Result: &pb.PipelineResponse_Status{Status: &pb.StatusResponse{Status: "OK"}}},
	})

	var gotAuth string
	c := &Client{
		opts: clientOptions{password: "secret"},
		rpc: &pipelineMockRPC{
			pipelineFn: func(ctx context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[pb.PipelineRequest, pb.PipelineResponse], error) {
				if md, ok := metadata.FromOutgoingContext(ctx); ok && len(md.Get("authorization")) > 0 {
					gotAuth = md.Get("authorization")[0]
				}
				return stream, nil
			},
		},
	}

	pipe := c.Pipeline()
	setCmd := pipe.Set("k1", []byte("hello"), WithEX(60))
	getCmd := pipe.Get("k1")
	incrCmd := pipe.IncrBy("cnt", 10)
	expCmd := pipe.Expire("k1", 30)
	scoreCmd := pipe.ZScore("z", "m")
	rankCmd := pipe.ZRank("z", "m")
	rawCmd := pipe.Do(&pb.PipelineRequest{
		Command: &pb.PipelineRequest_Rename{Rename: &pb.RenameRequest{Key: "a", NewKey: "b"}},
	})

	if pipe.Len() != 7 {
		t.Fatalf("expected 7 queued commands, got %d", pipe.Len())
	}

	if err := pipe.Exec(context.Background()); err != nil {
		t.Fatalf("Exec failed: %v", err)
	}
	if pipe.Len() != 0 {
		t.Fatalf("expected queue cleared after Exec, got %d", pipe.Len())
	}
	if gotAuth != "secret" {
		t.Fatalf("expected auth metadata 'secret', got %q", gotAuth)
	}

	if ok, err := setCmd.Result(); err != nil || !ok {
		t.Fatalf("setCmd: ok=%v err=%v", ok, err)
	}
	if val, err := getCmd.Result(); err != nil || !bytes.Equal(val, []byte("hello")) {
		t.Fatalf("getCmd: val=%q err=%v", val, err)
	}
	if n, err := incrCmd.Result(); err != nil || n != 10 {
		t.Fatalf("incrCmd: n=%d err=%v", n, err)
	}
	if ok, err := expCmd.Result(); err != nil || !ok {
		t.Fatalf("expCmd: ok=%v err=%v", ok, err)
	}
	if s, err := scoreCmd.Result(); err != nil || s == nil || *s != 42.5 {
		t.Fatalf("scoreCmd: s=%v err=%v", s, err)
	}
	if r, err := rankCmd.Result(); err != nil || r == nil || *r != 1 {
		t.Fatalf("rankCmd: r=%v err=%v", r, err)
	}
	if raw, err := rawCmd.Result(); err != nil || raw.GetStatus().GetStatus() != "OK" {
		t.Fatalf("rawCmd: raw=%v err=%v", raw, err)
	}
}

func TestPipelinePartialErrorPopulatesAllHandles(t *testing.T) {
	// Return responses out of order to also verify id correlation.
	stream := newMockPipelineStream([]*pb.PipelineResponse{
		{Id: 3, Result: &pb.PipelineResponse_Get{Get: &pb.GetResponse{Value: []byte("still-ok")}}},
		{
			Id: 2,
			Result: &pb.PipelineResponse_Error{
				Error: &pb.ErrorResponse{
					Kind:    pb.ErrorKind_ERROR_KIND_WRONG_TYPE,
					Message: "WRONGTYPE Operation against a key holding the wrong kind of value",
				},
			},
		},
		{Id: 1, Result: &pb.PipelineResponse_Set{Set: &pb.SetResponse{Ok: true}}},
	})

	c := &Client{
		rpc: &pipelineMockRPC{
			pipelineFn: func(_ context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[pb.PipelineRequest, pb.PipelineResponse], error) {
				return stream, nil
			},
		},
	}

	pipe := c.Pipeline()
	setCmd := pipe.Set("k", []byte("v"))
	lpushCmd := pipe.LPush("k", []byte("bad"))
	getCmd := pipe.Get("k")

	err := pipe.Exec(context.Background())
	var pipeErr *PipelineError
	if !errors.As(err, &pipeErr) {
		t.Fatalf("expected *PipelineError from Exec, got %v", err)
	}
	if pipeErr.Kind != pb.ErrorKind_ERROR_KIND_WRONG_TYPE {
		t.Fatalf("unexpected error kind: %v", pipeErr.Kind)
	}

	if ok, err := setCmd.Result(); err != nil || !ok {
		t.Fatalf("expected setCmd to succeed: ok=%v err=%v", ok, err)
	}
	if lpushCmd.Err() == nil {
		t.Fatal("expected lpushCmd to carry PipelineError")
	}
	if val, err := getCmd.Result(); err != nil || !bytes.Equal(val, []byte("still-ok")) {
		t.Fatalf("expected getCmd to succeed: val=%q err=%v", val, err)
	}
}

func TestPipelineTransportError(t *testing.T) {
	boom := errors.New("stream broken")
	stream := newMockPipelineStream(nil)
	stream.recvErr = boom

	c := &Client{
		rpc: &pipelineMockRPC{
			pipelineFn: func(_ context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[pb.PipelineRequest, pb.PipelineResponse], error) {
				return stream, nil
			},
		},
	}

	pipe := c.Pipeline()
	pingCmd := pipe.Ping()
	if err := pipe.Exec(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("expected %v, got %v", boom, err)
	}
	if !errors.Is(pingCmd.Err(), boom) {
		t.Fatalf("expected command handle to receive %v, got %v", boom, pingCmd.Err())
	}
}

func TestPipelineSendErrorCancelsContextAndEOFPreservesRecvError(t *testing.T) {
	t.Run("non-EOF send error cancels stream context", func(t *testing.T) {
		sendBoom := errors.New("send failed")
		var streamCtx context.Context
		stream := newMockPipelineStream(nil)
		stream.sendErr = sendBoom

		c := &Client{
			rpc: &pipelineMockRPC{
				pipelineFn: func(ctx context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[pb.PipelineRequest, pb.PipelineResponse], error) {
					streamCtx = ctx
					return stream, nil
				},
			},
		}

		pipe := c.Pipeline()
		cmd := pipe.Ping()
		err := pipe.Exec(context.Background())
		if !errors.Is(err, sendBoom) {
			t.Fatalf("expected %v, got %v", sendBoom, err)
		}
		if !errors.Is(cmd.Err(), sendBoom) {
			t.Fatalf("expected command error %v, got %v", sendBoom, cmd.Err())
		}
		if streamCtx.Err() == nil {
			t.Fatal("expected streamCtx to be cancelled after non-EOF Send error")
		}
	})

	t.Run("EOF send error preserves Recv error", func(t *testing.T) {
		recvBoom := errors.New("server aborted stream")
		stream := newMockPipelineStream(nil)
		stream.sendErr = io.EOF
		stream.recvErr = recvBoom

		c := &Client{
			rpc: &pipelineMockRPC{
				pipelineFn: func(_ context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[pb.PipelineRequest, pb.PipelineResponse], error) {
					return stream, nil
				},
			},
		}

		pipe := c.Pipeline()
		cmd := pipe.Ping()
		err := pipe.Exec(context.Background())
		if !errors.Is(err, recvBoom) {
			t.Fatalf("expected %v, got %v", recvBoom, err)
		}
		if !errors.Is(cmd.Err(), recvBoom) {
			t.Fatalf("expected command error %v, got %v", recvBoom, cmd.Err())
		}
	})
}

func TestPipelineResetAndNilDo(t *testing.T) {
	c := &Client{}
	pipe := c.Pipeline()
	pipe.Set("k", []byte("payload"))
	pipe.Do(nil)
	if pipe.Len() != 2 {
		t.Fatalf("expected 2 queued commands, got %d", pipe.Len())
	}
	backing := pipe.cmds[:cap(pipe.cmds)]
	pipe.Reset()
	if pipe.Len() != 0 {
		t.Fatalf("expected 0 queued commands after Reset, got %d", pipe.Len())
	}
	if backing[0].req != nil || backing[0].decode != nil || backing[0].fail != nil {
		t.Fatal("expected Reset to clear backing array references")
	}
}
