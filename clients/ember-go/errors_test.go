package ember

import (
	"context"
	"errors"
	"strings"
	"testing"

	pb "github.com/kacy/ember-go/proto/ember/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestWrapErrNilAndPassthrough(t *testing.T) {
	if got := wrapErr(nil); got != nil {
		t.Fatalf("wrapErr(nil) = %v, want nil", got)
	}
	if got := wrapErr(status.Error(codes.OK, "")); got != nil {
		t.Fatalf("wrapErr(codes.OK) = %v, want nil", got)
	}

	plain := errors.New("plain transport error")
	if got := wrapErr(plain); got != plain {
		t.Fatalf("wrapErr(plain) = %v, want original error", got)
	}
	if _, ok := status.FromError(wrapErr(plain)); ok {
		t.Fatal("non-gRPC error should not fabricate a gRPC status")
	}

	// Idempotency: wrapping an *Error returns it without double-wrapping.
	raw := status.Error(codes.FailedPrecondition, "WRONGTYPE Operation against a key holding the wrong kind of value")
	wrapped := wrapErr(raw)
	if twice := wrapErr(wrapped); twice != wrapped {
		t.Fatalf("expected wrapErr to be idempotent, got %v != %v", twice, wrapped)
	}
}

func TestWrapErrStatusClassification(t *testing.T) {
	cases := []struct {
		name     string
		code     codes.Code
		msg      string
		wantKind error
	}{
		{
			name:     "WRONGTYPE FailedPrecondition",
			code:     codes.FailedPrecondition,
			msg:      "WRONGTYPE Operation against a key holding the wrong kind of value",
			wantKind: ErrWrongType,
		},
		{
			name:     "bare WRONGTYPE FailedPrecondition",
			code:     codes.FailedPrecondition,
			msg:      "WRONGTYPE",
			wantKind: ErrWrongType,
		},
		{
			name:     "MOVED FailedPrecondition is not ErrWrongType",
			code:     codes.FailedPrecondition,
			msg:      "MOVED 3999 127.0.0.1:6379",
			wantKind: nil,
		},
		{
			name:     "ASK FailedPrecondition is not ErrWrongType",
			code:     codes.FailedPrecondition,
			msg:      "ASK 3999 127.0.0.1:6379",
			wantKind: nil,
		},
		{
			name:     "READONLY FailedPrecondition is not ErrWrongType",
			code:     codes.FailedPrecondition,
			msg:      "READONLY You can't write against a read only replica",
			wantKind: nil,
		},
		{
			name:     "CROSSSLOT FailedPrecondition is not ErrWrongType",
			code:     codes.FailedPrecondition,
			msg:      "CROSSSLOT Keys in request don't hash to the same slot",
			wantKind: nil,
		},
		{
			name:     "NOAUTH Unauthenticated",
			code:     codes.Unauthenticated,
			msg:      "NOAUTH Authentication required",
			wantKind: ErrAuth,
		},
		{
			name:     "WRONGPASS Unauthenticated",
			code:     codes.Unauthenticated,
			msg:      "WRONGPASS invalid username-password pair",
			wantKind: ErrAuth,
		},
		{
			name:     "interceptor Unauthenticated",
			code:     codes.Unauthenticated,
			msg:      "authentication required",
			wantKind: ErrAuth,
		},
		{
			name:     "NOPERM PermissionDenied",
			code:     codes.PermissionDenied,
			msg:      "NOPERM this user has no permissions to run the 'flushdb' command",
			wantKind: ErrPermissionDenied,
		},
		{
			name:     "protected mode PermissionDenied",
			code:     codes.PermissionDenied,
			msg:      "protected mode: no password is set, so only loopback clients may connect",
			wantKind: ErrPermissionDenied,
		},
		{
			name:     "OOM ResourceExhausted",
			code:     codes.ResourceExhausted,
			msg:      "OOM command not allowed when used memory > 'maxmemory'",
			wantKind: ErrOutOfMemory,
		},
		{
			name:     "bare OOM ResourceExhausted",
			code:     codes.ResourceExhausted,
			msg:      "OOM",
			wantKind: ErrOutOfMemory,
		},
		{
			name:     "OOMFOO non-word-prefix ResourceExhausted is not ErrOutOfMemory",
			code:     codes.ResourceExhausted,
			msg:      "OOMFOO",
			wantKind: nil,
		},
		{
			name:     "gRPC max message size ResourceExhausted is not ErrOutOfMemory",
			code:     codes.ResourceExhausted,
			msg:      "grpc: received message larger than max (5242880 vs. 4194304)",
			wantKind: nil,
		},
		{
			name:     "generic ResourceExhausted is not ErrOutOfMemory",
			code:     codes.ResourceExhausted,
			msg:      "memory limit exceeded",
			wantKind: nil,
		},
		{
			name:     "auth lockout ResourceExhausted is not ErrOutOfMemory",
			code:     codes.ResourceExhausted,
			msg:      "too many authentication failures; try again later",
			wantKind: nil,
		},
		{
			name:     "InvalidArgument",
			code:     codes.InvalidArgument,
			msg:      "ERR value is not an integer or out of range",
			wantKind: ErrInvalidArgument,
		},
		{
			name:     "CLUSTERDOWN Unavailable",
			code:     codes.Unavailable,
			msg:      "CLUSTERDOWN The cluster is down",
			wantKind: ErrUnavailable,
		},
		{
			name:     "TRYAGAIN Unavailable",
			code:     codes.Unavailable,
			msg:      "TRYAGAIN Multiple keys request during rehashing of slot",
			wantKind: ErrUnavailable,
		},
		{
			name:     "LOADING Unavailable",
			code:     codes.Unavailable,
			msg:      "LOADING Ember is loading the dataset in memory",
			wantKind: ErrUnavailable,
		},
		{
			name:     "DeadlineExceeded",
			code:     codes.DeadlineExceeded,
			msg:      "context deadline exceeded",
			wantKind: ErrTimeout,
		},
		{
			name:     "NotFound no such key",
			code:     codes.NotFound,
			msg:      "ERR no such key",
			wantKind: nil,
		},
		{
			name:     "Unimplemented unknown command",
			code:     codes.Unimplemented,
			msg:      "ERR unknown command 'FOO'",
			wantKind: nil,
		},
		{
			name:     "Internal",
			code:     codes.Internal,
			msg:      "unexpected reply",
			wantKind: nil,
		},
		{
			name:     "Canceled",
			code:     codes.Canceled,
			msg:      "context canceled",
			wantKind: nil,
		},
		{
			name:     "Unknown",
			code:     codes.Unknown,
			msg:      "unknown error",
			wantKind: nil,
		},
		{
			name:     "AlreadyExists",
			code:     codes.AlreadyExists,
			msg:      "already exists",
			wantKind: nil,
		},
		{
			name:     "Aborted",
			code:     codes.Aborted,
			msg:      "aborted",
			wantKind: nil,
		},
		{
			name:     "OutOfRange",
			code:     codes.OutOfRange,
			msg:      "out of range",
			wantKind: nil,
		},
		{
			name:     "DataLoss",
			code:     codes.DataLoss,
			msg:      "data loss",
			wantKind: nil,
		},
	}

	allSentinels := []error{
		ErrWrongType,
		ErrAuth,
		ErrPermissionDenied,
		ErrOutOfMemory,
		ErrInvalidArgument,
		ErrUnavailable,
		ErrTimeout,
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := status.Error(tc.code, tc.msg)
			err := wrapErr(raw)

			var emberErr *Error
			if !errors.As(err, &emberErr) {
				t.Fatalf("expected *Error, got %T: %v", err, err)
			}
			if emberErr.Code != tc.code {
				t.Fatalf("Code = %v, want %v", emberErr.Code, tc.code)
			}
			if emberErr.Message != tc.msg {
				t.Fatalf("Message = %q, want %q", emberErr.Message, tc.msg)
			}
			if emberErr.Kind != tc.wantKind {
				t.Fatalf("Kind = %v, want %v", emberErr.Kind, tc.wantKind)
			}
			if !errors.Is(err, raw) {
				t.Fatalf("expected errors.Is(err, raw) to be true via Unwrap")
			}

			// Verify every sentinel matches iff it equals wantKind.
			for _, sentinel := range allSentinels {
				gotMatch := errors.Is(err, sentinel)
				wantMatch := sentinel == tc.wantKind
				if gotMatch != wantMatch {
					t.Fatalf("errors.Is(err, %v) = %v, want %v", sentinel, gotMatch, wantMatch)
				}
			}

			// Verify gRPC status.FromError interoperability.
			st, ok := status.FromError(err)
			if !ok {
				t.Fatalf("status.FromError(%v) returned ok=false", err)
			}
			if st.Code() != tc.code || st.Message() != tc.msg {
				t.Fatalf("status.FromError = (%v, %q), want (%v, %q)", st.Code(), st.Message(), tc.code, tc.msg)
			}

			if !strings.Contains(err.Error(), tc.msg) {
				t.Fatalf("Error() = %q, expected to contain %q", err.Error(), tc.msg)
			}
		})
	}
}

func TestWrapErrContextDeadlineExceededAndNilErrorMethods(t *testing.T) {
	err := wrapErr(context.DeadlineExceeded)
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("expected ErrTimeout, got %v", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded in Unwrap chain, got %v", err)
	}
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.DeadlineExceeded {
		t.Fatalf("expected DeadlineExceeded gRPC status, got (%v, %v)", st, ok)
	}

	// Manually constructed *Error without gRPC Cause still works with GRPCStatus().
	manual := &Error{Kind: ErrWrongType, Code: codes.FailedPrecondition, Message: "WRONGTYPE"}
	st, ok = status.FromError(manual)
	if !ok || st.Code() != codes.FailedPrecondition || st.Message() != "WRONGTYPE" {
		t.Fatalf("manual GRPCStatus = (%v, %v)", st, ok)
	}
	emptyMsg := &Error{Kind: ErrAuth, Code: codes.Unauthenticated}
	if emptyMsg.Error() != ErrAuth.Error() {
		t.Fatalf("unexpected Error() for empty message: %q", emptyMsg.Error())
	}

	// Nil *Error receiver safety.
	var nilErr *Error
	if nilErr.Error() != "<nil>" || nilErr.Unwrap() != nil || nilErr.Is(ErrWrongType) {
		t.Fatal("nil *Error methods did not behave safely")
	}
	if st := nilErr.GRPCStatus(); st.Code() != codes.OK {
		t.Fatalf("nil *Error GRPCStatus = %v, want OK", st.Code())
	}

	// Nil *PipelineError receiver safety.
	var nilPipeErr *PipelineError
	if nilPipeErr.Error() != "<nil>" || nilPipeErr.Is(ErrWrongType) {
		t.Fatal("nil *PipelineError methods did not behave safely")
	}
}

func TestClientAndStreamMethodsWrapGRPCErrors(t *testing.T) {
	ctx := context.Background()

	t.Run("unary Get wraps WRONGTYPE", func(t *testing.T) {
		c := &Client{
			rpc: &mockEmberRPC{
				getFn: func(_ context.Context, _ *pb.GetRequest, _ ...grpc.CallOption) (*pb.GetResponse, error) {
					return nil, status.Error(codes.FailedPrecondition, "WRONGTYPE Operation against a key holding the wrong kind of value")
				},
			},
		}
		_, err := c.Get(ctx, "k")
		if !errors.Is(err, ErrWrongType) {
			t.Fatalf("expected ErrWrongType, got %v", err)
		}
		st, ok := status.FromError(err)
		if !ok || st.Code() != codes.FailedPrecondition {
			t.Fatalf("status.FromError = (%v, %v)", st, ok)
		}
	})

	t.Run("Subscribe open and recv wrap gRPC errors", func(t *testing.T) {
		cOpen := &Client{
			rpc: &mockEmberRPC{
				subscribeFn: func(_ context.Context, _ *pb.SubscribeRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[pb.SubscribeEvent], error) {
					return nil, status.Error(codes.Unauthenticated, "NOAUTH Authentication required")
				},
			},
		}
		if _, err := cOpen.Subscribe(ctx, []string{"news"}, nil); !errors.Is(err, ErrAuth) {
			t.Fatalf("expected ErrAuth from Subscribe open, got %v", err)
		}

		cRecv := &Client{
			rpc: &mockEmberRPC{
				subscribeFn: func(_ context.Context, _ *pb.SubscribeRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[pb.SubscribeEvent], error) {
					return &mockSubStream{
						endErr: status.Error(codes.PermissionDenied, "NOPERM subscription revoked"),
					}, nil
				},
			},
		}
		sub, err := cRecv.Subscribe(ctx, []string{"news"}, nil)
		if err != nil {
			t.Fatalf("Subscribe open failed: %v", err)
		}
		for range sub.C {
		}
		if !errors.Is(sub.Err(), ErrPermissionDenied) {
			t.Fatalf("expected ErrPermissionDenied from sub.Err(), got %v", sub.Err())
		}
	})

	t.Run("Pipeline stream and per-command errors match sentinels", func(t *testing.T) {
		// Stream open error
		cOpen := &Client{
			rpc: &pipelineMockRPC{
				pipelineFn: func(_ context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[pb.PipelineRequest, pb.PipelineResponse], error) {
					return nil, status.Error(codes.Unavailable, "CLUSTERDOWN The cluster is down")
				},
			},
		}
		p1 := cOpen.Pipeline()
		cmd1 := p1.Ping()
		if err := p1.Exec(ctx); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("expected ErrUnavailable from Pipeline open, got %v", err)
		}
		if !errors.Is(cmd1.Err(), ErrUnavailable) {
			t.Fatalf("expected ErrUnavailable on cmd handle, got %v", cmd1.Err())
		}

		// Stream recv error
		recvStream := newMockPipelineStream(nil)
		recvStream.recvErr = status.Error(codes.DeadlineExceeded, "deadline exceeded")
		cRecv := &Client{
			rpc: &pipelineMockRPC{
				pipelineFn: func(_ context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[pb.PipelineRequest, pb.PipelineResponse], error) {
					return recvStream, nil
				},
			},
		}
		p2 := cRecv.Pipeline()
		cmd2 := p2.Ping()
		if err := p2.Exec(ctx); !errors.Is(err, ErrTimeout) {
			t.Fatalf("expected ErrTimeout from Pipeline recv, got %v", err)
		}
		if !errors.Is(cmd2.Err(), ErrTimeout) {
			t.Fatalf("expected ErrTimeout on cmd handle, got %v", cmd2.Err())
		}

		// Per-command PipelineError sentinel matching
		perCmdCases := []struct {
			kind pb.ErrorKind
			want error
		}{
			{pb.ErrorKind_ERROR_KIND_WRONG_TYPE, ErrWrongType},
			{pb.ErrorKind_ERROR_KIND_OUT_OF_MEMORY, ErrOutOfMemory},
			{pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, ErrInvalidArgument},
		}
		for _, tc := range perCmdCases {
			pe := &PipelineError{Kind: tc.kind, Message: "msg"}
			if !errors.Is(pe, tc.want) {
				t.Fatalf("expected PipelineError(%v) to match %v", tc.kind, tc.want)
			}
		}
		internalPE := &PipelineError{Kind: pb.ErrorKind_ERROR_KIND_INTERNAL, Message: "internal"}
		if errors.Is(internalPE, ErrWrongType) || errors.Is(internalPE, ErrOutOfMemory) {
			t.Fatalf("unexpected sentinel match for internal PipelineError")
		}
	})
}
