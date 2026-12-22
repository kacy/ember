package ember

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Sentinel errors for matching ember error categories via errors.Is.
var (
	// ErrWrongType indicates a command was run against a key holding a different data type (WRONGTYPE).
	ErrWrongType = errors.New("ember: wrong type")
	// ErrAuth indicates authentication is required or credentials were rejected (NOAUTH / WRONGPASS).
	ErrAuth = errors.New("ember: authentication failed")
	// ErrPermissionDenied indicates the authenticated user lacks ACL permissions or violated protected mode (NOPERM).
	ErrPermissionDenied = errors.New("ember: permission denied")
	// ErrOutOfMemory indicates the server rejected a write due to maxmemory limits (OOM).
	ErrOutOfMemory = errors.New("ember: out of memory")
	// ErrInvalidArgument indicates malformed arguments, syntax errors, or out-of-range values.
	ErrInvalidArgument = errors.New("ember: invalid argument")
	// ErrUnavailable indicates the server or cluster is unreachable, loading, or temporarily unavailable.
	ErrUnavailable = errors.New("ember: server unavailable")
	// ErrTimeout indicates the RPC exceeded its context deadline.
	ErrTimeout = errors.New("ember: deadline exceeded")
)

// Error is a structured error returned by Client methods when an RPC fails.
//
// Callers can classify errors with errors.Is (e.g. errors.Is(err, ember.ErrWrongType)),
// inspect structured fields with errors.As, or extract the underlying gRPC status
// via status.FromError(err).
type Error struct {
	Kind    error
	Code    codes.Code
	Message string
	Cause   error
}

// Error implements the error interface.
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" {
		return fmt.Sprintf("ember (%s): %s", e.Code, e.Message)
	}
	if e.Kind != nil {
		return e.Kind.Error()
	}
	return fmt.Sprintf("ember (%s)", e.Code)
}

// Unwrap returns the underlying cause error.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Is reports whether target matches this error's classified sentinel Kind.
func (e *Error) Is(target error) bool {
	if e == nil || target == nil {
		return false
	}
	return e.Kind != nil && errors.Is(e.Kind, target)
}

// GRPCStatus returns the gRPC status for this error, preserving full
// compatibility with google.golang.org/grpc/status.FromError.
func (e *Error) GRPCStatus() *status.Status {
	if e == nil {
		return status.New(codes.OK, "")
	}
	if e.Cause != nil {
		if st, ok := status.FromError(e.Cause); ok {
			return st
		}
	}
	return status.New(e.Code, e.Message)
}

func hasWordPrefix(msg, prefix string) bool {
	if !strings.HasPrefix(msg, prefix) {
		return false
	}
	if len(msg) == len(prefix) {
		return true
	}
	switch msg[len(prefix)] {
	case ' ', '\t', ':', ';', ',', '\r', '\n':
		return true
	default:
		return false
	}
}

// classifyStatus maps a gRPC status code and server error message to an ember
// sentinel error, matching crates/ember-server/src/grpc/mod.rs.
func classifyStatus(code codes.Code, msg string) error {
	switch code {
	case codes.FailedPrecondition:
		// FailedPrecondition is shared by WRONGTYPE and cluster/replica errors
		// (MOVED, ASK, READONLY, CROSSSLOT). Only WRONGTYPE maps to ErrWrongType.
		if hasWordPrefix(msg, "WRONGTYPE") {
			return ErrWrongType
		}
		return nil
	case codes.Unauthenticated:
		return ErrAuth
	case codes.PermissionDenied:
		return ErrPermissionDenied
	case codes.ResourceExhausted:
		// ResourceExhausted is shared by server OOM replies, auth failure lockouts,
		// and gRPC transport limits (e.g. max message size). Only OOM maps to
		// ErrOutOfMemory.
		if hasWordPrefix(msg, "OOM") {
			return ErrOutOfMemory
		}
		return nil
	case codes.InvalidArgument:
		return ErrInvalidArgument
	case codes.Unavailable:
		return ErrUnavailable
	case codes.DeadlineExceeded:
		return ErrTimeout
	default:
		return nil
	}
}

// wrapErr classifies a gRPC error (or context deadline error) into a structured
// *Error while preserving nil on success and leaving non-gRPC errors intact.
func wrapErr(err error) error {
	if err == nil {
		return nil
	}
	var emberErr *Error
	if errors.As(err, &emberErr) {
		return err
	}
	if st, ok := status.FromError(err); ok {
		if st.Code() == codes.OK {
			return nil
		}
		return &Error{
			Kind:    classifyStatus(st.Code(), st.Message()),
			Code:    st.Code(),
			Message: st.Message(),
			Cause:   err,
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &Error{
			Kind:    ErrTimeout,
			Code:    codes.DeadlineExceeded,
			Message: err.Error(),
			Cause:   err,
		}
	}
	return err
}
