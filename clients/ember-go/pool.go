package ember

import (
	"errors"
	"fmt"
	"sync/atomic"

	"google.golang.org/grpc/codes"
)

// Pool manages a fixed-size set of independent gRPC Client connections and
// selects a client per operation using lock-free atomic round-robin.
//
// Spreading RPCs across multiple gRPC channels avoids single-connection HTTP/2
// stream contention under high concurrency.
type Pool struct {
	clients []*Client
	next    atomic.Uint64
	closed  atomic.Bool
	closeFn func(*Client) error // test seam overriding (*Client).Close
}

// DialPool opens size independent gRPC client connections to addr with the
// provided options. Returns an error if size <= 0 or if dialing any connection
// fails (closing any connections already opened).
func DialPool(addr string, size int, opts ...Option) (*Pool, error) {
	if size <= 0 {
		return nil, &Error{
			Kind:    ErrInvalidArgument,
			Code:    codes.InvalidArgument,
			Message: fmt.Sprintf("pool size must be positive, got %d", size),
		}
	}

	clients := make([]*Client, 0, size)
	for range size {
		c, err := Dial(addr, opts...)
		if err != nil {
			for _, opened := range clients {
				_ = opened.Close()
			}
			return nil, err
		}
		clients = append(clients, c)
	}
	return &Pool{clients: clients}, nil
}

// Client returns the next *Client in round-robin order.
// Returns nil if the pool is nil or empty. After Close, Client continues
// returning the closed *Client instances so callers do not need nil checks;
// RPCs invoked on them fail with a gRPC connection-closed error.
func (p *Pool) Client() *Client {
	if p == nil || len(p.clients) == 0 {
		return nil
	}
	idx := (p.next.Add(1) - 1) % uint64(len(p.clients))
	return p.clients[idx]
}

// Len returns the number of clients in the pool.
func (p *Pool) Len() int {
	if p == nil {
		return 0
	}
	return len(p.clients)
}

// Close closes every client in the pool and returns any close errors combined
// with errors.Join. Subsequent calls to Close are no-ops and return nil.
func (p *Pool) Close() error {
	if p == nil || p.closed.Swap(true) {
		return nil
	}
	closeClient := p.closeFn
	if closeClient == nil {
		closeClient = (*Client).Close
	}
	errs := make([]error, 0, len(p.clients))
	for _, c := range p.clients {
		if c == nil {
			continue
		}
		if err := closeClient(c); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
