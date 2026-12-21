package ember

import (
	"errors"
	"sync"
	"testing"
)

func TestDialPoolValidation(t *testing.T) {
	for _, size := range []int{0, -1, -42} {
		pool, err := DialPool("localhost:0", size)
		if err == nil || pool != nil {
			t.Fatalf("DialPool(size=%d) = (%v, %v), want error", size, pool, err)
		}
		if !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("DialPool(size=%d) err = %v, want ErrInvalidArgument", size, err)
		}
	}
}

func TestDialPoolRoundRobinAndOptions(t *testing.T) {
	const size = 4
	pool, err := DialPool("localhost:0", size, WithUsername("alice"), WithPassword("secret"))
	if err != nil {
		t.Fatalf("DialPool failed: %v", err)
	}
	defer pool.Close()

	if pool.Len() != size {
		t.Fatalf("Len() = %d, want %d", pool.Len(), size)
	}

	// Verify distinct clients and strict round-robin order across 3 full cycles.
	seen := make([]*Client, size)
	for i := range size {
		c := pool.Client()
		if c == nil {
			t.Fatalf("Client() returned nil at index %d", i)
		}
		if c.opts.username != "alice" || c.opts.password != "secret" {
			t.Fatalf("options not propagated to pooled client %d: %+v", i, c.opts)
		}
		seen[i] = c
	}

	unique := make(map[*Client]bool, size)
	for _, c := range seen {
		unique[c] = true
	}
	if len(unique) != size {
		t.Fatalf("expected %d distinct clients, got %d", size, len(unique))
	}

	for cycle := range 3 {
		for i := range size {
			got := pool.Client()
			if got != seen[i] {
				t.Fatalf("cycle %d idx %d: got %p, want %p", cycle, i, got, seen[i])
			}
		}
	}
}

func TestPoolConcurrentRoundRobin(t *testing.T) {
	const (
		poolSize   = 4
		goroutines = 16
		iters      = 250
	)
	pool, err := DialPool("localhost:0", poolSize)
	if err != nil {
		t.Fatalf("DialPool failed: %v", err)
	}
	defer pool.Close()

	var mu sync.Mutex
	counts := make(map[*Client]int, poolSize)
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			local := make(map[*Client]int, poolSize)
			for range iters {
				local[pool.Client()]++
			}
			mu.Lock()
			for c, n := range local {
				counts[c] += n
			}
			mu.Unlock()
		}()
	}
	wg.Wait()

	if len(counts) != poolSize {
		t.Fatalf("expected %d clients used, got %d", poolSize, len(counts))
	}
	wantPerClient := (goroutines * iters) / poolSize
	for c, n := range counts {
		if n != wantPerClient {
			t.Fatalf("client %p selected %d times, want %d", c, n, wantPerClient)
		}
	}
}

func TestPoolCloseJoinsErrorsAndIsIdempotent(t *testing.T) {
	errA := errors.New("close failed A")
	errB := errors.New("close failed B")

	c0, c1, c2 := &Client{}, &Client{}, &Client{}
	closed := make(map[*Client]int)
	pool := &Pool{
		clients: []*Client{c0, c1, c2},
		closeFn: func(c *Client) error {
			closed[c]++
			switch c {
			case c0:
				return errA
			case c2:
				return errB
			default:
				return nil
			}
		},
	}

	err := pool.Close()
	if !errors.Is(err, errA) || !errors.Is(err, errB) {
		t.Fatalf("expected joined errors containing errA and errB, got %v", err)
	}
	if closed[c0] != 1 || closed[c1] != 1 || closed[c2] != 1 {
		t.Fatalf("expected every client closed once, got %v", closed)
	}

	// Second Close is a no-op.
	if err := pool.Close(); err != nil {
		t.Fatalf("second Close() = %v, want nil", err)
	}
	if closed[c0] != 1 || closed[c1] != 1 || closed[c2] != 1 {
		t.Fatalf("second Close() invoked closeFn again: %v", closed)
	}
}

func TestPoolNilAndEmptySafety(t *testing.T) {
	var nilPool *Pool
	if nilPool.Len() != 0 || nilPool.Client() != nil || nilPool.Close() != nil {
		t.Fatal("nil *Pool did not behave safely")
	}

	empty := &Pool{}
	if empty.Len() != 0 || empty.Client() != nil || empty.Close() != nil {
		t.Fatal("empty Pool did not behave safely")
	}
}
