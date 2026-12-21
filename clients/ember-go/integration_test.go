package ember

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	pb "github.com/kacy/ember-go/proto/ember/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func liveClient(t *testing.T) *Client {
	t.Helper()
	addr := os.Getenv("EMBER_TEST_ADDR")
	if addr == "" {
		t.Skip("EMBER_TEST_ADDR not set; skipping live-server integration test")
	}
	client, err := Dial(addr)
	if err != nil {
		t.Fatalf("Dial(%s): %v", addr, err)
	}
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.FlushDB(ctx); err != nil {
		t.Fatalf("FlushDB: %v", err)
	}
	return client
}

func TestIntegrationStringsAndKeys(t *testing.T) {
	c := liveClient(t)
	ctx := context.Background()

	// SET / GET / NX / XX / TTL / EXPIRE / PERSIST
	ok, err := c.Set(ctx, "go:s:k1", []byte("hello"), WithEX(60))
	if err != nil || !ok {
		t.Fatalf("Set: ok=%v err=%v", ok, err)
	}
	ok, err = c.Set(ctx, "go:s:k1", []byte("nope"), WithNX())
	if err != nil || ok {
		t.Fatalf("Set NX on existing should return false: ok=%v err=%v", ok, err)
	}
	val, err := c.Get(ctx, "go:s:k1")
	if err != nil || string(val) != "hello" {
		t.Fatalf("Get: val=%q err=%v", val, err)
	}
	if ttl, err := c.TTL(ctx, "go:s:k1"); err != nil || ttl <= 0 || ttl > 60 {
		t.Fatalf("TTL: %d err=%v", ttl, err)
	}
	if pttl, err := c.PTTL(ctx, "go:s:k1"); err != nil || pttl <= 0 {
		t.Fatalf("PTTL: %d err=%v", pttl, err)
	}
	if persisted, err := c.Persist(ctx, "go:s:k1"); err != nil || !persisted {
		t.Fatalf("Persist: %v err=%v", persisted, err)
	}
	if ttl, err := c.TTL(ctx, "go:s:k1"); err != nil || ttl != -1 {
		t.Fatalf("expected TTL -1 after Persist, got %d err=%v", ttl, err)
	}

	// MSET / MGET / MSETNX / APPEND / STRLEN / GETRANGE / SETRANGE / GETSET / GETEX / GETDEL
	if err := c.MSet(ctx, map[string][]byte{"go:s:a": []byte("alpha"), "{go:s}:b": []byte("beta")}); err != nil {
		t.Fatalf("MSet: %v", err)
	}
	mvals, err := c.MGet(ctx, "go:s:a", "go:s:missing", "{go:s}:b")
	if err != nil || len(mvals) != 3 || string(mvals[0]) != "alpha" || mvals[1] != nil || string(mvals[2]) != "beta" {
		t.Fatalf("MGet: %q err=%v", mvals, err)
	}
	if n, err := c.Append(ctx, "go:s:a", []byte("!")); err != nil || n != 6 {
		t.Fatalf("Append: %d err=%v", n, err)
	}
	if n, err := c.Strlen(ctx, "go:s:a"); err != nil || n != 6 {
		t.Fatalf("Strlen: %d err=%v", n, err)
	}
	if sub, err := c.GetRange(ctx, "go:s:a", 0, 2); err != nil || string(sub) != "alp" {
		t.Fatalf("GetRange: %q err=%v", sub, err)
	}
	if n, err := c.SetRange(ctx, "go:s:a", 5, []byte("?")); err != nil || n != 6 {
		t.Fatalf("SetRange: %d err=%v", n, err)
	}
	if old, err := c.Getset(ctx, "go:s:a", []byte("gamma")); err != nil || string(old) != "alpha?" {
		t.Fatalf("Getset: %q err=%v", old, err)
	}
	if got, err := c.GetEx(ctx, "go:s:a", WithGetExEX(30)); err != nil || string(got) != "gamma" {
		t.Fatalf("GetEx: %q err=%v", got, err)
	}
	if got, err := c.GetDel(ctx, "go:s:a"); err != nil || string(got) != "gamma" {
		t.Fatalf("GetDel: %q err=%v", got, err)
	}
	if got, err := c.Get(ctx, "go:s:a"); err != nil || got != nil {
		t.Fatalf("expected nil after GetDel, got %q err=%v", got, err)
	}

	// INCR / INCRBY / DECR / DECRBY / INCRBYFLOAT
	if n, err := c.Incr(ctx, "go:s:cnt"); err != nil || n != 1 {
		t.Fatalf("Incr: %d err=%v", n, err)
	}
	if n, err := c.IncrBy(ctx, "go:s:cnt", 9); err != nil || n != 10 {
		t.Fatalf("IncrBy: %d err=%v", n, err)
	}
	if n, err := c.Decr(ctx, "go:s:cnt"); err != nil || n != 9 {
		t.Fatalf("Decr: %d err=%v", n, err)
	}
	if n, err := c.DecrBy(ctx, "go:s:cnt", 4); err != nil || n != 5 {
		t.Fatalf("DecrBy: %d err=%v", n, err)
	}
	if f, err := c.IncrByFloat(ctx, "go:s:cnt", 2.5); err != nil || math.Abs(f-7.5) > 1e-6 {
		t.Fatalf("IncrByFloat: %v err=%v", f, err)
	}

	// EXISTS / TYPE / COPY / RENAME / TOUCH / KEYS / SCAN / RANDOMKEY / DEL
	if n, err := c.Exists(ctx, "go:s:k1", "{go:s}:b", "go:s:nope"); err != nil || n != 2 {
		t.Fatalf("Exists: %d err=%v", n, err)
	}
	if typ, err := c.Type(ctx, "go:s:k1"); err != nil || typ != "string" {
		t.Fatalf("Type: %q err=%v", typ, err)
	}
	if copied, err := c.Copy(ctx, "{go:s}:b", "{go:s}:b_copy", false); err != nil || !copied {
		t.Fatalf("Copy: %v err=%v", copied, err)
	}
	if err := c.Rename(ctx, "{go:s}:b_copy", "{go:s}:b_renamed"); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if n, err := c.Touch(ctx, "go:s:k1", "{go:s}:b_renamed"); err != nil || n != 2 {
		t.Fatalf("Touch: %d err=%v", n, err)
	}
	if rk, err := c.RandomKey(ctx); err != nil || rk == nil || *rk == "" {
		t.Fatalf("RandomKey: %v err=%v", rk, err)
	}

	// SCAN all keys
	scanned := map[string]bool{}
	var cursor uint64
	for {
		page, err := c.Scan(ctx, cursor, WithScanPattern("*go:s*"), WithScanCount(10))
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		for _, k := range page.Keys {
			scanned[k] = true
		}
		cursor = page.Cursor
		if cursor == 0 {
			break
		}
	}
	if !scanned["go:s:k1"] || !scanned["{go:s}:b_renamed"] {
		t.Fatalf("Scan missing expected keys: %v", scanned)
	}

	if del, err := c.Del(ctx, "{go:s}:b_renamed", "go:s:missing"); err != nil || del != 1 {
		t.Fatalf("Del: %d err=%v", del, err)
	}
}

func TestIntegrationListsHashesSetsZSetsBitmaps(t *testing.T) {
	c := liveClient(t)
	ctx := context.Background()

	// Lists
	if n, err := c.LPush(ctx, "{go:l}:1", []byte("b"), []byte("a")); err != nil || n != 2 {
		t.Fatalf("LPush: %d err=%v", n, err)
	}
	if n, err := c.RPush(ctx, "{go:l}:1", []byte("c")); err != nil || n != 3 {
		t.Fatalf("RPush: %d err=%v", n, err)
	}
	items, err := c.LRange(ctx, "{go:l}:1", 0, -1)
	if err != nil || len(items) != 3 || string(items[0]) != "a" || string(items[2]) != "c" {
		t.Fatalf("LRange: %q err=%v", items, err)
	}
	if v, err := c.LIndex(ctx, "{go:l}:1", 1); err != nil || string(v) != "b" {
		t.Fatalf("LIndex: %q err=%v", v, err)
	}
	if pos, err := c.LPos(ctx, "{go:l}:1", []byte("b"), nil); err != nil || pos == nil || *pos != 1 {
		t.Fatalf("LPos: %v err=%v", pos, err)
	}
	if popped, err := c.RPop(ctx, "{go:l}:1"); err != nil || string(popped) != "c" {
		t.Fatalf("RPop: %q err=%v", popped, err)
	}
	if moved, err := c.LMove(ctx, "{go:l}:1", "{go:l}:2", true, false); err != nil || string(moved) != "a" {
		t.Fatalf("LMove: %q err=%v", moved, err)
	}

	// Hashes
	if n, err := c.HSet(ctx, "go:h", map[string][]byte{"name": []byte("alice"), "score": []byte("10")}); err != nil || n != 2 {
		t.Fatalf("HSet: %d err=%v", n, err)
	}
	if n, err := c.HIncrBy(ctx, "go:h", "score", 5); err != nil || n != 15 {
		t.Fatalf("HIncrBy: %d err=%v", n, err)
	}
	all, err := c.HGetAll(ctx, "go:h")
	if err != nil || string(all["name"]) != "alice" || string(all["score"]) != "15" {
		t.Fatalf("HGetAll: %v err=%v", all, err)
	}
	if exists, err := c.HExists(ctx, "go:h", "name"); err != nil || !exists {
		t.Fatalf("HExists: %v err=%v", exists, err)
	}
	if hlen, err := c.HLen(ctx, "go:h"); err != nil || hlen != 2 {
		t.Fatalf("HLen: %d err=%v", hlen, err)
	}
	hmvals, err := c.HMGet(ctx, "go:h", "name", "absent")
	if err != nil || len(hmvals) != 2 || string(hmvals[0]) != "alice" || hmvals[1] != nil {
		t.Fatalf("HMGet: %q err=%v", hmvals, err)
	}
	hpage, err := c.HScan(ctx, "go:h", 0, WithScanCount(10))
	if err != nil || len(hpage.Fields) != 2 {
		t.Fatalf("HScan: %+v err=%v", hpage, err)
	}

	// Sets
	if n, err := c.SAdd(ctx, "go:set1", "a", "b", "c"); err != nil || n != 3 {
		t.Fatalf("SAdd set1: %d err=%v", n, err)
	}
	if n, err := c.SAdd(ctx, "go:set2", "b", "c", "d"); err != nil || n != 3 {
		t.Fatalf("SAdd set2: %d err=%v", n, err)
	}
	members, err := c.SMembers(ctx, "go:set1")
	sort.Strings(members)
	if err != nil || len(members) != 3 || members[0] != "a" {
		t.Fatalf("SMembers: %v err=%v", members, err)
	}
	inter, err := c.SInter(ctx, "go:set1", "go:set2")
	sort.Strings(inter)
	if err != nil || len(inter) != 2 || inter[0] != "b" || inter[1] != "c" {
		t.Fatalf("SInter: %v err=%v", inter, err)
	}
	mis, err := c.SMisMember(ctx, "go:set1", "a", "z")
	if err != nil || len(mis) != 2 || !mis[0] || mis[1] {
		t.Fatalf("SMisMember: %v err=%v", mis, err)
	}

	// Sorted sets
	if n, err := c.ZAdd(ctx, "go:z",
		ScoreMember{Member: "alice", Score: 100},
		ScoreMember{Member: "bob", Score: 200},
		ScoreMember{Member: "carol", Score: 150},
	); err != nil || n != 3 {
		t.Fatalf("ZAdd: %d err=%v", n, err)
	}
	asc, err := c.ZRange(ctx, "go:z", 0, -1, true)
	if err != nil || len(asc) != 3 || asc[0].Member != "alice" || asc[2].Member != "bob" {
		t.Fatalf("ZRange: %+v err=%v", asc, err)
	}
	desc, err := c.ZRevRange(ctx, "go:z", 0, 1, true)
	if err != nil || len(desc) != 2 || desc[0].Member != "bob" || desc[1].Member != "carol" {
		t.Fatalf("ZRevRange: %+v err=%v", desc, err)
	}
	sc, err := c.ZScore(ctx, "go:z", "carol")
	if err != nil || sc == nil || *sc != 150 {
		t.Fatalf("ZScore: %v err=%v", sc, err)
	}
	if newScore, err := c.ZIncrBy(ctx, "go:z", 25, "carol"); err != nil || newScore != 175 {
		t.Fatalf("ZIncrBy: %v err=%v", newScore, err)
	}
	byScore, err := c.ZRangeByScore(ctx, "go:z", "150", "250", WithZScores())
	if err != nil || len(byScore) != 2 || byScore[0].Member != "carol" || byScore[1].Member != "bob" {
		t.Fatalf("ZRangeByScore: %+v err=%v", byScore, err)
	}

	// Bitmaps
	if prev, err := c.Setbit(ctx, "go:bm", 3, 1); err != nil || prev != 0 {
		t.Fatalf("Setbit 3: %d err=%v", prev, err)
	}
	if prev, err := c.Setbit(ctx, "go:bm", 7, 1); err != nil || prev != 0 {
		t.Fatalf("Setbit 7: %d err=%v", prev, err)
	}
	if bit, err := c.Getbit(ctx, "go:bm", 3); err != nil || bit != 1 {
		t.Fatalf("Getbit 3: %d err=%v", bit, err)
	}
	if cnt, err := c.Bitcount(ctx, "go:bm", 0, -1, "BYTE", false); err != nil || cnt != 2 {
		t.Fatalf("Bitcount: %d err=%v", cnt, err)
	}
}

func TestIntegrationVectors(t *testing.T) {
	c := liveClient(t)
	ctx := context.Background()

	added, err := c.VAdd(ctx, "go:vecs", "v1", []float32{1, 0, 0}, WithMetric(pb.VectorMetric_VECTOR_METRIC_COSINE))
	if err != nil || !added {
		t.Fatalf("VAdd: added=%v err=%v", added, err)
	}
	batchAdded, err := c.VAddBatch(ctx, "go:vecs", []VAddBatchEntry{
		{Element: "v2", Vector: []float32{0, 1, 0}},
		{Element: "v3", Vector: []float32{0.9, 0.1, 0}},
	})
	if err != nil || batchAdded != 2 {
		t.Fatalf("VAddBatch: added=%d err=%v", batchAdded, err)
	}
	if card, err := c.VCard(ctx, "go:vecs"); err != nil || card != 3 {
		t.Fatalf("VCard: %d err=%v", card, err)
	}
	if dim, err := c.VDim(ctx, "go:vecs"); err != nil || dim != 3 {
		t.Fatalf("VDim: %d err=%v", dim, err)
	}
	got, err := c.VGet(ctx, "go:vecs", "v1")
	if err != nil || !got.Exists || len(got.Vector) != 3 {
		t.Fatalf("VGet: %+v err=%v", got, err)
	}
	info, err := c.VInfo(ctx, "go:vecs")
	if err != nil || !info.Exists {
		t.Fatalf("VInfo: %+v err=%v", info, err)
	}
	hits, err := c.VSim(ctx, "go:vecs", []float32{1, 0, 0}, 2)
	if err != nil || len(hits) != 2 || hits[0].Element != "v1" {
		t.Fatalf("VSim: %+v err=%v", hits, err)
	}
	if removed, err := c.VRem(ctx, "go:vecs", "v2"); err != nil || !removed {
		t.Fatalf("VRem: %v err=%v", removed, err)
	}
	if card, err := c.VCard(ctx, "go:vecs"); err != nil || card != 2 {
		t.Fatalf("VCard after VRem: %d err=%v", card, err)
	}
}

func TestIntegrationPubSub(t *testing.T) {
	c := liveClient(t)
	ctx := context.Background()

	subCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	sub, err := c.Subscribe(subCtx, []string{"go:news"}, []string{"go:alerts:*"})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Wait deterministically for the server to register the subscription.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		counts, err := c.PubSubNumSub(ctx, "go:news")
		if err == nil && counts["go:news"] >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if npat, err := c.PubSubNumPat(ctx); err != nil || npat < 1 {
		t.Fatalf("PubSubNumPat: %d err=%v", npat, err)
	}

	if n, err := c.Publish(ctx, "go:news", []byte("breaking")); err != nil || n < 1 {
		t.Fatalf("Publish exact: %d err=%v", n, err)
	}
	if n, err := c.Publish(ctx, "go:alerts:cpu", []byte("hot")); err != nil || n < 1 {
		t.Fatalf("Publish pattern: %d err=%v", n, err)
	}

	received := make([]SubscribeEvent, 0, 2)
	for len(received) < 2 {
		select {
		case evt, ok := <-sub.C:
			if !ok {
				t.Fatalf("subscription closed early: err=%v", sub.Err())
			}
			received = append(received, evt)
		case <-subCtx.Done():
			t.Fatalf("timed out waiting for pubsub events; got %+v", received)
		}
	}
	cancel()
	for range sub.C {
	}
	if err := sub.Err(); err != nil {
		t.Fatalf("expected nil Err after cancel, got %v", err)
	}

	if received[0].Kind != "message" || received[0].Channel != "go:news" || !bytes.Equal(received[0].Data, []byte("breaking")) {
		t.Fatalf("unexpected first event: %+v", received[0])
	}
	if received[1].Kind != "pmessage" || received[1].Channel != "go:alerts:cpu" || received[1].Pattern != "go:alerts:*" || !bytes.Equal(received[1].Data, []byte("hot")) {
		t.Fatalf("unexpected second event: %+v", received[1])
	}
}

func TestIntegrationPipelineAndServerAndErrors(t *testing.T) {
	c := liveClient(t)
	ctx := context.Background()

	// Pipeline round-trip across multiple types + raw Do
	pipe := c.Pipeline()
	setCmd := pipe.Set("{go:p}:k", []byte("v1"))
	getCmd := pipe.Get("{go:p}:k")
	incrCmd := pipe.Incr("go:p:n")
	hsetCmd := pipe.HSet("go:p:h", map[string][]byte{"f": []byte("val")})
	hgetCmd := pipe.HGet("go:p:h", "f")
	lpushCmd := pipe.LPush("go:p:l", []byte("x"))
	saddCmd := pipe.SAdd("go:p:s", "m1")
	zaddCmd := pipe.ZAdd("go:p:z", ScoreMember{Member: "p1", Score: 99})
	pingCmd := pipe.Ping()
	rawCopy := pipe.Do(&pb.PipelineRequest{
		Command: &pb.PipelineRequest_Copy{
			Copy: &pb.CopyRequest{Source: "{go:p}:k", Destination: "{go:p}:k2", Replace: true},
		},
	})
	if err := pipe.Exec(ctx); err != nil {
		t.Fatalf("Pipeline.Exec: %v", err)
	}
	if !setCmd.Val() || string(getCmd.Val()) != "v1" || incrCmd.Val() != 1 ||
		hsetCmd.Val() != 1 || string(hgetCmd.Val()) != "val" ||
		lpushCmd.Val() != 1 || saddCmd.Val() != 1 || zaddCmd.Val() != 1 ||
		pingCmd.Val() != "PONG" || !rawCopy.Val().GetBoolVal().GetValue() {
		t.Fatalf("unexpected pipeline results")
	}

	// Large pipeline (> 256 server buffer) to verify concurrent Send/Recv never deadlocks.
	large := c.Pipeline()
	cmds := make([]*Cmd[int64], 320)
	for i := range cmds {
		cmds[i] = large.Incr("go:p:big")
	}
	if err := large.Exec(ctx); err != nil {
		t.Fatalf("large Pipeline.Exec: %v", err)
	}
	if cmds[len(cmds)-1].Val() != 320 {
		t.Fatalf("expected 320, got %d", cmds[len(cmds)-1].Val())
	}

	// Pipeline partial error: WRONGTYPE does not break subsequent commands in batch.
	errPipe := c.Pipeline()
	badCmd := errPipe.LPush("{go:p}:k", []byte("wrong-type"))
	okCmd := errPipe.Get("{go:p}:k")
	err := errPipe.Exec(ctx)
	var pipeErr *PipelineError
	if !errors.As(err, &pipeErr) || pipeErr.Kind != pb.ErrorKind_ERROR_KIND_WRONG_TYPE {
		t.Fatalf("expected WRONGTYPE PipelineError, got %v", err)
	}
	if !errors.Is(err, ErrWrongType) || !errors.Is(badCmd.Err(), ErrWrongType) {
		t.Fatalf("expected PipelineError to match ErrWrongType: exec=%v cmd=%v", err, badCmd.Err())
	}
	if val, err := okCmd.Result(); err != nil || string(val) != "v1" {
		t.Fatalf("expected subsequent command in pipeline to succeed: %q err=%v", val, err)
	}

	// Server & SlowLog RPCs
	if pong, err := c.Ping(ctx); err != nil || pong != "PONG" {
		t.Fatalf("Ping: %q err=%v", pong, err)
	}
	if echoed, err := c.Echo(ctx, "hello-ember"); err != nil || echoed != "hello-ember" {
		t.Fatalf("Echo: %q err=%v", echoed, err)
	}
	if sz, err := c.DBSize(ctx); err != nil || sz < 1 {
		t.Fatalf("DBSize: %d err=%v", sz, err)
	}
	if info, err := c.Info(ctx, nil); err != nil || len(info) == 0 {
		t.Fatalf("Info: len=%d err=%v", len(info), err)
	}
	if tm, err := c.Time(ctx); err != nil || tm.Seconds <= 0 {
		t.Fatalf("Time: %+v err=%v", tm, err)
	}
	if err := c.SlowLogReset(ctx); err != nil {
		t.Fatalf("SlowLogReset: %v", err)
	}
	if n, err := c.SlowLogLen(ctx); err != nil || n < 0 {
		t.Fatalf("SlowLogLen: %d err=%v", n, err)
	}
	if _, err := c.SlowLogGet(ctx, nil); err != nil {
		t.Fatalf("SlowLogGet: %v", err)
	}

	// Unary typed error handling: WRONGTYPE + RENAME missing key
	if _, err := c.LPush(ctx, "{go:p}:k", []byte("boom")); err == nil {
		t.Fatal("expected WRONGTYPE error on LPush against string key")
	} else {
		if !errors.Is(err, ErrWrongType) {
			t.Fatalf("expected ErrWrongType, got %v", err)
		}
		var emberErr *Error
		if !errors.As(err, &emberErr) || emberErr.Code != codes.FailedPrecondition {
			t.Fatalf("expected *Error with FailedPrecondition, got %v", err)
		}
		if st, ok := status.FromError(err); !ok || st.Code() != codes.FailedPrecondition {
			t.Fatalf("expected gRPC FailedPrecondition status, got (%v, %v)", st, ok)
		}
	}
	if err := c.Rename(ctx, fmt.Sprintf("{go:missing}:%d", time.Now().UnixNano()), "{go:missing}:dst"); err == nil {
		t.Fatal("expected error renaming missing key")
	} else {
		var emberErr *Error
		if !errors.As(err, &emberErr) || emberErr.Code != codes.NotFound {
			t.Fatalf("expected *Error with NotFound for missing key rename, got %v", err)
		}
		if errors.Is(err, ErrWrongType) {
			t.Fatalf("NotFound error must not match ErrWrongType: %v", err)
		}
	}
}

func TestIntegrationPoolConcurrent(t *testing.T) {
	addr := os.Getenv("EMBER_TEST_ADDR")
	if addr == "" {
		t.Skip("EMBER_TEST_ADDR not set; skipping live-server integration test")
	}

	pool, err := DialPool(addr, 4)
	if err != nil {
		t.Fatalf("DialPool(%s, 4): %v", addr, err)
	}
	defer func() {
		if err := pool.Close(); err != nil {
			t.Errorf("pool.Close(): %v", err)
		}
	}()
	if pool.Len() != 4 {
		t.Fatalf("pool.Len() = %d, want 4", pool.Len())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := pool.Client().FlushDB(ctx); err != nil {
		t.Fatalf("FlushDB: %v", err)
	}

	const (
		workers = 8
		perTask = 20
	)
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			for i := range perTask {
				key := fmt.Sprintf("go:pool:%d:%d", workerID, i)
				val := fmt.Sprintf("v-%d-%d", workerID, i)
				if ok, err := pool.Client().Set(ctx, key, []byte(val)); err != nil || !ok {
					errCh <- fmt.Errorf("Set %s: ok=%v err=%w", key, ok, err)
					return
				}
				got, err := pool.Client().Get(ctx, key)
				if err != nil || string(got) != val {
					errCh <- fmt.Errorf("Get %s: got=%q want=%q err=%w", key, got, val, err)
					return
				}
				if _, err := pool.Client().Incr(ctx, "go:pool:counter"); err != nil {
					errCh <- fmt.Errorf("Incr: %w", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent pool op failed: %v", err)
	}

	cntBytes, err := pool.Client().Get(ctx, "go:pool:counter")
	if err != nil || string(cntBytes) != fmt.Sprintf("%d", workers*perTask) {
		t.Fatalf("counter = %q err=%v, want %d", cntBytes, err, workers*perTask)
	}

	// Typed error classification through pooled client.
	if _, err := pool.Client().LPush(ctx, "go:pool:counter", []byte("x")); !errors.Is(err, ErrWrongType) {
		t.Fatalf("expected ErrWrongType via pool client, got %v", err)
	}
}
