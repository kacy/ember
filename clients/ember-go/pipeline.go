package ember

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"

	pb "github.com/kacy/ember-go/proto/ember/v1"
)

// PipelineError represents an application-level error returned for a single
// command inside a pipeline batch (for example WRONGTYPE or invalid argument).
type PipelineError struct {
	Kind    pb.ErrorKind
	Message string
}

func (e *PipelineError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("ember pipeline (%s): %s", e.Kind.String(), e.Message)
}

// Is reports whether target matches the sentinel error corresponding to this
// pipeline error's Kind.
func (e *PipelineError) Is(target error) bool {
	if e == nil || target == nil {
		return false
	}
	switch e.Kind {
	case pb.ErrorKind_ERROR_KIND_WRONG_TYPE:
		return target == ErrWrongType
	case pb.ErrorKind_ERROR_KIND_OUT_OF_MEMORY:
		return target == ErrOutOfMemory
	case pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT:
		return target == ErrInvalidArgument
	default:
		return false
	}
}

// Cmd holds the typed result of a single command queued in a [Pipeline].
// Call Result, Val, or Err after [Pipeline.Exec] returns.
type Cmd[T any] struct {
	val T
	err error
}

// Result returns the command's decoded value and any error.
func (c *Cmd[T]) Result() (T, error) {
	return c.val, c.err
}

// Val returns the command's decoded value (zero value if the command errored).
func (c *Cmd[T]) Val() T {
	return c.val
}

// Err returns any error associated with this command.
func (c *Cmd[T]) Err() error {
	return c.err
}

type pipelineEntry struct {
	req    *pb.PipelineRequest
	decode func(*pb.PipelineResponse) error
	fail   func(error)
}

// Pipeline batches multiple commands over a single bidirectional gRPC Pipeline
// stream to amortize network round-trips.
type Pipeline struct {
	client *Client
	cmds   []pipelineEntry
}

// Pipeline returns a new command pipeline bound to this client.
func (c *Client) Pipeline() *Pipeline {
	return &Pipeline{client: c}
}

// Len returns the number of commands currently queued in the pipeline.
func (p *Pipeline) Len() int {
	return len(p.cmds)
}

// Reset discards all queued commands so the pipeline can be reused.
func (p *Pipeline) Reset() {
	clear(p.cmds)
	p.cmds = p.cmds[:0]
}

// Exec sends all queued commands over a single bidirectional gRPC Pipeline
// stream, populates every command handle, and clears the queue.
//
// It returns any stream/transport error, or the first [*PipelineError] if one
// or more commands failed on the server (all other command handles remain
// populated with their individual results).
func (p *Pipeline) Exec(ctx context.Context) error {
	entries := p.cmds
	p.cmds = nil
	if len(entries) == 0 {
		return nil
	}

	streamCtx, cancel := context.WithCancel(p.client.ctx(ctx))
	defer cancel()

	stream, err := p.client.rpc.Pipeline(streamCtx)
	if err != nil {
		err = wrapErr(err)
		for _, e := range entries {
			e.fail(err)
		}
		return err
	}

	// Send concurrently with Recv so batches larger than the server's channel
	// buffer (256) or HTTP/2 flow-control window cannot deadlock.
	sendErrCh := make(chan error, 1)
	go func() {
		var sendErr error
		for i, e := range entries {
			e.req.Id = uint64(i + 1)
			if err := stream.Send(e.req); err != nil {
				sendErr = wrapErr(err)
				if !errors.Is(err, io.EOF) {
					cancel()
				}
				break
			}
		}
		if closeErr := stream.CloseSend(); sendErr == nil && closeErr != nil {
			sendErr = wrapErr(closeErr)
		}
		sendErrCh <- sendErr
	}()

	seen := make([]bool, len(entries))
	var firstCmdErr error
	var recvErr error

	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			recvErr = wrapErr(err)
			cancel()
			break
		}
		if resp.Id == 0 || resp.Id > uint64(len(entries)) {
			recvErr = fmt.Errorf("ember pipeline: unexpected response id %d", resp.Id)
			cancel()
			break
		}
		idx := int(resp.Id - 1)
		seen[idx] = true
		if cmdErr := entries[idx].decode(resp); cmdErr != nil && firstCmdErr == nil {
			firstCmdErr = cmdErr
		}
	}

	sendErr := <-sendErrCh

	if streamErr := cmp.Or(recvErr, sendErr); streamErr != nil {
		for i, e := range entries {
			if !seen[i] {
				e.fail(streamErr)
			}
		}
		return streamErr
	}

	var missingErr error
	for i, ok := range seen {
		if !ok {
			err := fmt.Errorf("ember pipeline: missing response for command %d", i+1)
			entries[i].fail(err)
			if missingErr == nil {
				missingErr = err
			}
		}
	}
	if missingErr != nil {
		return missingErr
	}
	return firstCmdErr
}

func queueCmd[T any](p *Pipeline, req *pb.PipelineRequest, parse func(*pb.PipelineResponse) (T, error)) *Cmd[T] {
	cmd := &Cmd[T]{}
	p.cmds = append(p.cmds, pipelineEntry{
		req: req,
		decode: func(resp *pb.PipelineResponse) error {
			if errResp, ok := resp.Result.(*pb.PipelineResponse_Error); ok {
				pErr := &PipelineError{
					Kind:    errResp.Error.Kind,
					Message: errResp.Error.Message,
				}
				cmd.err = pErr
				return pErr
			}
			val, err := parse(resp)
			if err != nil {
				cmd.err = err
				return err
			}
			cmd.val = val
			return nil
		},
		fail: func(err error) {
			cmd.err = err
		},
	})
	return cmd
}

// Do queues any raw protobuf PipelineRequest and returns its raw PipelineResponse.
// The request's Id field is assigned automatically by Exec.
func (p *Pipeline) Do(req *pb.PipelineRequest) *Cmd[*pb.PipelineResponse] {
	cloned := &pb.PipelineRequest{}
	if req != nil {
		cloned.Command = req.Command
	}
	return queueCmd(p, cloned, func(resp *pb.PipelineResponse) (*pb.PipelineResponse, error) {
		return resp, nil
	})
}

func expectResp[R, T any](name string, extract func(R) T) func(*pb.PipelineResponse) (T, error) {
	return func(resp *pb.PipelineResponse) (T, error) {
		r, ok := resp.Result.(R)
		if !ok {
			var zero T
			return zero, fmt.Errorf("ember pipeline: expected %s response, got %T", name, resp.Result)
		}
		return extract(r), nil
	}
}

func expectFloat(resp *pb.PipelineResponse) (float64, error) {
	r, ok := resp.Result.(*pb.PipelineResponse_FloatVal)
	if !ok {
		return 0, fmt.Errorf("ember pipeline: expected FloatVal response, got %T", resp.Result)
	}
	return parseFloat("ember pipeline", r.FloatVal.Value)
}

var (
	expectInt           = expectResp("IntVal", func(r *pb.PipelineResponse_IntVal) int64 { return r.IntVal.Value })
	expectBool          = expectResp("BoolVal", func(r *pb.PipelineResponse_BoolVal) bool { return r.BoolVal.Value })
	expectGet           = expectResp("Get", func(r *pb.PipelineResponse_Get) []byte { return r.Get.Value })
	expectSet           = expectResp("Set", func(r *pb.PipelineResponse_Set) bool { return r.Set.Ok })
	expectMGet          = expectResp("Mget", func(r *pb.PipelineResponse_Mget) [][]byte { return optValuesSlice(r.Mget.Values) })
	expectMSet          = expectResp("Mset", func(*pb.PipelineResponse_Mset) struct{} { return struct{}{} })
	expectDel           = expectResp("Del", func(r *pb.PipelineResponse_Del) int64 { return r.Del.Deleted })
	expectTTL           = expectResp("Ttl", func(r *pb.PipelineResponse_Ttl) int64 { return r.Ttl.Value })
	expectType          = expectResp("Type", func(r *pb.PipelineResponse_Type) string { return r.Type.TypeName })
	expectKeys          = expectResp("Keys", func(r *pb.PipelineResponse_Keys) []string { return r.Keys.Keys })
	expectArray         = expectResp("Array", func(r *pb.PipelineResponse_Array) [][]byte { return r.Array.Values })
	expectHash          = expectResp("Hash", func(r *pb.PipelineResponse_Hash) map[string][]byte { return fieldValuesMap(r.Hash.Fields) })
	expectOptionalFloat = expectResp("OptionalFloat", func(r *pb.PipelineResponse_OptionalFloat) *float64 { return r.OptionalFloat.Value })
	expectOptionalInt   = expectResp("OptionalInt", func(r *pb.PipelineResponse_OptionalInt) *int64 { return r.OptionalInt.Value })
	expectZRange        = expectResp("Zrange", func(r *pb.PipelineResponse_Zrange) []ScoreMember { return scoreMembersFromPB(r.Zrange.Members) })
	expectVSim          = expectResp("Vsim", func(r *pb.PipelineResponse_Vsim) []VSimResult { return vSimResultsFromPB(r.Vsim.Results) })
	expectPing          = expectResp("Ping", func(r *pb.PipelineResponse_Ping) string { return r.Ping.Message })
	expectEcho          = expectResp("Echo", func(r *pb.PipelineResponse_Echo) string { return r.Echo.Message })
)

// --- strings ---

// Get queues a GET command.
func (p *Pipeline) Get(key string) *Cmd[[]byte] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Get{Get: &pb.GetRequest{Key: key}},
	}, expectGet)
}

// Set queues a SET command.
func (p *Pipeline) Set(key string, value []byte, opts ...SetOption) *Cmd[bool] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Set{Set: buildSetRequest(key, value, opts)},
	}, expectSet)
}

// MGet queues an MGET command.
func (p *Pipeline) MGet(keys ...string) *Cmd[[][]byte] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Mget{Mget: &pb.MGetRequest{Keys: keys}},
	}, expectMGet)
}

// MSet queues an MSET command.
func (p *Pipeline) MSet(pairs map[string][]byte) *Cmd[struct{}] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Mset{Mset: &pb.MSetRequest{Pairs: pbKeyValues(pairs)}},
	}, expectMSet)
}

// Incr queues an INCR command.
func (p *Pipeline) Incr(key string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Incr{Incr: &pb.IncrRequest{Key: key}},
	}, expectInt)
}

// IncrBy queues an INCRBY command.
func (p *Pipeline) IncrBy(key string, delta int64) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_IncrBy{IncrBy: &pb.IncrByRequest{Key: key, Delta: delta}},
	}, expectInt)
}

// Decr queues a DECR command.
func (p *Pipeline) Decr(key string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Decr{Decr: &pb.DecrRequest{Key: key}},
	}, expectInt)
}

// DecrBy queues a DECRBY command.
func (p *Pipeline) DecrBy(key string, delta int64) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_DecrBy{DecrBy: &pb.DecrByRequest{Key: key, Delta: delta}},
	}, expectInt)
}

// IncrByFloat queues an INCRBYFLOAT command.
func (p *Pipeline) IncrByFloat(key string, delta float64) *Cmd[float64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_IncrByFloat{IncrByFloat: &pb.IncrByFloatRequest{Key: key, Delta: delta}},
	}, expectFloat)
}

// Append queues an APPEND command.
func (p *Pipeline) Append(key string, value []byte) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Append{Append: &pb.AppendRequest{Key: key, Value: value}},
	}, expectInt)
}

// Strlen queues a STRLEN command.
func (p *Pipeline) Strlen(key string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Strlen{Strlen: &pb.StrlenRequest{Key: key}},
	}, expectInt)
}

// --- keys ---

// Del queues a DEL command.
func (p *Pipeline) Del(keys ...string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Del{Del: &pb.DelRequest{Keys: keys}},
	}, expectDel)
}

// Unlink queues an UNLINK command.
func (p *Pipeline) Unlink(keys ...string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Unlink{Unlink: &pb.UnlinkRequest{Keys: keys}},
	}, expectDel)
}

// Exists queues an EXISTS command.
func (p *Pipeline) Exists(keys ...string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Exists{Exists: &pb.ExistsRequest{Keys: keys}},
	}, expectInt)
}

// Expire queues an EXPIRE command.
func (p *Pipeline) Expire(key string, seconds uint64) *Cmd[bool] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Expire{Expire: &pb.ExpireRequest{Key: key, Seconds: seconds}},
	}, expectBool)
}

// PExpire queues a PEXPIRE command.
func (p *Pipeline) PExpire(key string, millis uint64) *Cmd[bool] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Pexpire{Pexpire: &pb.PExpireRequest{Key: key, Milliseconds: millis}},
	}, expectBool)
}

// Persist queues a PERSIST command.
func (p *Pipeline) Persist(key string) *Cmd[bool] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Persist{Persist: &pb.PersistRequest{Key: key}},
	}, expectBool)
}

// TTL queues a TTL command.
func (p *Pipeline) TTL(key string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Ttl{Ttl: &pb.TtlRequest{Key: key}},
	}, expectTTL)
}

// PTTL queues a PTTL command.
func (p *Pipeline) PTTL(key string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Pttl{Pttl: &pb.PTtlRequest{Key: key}},
	}, expectTTL)
}

// Type queues a TYPE command.
func (p *Pipeline) Type(key string) *Cmd[string] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Type{Type: &pb.TypeRequest{Key: key}},
	}, expectType)
}

// --- lists ---

// LPush queues an LPUSH command.
func (p *Pipeline) LPush(key string, values ...[]byte) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Lpush{Lpush: &pb.LPushRequest{Key: key, Values: values}},
	}, expectInt)
}

// RPush queues an RPUSH command.
func (p *Pipeline) RPush(key string, values ...[]byte) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Rpush{Rpush: &pb.RPushRequest{Key: key, Values: values}},
	}, expectInt)
}

// LPop queues an LPOP command.
func (p *Pipeline) LPop(key string) *Cmd[[]byte] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Lpop{Lpop: &pb.LPopRequest{Key: key}},
	}, expectGet)
}

// RPop queues an RPOP command.
func (p *Pipeline) RPop(key string) *Cmd[[]byte] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Rpop{Rpop: &pb.RPopRequest{Key: key}},
	}, expectGet)
}

// LRange queues an LRANGE command.
func (p *Pipeline) LRange(key string, start, stop int64) *Cmd[[][]byte] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Lrange{Lrange: &pb.LRangeRequest{Key: key, Start: start, Stop: stop}},
	}, expectArray)
}

// LLen queues an LLEN command.
func (p *Pipeline) LLen(key string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Llen{Llen: &pb.LLenRequest{Key: key}},
	}, expectInt)
}

// --- hashes ---

// HSet queues an HSET command.
func (p *Pipeline) HSet(key string, fields map[string][]byte) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Hset{Hset: &pb.HSetRequest{Key: key, Fields: pbFieldValues(fields)}},
	}, expectInt)
}

// HGet queues an HGET command.
func (p *Pipeline) HGet(key, field string) *Cmd[[]byte] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Hget{Hget: &pb.HGetRequest{Key: key, Field: field}},
	}, expectGet)
}

// HGetAll queues an HGETALL command.
func (p *Pipeline) HGetAll(key string) *Cmd[map[string][]byte] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Hgetall{Hgetall: &pb.HGetAllRequest{Key: key}},
	}, expectHash)
}

// HDel queues an HDEL command.
func (p *Pipeline) HDel(key string, fields ...string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Hdel{Hdel: &pb.HDelRequest{Key: key, Fields: fields}},
	}, expectInt)
}

// HIncrBy queues an HINCRBY command.
func (p *Pipeline) HIncrBy(key, field string, delta int64) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_HincrBy{HincrBy: &pb.HIncrByRequest{Key: key, Field: field, Delta: delta}},
	}, expectInt)
}

// --- sets ---

// SAdd queues an SADD command.
func (p *Pipeline) SAdd(key string, members ...string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Sadd{Sadd: &pb.SAddRequest{Key: key, Members: members}},
	}, expectInt)
}

// SRem queues an SREM command.
func (p *Pipeline) SRem(key string, members ...string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Srem{Srem: &pb.SRemRequest{Key: key, Members: members}},
	}, expectInt)
}

// SMembers queues an SMEMBERS command.
func (p *Pipeline) SMembers(key string) *Cmd[[]string] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Smembers{Smembers: &pb.SMembersRequest{Key: key}},
	}, expectKeys)
}

// SIsMember queues an SISMEMBER command.
func (p *Pipeline) SIsMember(key, member string) *Cmd[bool] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Sismember{Sismember: &pb.SIsMemberRequest{Key: key, Member: member}},
	}, expectBool)
}

// SCard queues an SCARD command.
func (p *Pipeline) SCard(key string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Scard{Scard: &pb.SCardRequest{Key: key}},
	}, expectInt)
}

// --- sorted sets ---

// ZAdd queues a ZADD command.
func (p *Pipeline) ZAdd(key string, members ...ScoreMember) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Zadd{Zadd: &pb.ZAddRequest{Key: key, Members: scoreMembersToPB(members)}},
	}, expectInt)
}

// ZRem queues a ZREM command.
func (p *Pipeline) ZRem(key string, members ...string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Zrem{Zrem: &pb.ZRemRequest{Key: key, Members: members}},
	}, expectInt)
}

// ZScore queues a ZSCORE command.
func (p *Pipeline) ZScore(key, member string) *Cmd[*float64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Zscore{Zscore: &pb.ZScoreRequest{Key: key, Member: member}},
	}, expectOptionalFloat)
}

// ZRank queues a ZRANK command.
func (p *Pipeline) ZRank(key, member string) *Cmd[*int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Zrank{Zrank: &pb.ZRankRequest{Key: key, Member: member}},
	}, expectOptionalInt)
}

// ZCard queues a ZCARD command.
func (p *Pipeline) ZCard(key string) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Zcard{Zcard: &pb.ZCardRequest{Key: key}},
	}, expectInt)
}

// ZRange queues a ZRANGE command.
func (p *Pipeline) ZRange(key string, start, stop int64, withScores bool) *Cmd[[]ScoreMember] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Zrange{Zrange: &pb.ZRangeRequest{
			Key:        key,
			Start:      start,
			Stop:       stop,
			WithScores: withScores,
		}},
	}, expectZRange)
}

// --- vectors ---

// VAdd queues a VADD command.
func (p *Pipeline) VAdd(key, element string, vector []float32, opts ...VAddOption) *Cmd[bool] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Vadd{Vadd: buildVAddRequest(key, element, vector, opts)},
	}, expectBool)
}

// VSim queues a VSIM command.
func (p *Pipeline) VSim(key string, query []float32, count uint32, opts ...VSimOption) *Cmd[[]VSimResult] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Vsim{Vsim: buildVSimRequest(key, query, count, opts)},
	}, expectVSim)
}

// --- pub/sub & server ---

// Publish queues a PUBLISH command.
func (p *Pipeline) Publish(channel string, message []byte) *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Publish{Publish: &pb.PublishRequest{Channel: channel, Message: message}},
	}, expectInt)
}

// Ping queues a PING command.
func (p *Pipeline) Ping() *Cmd[string] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Ping{Ping: &pb.PingRequest{}},
	}, expectPing)
}

// Echo queues an ECHO command.
func (p *Pipeline) Echo(message string) *Cmd[string] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Echo{Echo: &pb.EchoRequest{Message: message}},
	}, expectEcho)
}

// DBSize queues a DBSIZE command.
func (p *Pipeline) DBSize() *Cmd[int64] {
	return queueCmd(p, &pb.PipelineRequest{
		Command: &pb.PipelineRequest_Dbsize{Dbsize: &pb.DbSizeRequest{}},
	}, expectInt)
}
