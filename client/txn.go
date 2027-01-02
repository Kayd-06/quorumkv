package client

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/Kayd-06/quorumkv/kv"
	pb "github.com/Kayd-06/quorumkv/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	// ErrCompacted is returned when a read or compaction targets a revision
	// below the MVCC compaction floor.
	ErrCompacted = kv.ErrCompacted
	// ErrFutureRevision is returned when a read targets a revision above the
	// current revision, or a compaction targets a future revision.
	ErrFutureRevision = kv.ErrFutureRevision
)

// mapRPCError translates server gRPC status errors for MVCC failures into
// errors that match the kv sentinel errors.
func mapRPCError(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.OutOfRange {
		return err
	}
	msg := st.Message()
	if strings.Contains(msg, "compacted") {
		return fmt.Errorf("%w%s", ErrCompacted, strings.TrimPrefix(msg, ErrCompacted.Error()))
	}
	if strings.Contains(msg, "future") {
		return fmt.Errorf("%w%s", ErrFutureRevision, strings.TrimPrefix(msg, ErrFutureRevision.Error()))
	}
	return err
}

// isTerminalRPCError reports whether err is a deterministic application error
// that must not be retried against another endpoint.
func isTerminalRPCError(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.OutOfRange, codes.InvalidArgument:
		return true
	}
	return false
}

// KV is a key and its value plus MVCC metadata.
type KV struct {
	Key            string
	Value          []byte
	CreateRevision uint64
	ModRevision    uint64
	Version        uint64
}

// GetResult is the outcome of GetWithRevision.
type GetResult struct {
	Found bool
	KV    KV
	// Revision is the revision at which the read was evaluated.
	Revision uint64
}

// GetWithRevision reads key and returns MVCC metadata. opts may include
// WithRevision(rev) and WithStale().
func (c *Client) GetWithRevision(ctx context.Context, key string, opts ...GetOption) (GetResult, error) {
	var ro readOpts
	for _, fn := range opts {
		fn(&ro)
	}
	addr := c.pickAddr()
	for attempt := 0; ; attempt++ {
		cl, err := c.getClient(addr)
		if err != nil {
			return GetResult{}, err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := cl.Get(rpcCtx, &pb.GetRequest{Key: key, Stale: ro.stale, Revision: ro.rev})
		cancel()
		if err != nil && isTerminalRPCError(err) {
			return GetResult{}, mapRPCError(err)
		}
		if err == nil && !resp.NotLeader {
			if !ro.stale {
				c.setLeader(addr)
			}
			return GetResult{
				Found: resp.Found,
				KV: KV{
					Key:            key,
					Value:          resp.Value,
					CreateRevision: resp.CreateRevision,
					ModRevision:    resp.ModRevision,
					Version:        resp.Version,
				},
				Revision: resp.Revision,
			}, nil
		}
		if ctx.Err() != nil {
			return GetResult{}, ctx.Err()
		}
		if err == nil && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" && resp.LeaderHint.LeaderAddr != addr {
			addr = resp.LeaderHint.LeaderAddr
			c.setLeader(addr)
			continue
		}
		addr = c.rotateAddr(addr)
		if err := sleepBackoff(ctx, attempt); err != nil {
			return GetResult{}, err
		}
	}
}

// ScanResult is the outcome of ScanWithRevision.
type ScanResult struct {
	Items    []KV
	Revision uint64
}

// ScanWithRevision scans keys and returns MVCC metadata and the revision read.
func (c *Client) ScanWithRevision(ctx context.Context, prefix, startKey, endKey string, limit int, opts ...GetOption) (ScanResult, error) {
	var ro readOpts
	for _, fn := range opts {
		fn(&ro)
	}
	addr := c.pickAddr()
	for attempt := 0; ; attempt++ {
		cl, err := c.getClient(addr)
		if err != nil {
			return ScanResult{}, err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := cl.Scan(rpcCtx, &pb.ScanRequest{
			Prefix: prefix, StartKey: startKey, EndKey: endKey,
			Limit: uint32(max(0, limit)), Stale: ro.stale, Revision: ro.rev,
		})
		cancel()
		if err != nil && isTerminalRPCError(err) {
			return ScanResult{}, mapRPCError(err)
		}
		if err == nil && !resp.NotLeader {
			if !ro.stale {
				c.setLeader(addr)
			}
			items := make([]KV, len(resp.Items))
			for i, it := range resp.Items {
				items[i] = KV{Key: it.Key, Value: it.Value, CreateRevision: it.CreateRevision, ModRevision: it.ModRevision, Version: it.Version}
			}
			return ScanResult{Items: items, Revision: resp.Revision}, nil
		}
		if ctx.Err() != nil {
			return ScanResult{}, ctx.Err()
		}
		if err == nil && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" && resp.LeaderHint.LeaderAddr != addr {
			addr = resp.LeaderHint.LeaderAddr
			c.setLeader(addr)
			continue
		}
		addr = c.rotateAddr(addr)
		if err := sleepBackoff(ctx, attempt); err != nil {
			return ScanResult{}, err
		}
	}
}

// CompactResult is the outcome of Compact.
type CompactResult struct {
	CompactedRevision uint64
	Revision          uint64
	Duplicate         bool
}

// Compact proposes a replicated MVCC compaction that discards history
// superseded before rev. It returns ErrCompacted if rev is below the current
// compaction floor and ErrFutureRevision if rev is above the current revision.
func (c *Client) Compact(ctx context.Context, rev uint64) (CompactResult, error) {
	seq := c.seqNum.Add(1)
	addr := c.pickAddr()
	for attempt := 0; ; attempt++ {
		cl, err := c.getClient(addr)
		if err != nil {
			return CompactResult{}, err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		resp, err := cl.Compact(rpcCtx, &pb.CompactRequest{Revision: rev, ClientId: c.clientID, SeqNum: seq})
		cancel()
		if err != nil && isTerminalRPCError(err) {
			return CompactResult{}, mapRPCError(err)
		}
		if isOverloadedErr(err) {
			if berr := sleepBackoff(ctx, attempt); berr != nil {
				return CompactResult{}, err
			}
			continue
		}
		if err == nil && !resp.NotLeader {
			c.setLeader(addr)
			return CompactResult{CompactedRevision: resp.CompactedRevision, Revision: resp.Revision, Duplicate: resp.Duplicate}, nil
		}
		if ctx.Err() != nil {
			return CompactResult{}, ctx.Err()
		}
		if err == nil && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" && resp.LeaderHint.LeaderAddr != addr {
			addr = resp.LeaderHint.LeaderAddr
			c.setLeader(addr)
			continue
		}
		addr = c.rotateAddr(addr)
		if err := sleepBackoff(ctx, attempt); err != nil {
			return CompactResult{}, err
		}
	}
}

// Cmp is a comparison predicate used by TxnBuilder.If.
type Cmp struct {
	pb *pb.Compare
}

func parseCompareOp(op string) pb.CompareOp {
	switch op {
	case "!=":
		return pb.CompareOp_COMPARE_OP_NOT_EQUAL
	case "<":
		return pb.CompareOp_COMPARE_OP_LESS
	case ">":
		return pb.CompareOp_COMPARE_OP_GREATER
	default:
		return pb.CompareOp_COMPARE_OP_EQUAL
	}
}

// Value compares key's current value with val using op ("=", "!=", "<", ">").
func Value(key, op, val string) Cmp {
	return Cmp{pb: &pb.Compare{Key: key, Target: pb.CompareTarget_COMPARE_TARGET_VALUE, Op: parseCompareOp(op), BytesValue: []byte(val)}}
}

// Version compares key's current version with val using op.
func Version(key, op string, val uint64) Cmp {
	return Cmp{pb: &pb.Compare{Key: key, Target: pb.CompareTarget_COMPARE_TARGET_VERSION, Op: parseCompareOp(op), IntValue: val}}
}

// CreateRevision compares key's create revision with val using op.
func CreateRevision(key, op string, val uint64) Cmp {
	return Cmp{pb: &pb.Compare{Key: key, Target: pb.CompareTarget_COMPARE_TARGET_CREATE_REVISION, Op: parseCompareOp(op), IntValue: val}}
}

// ModRevision compares key's mod revision with val using op.
func ModRevision(key, op string, val uint64) Cmp {
	return Cmp{pb: &pb.Compare{Key: key, Target: pb.CompareTarget_COMPARE_TARGET_MOD_REVISION, Op: parseCompareOp(op), IntValue: val}}
}

// Exists compares whether key currently exists. op must be "=" or "!=".
func Exists(key, op string, exists bool) Cmp {
	return Cmp{pb: &pb.Compare{Key: key, Target: pb.CompareTarget_COMPARE_TARGET_EXISTS, Op: parseCompareOp(op), Exists: exists}}
}

// Op is one operation in a transaction branch.
type Op struct {
	pb *pb.TxnOp
}

// OpPut puts key=value.
func OpPut(key, value string) Op {
	return Op{pb: &pb.TxnOp{Type: pb.TxnOpType_TXN_OP_PUT, Key: key, Value: []byte(value)}}
}

// OpDelete deletes key.
func OpDelete(key string) Op {
	return Op{pb: &pb.TxnOp{Type: pb.TxnOpType_TXN_OP_DELETE, Key: key}}
}

// OpGet reads key.
func OpGet(key string) Op {
	return Op{pb: &pb.TxnOp{Type: pb.TxnOpType_TXN_OP_GET, Key: key}}
}

// OpRange reads keys with the given prefix (empty prefix reads all keys).
func OpRange(prefix string) Op {
	return Op{pb: &pb.TxnOp{Type: pb.TxnOpType_TXN_OP_RANGE, Prefix: prefix}}
}

// OpRangeBounds reads keys in [start, end).
func OpRangeBounds(start, end string, limit int) Op {
	return Op{pb: &pb.TxnOp{Type: pb.TxnOpType_TXN_OP_RANGE, StartKey: start, EndKey: end, Limit: uint32(max(0, limit))}}
}

// TxnOpResult is one response from a transaction branch.
type TxnOpResult struct {
	Type    string
	Key     string
	Found   bool
	KV      KV
	Items   []KV
	Deleted bool
}

// TxnResult is the outcome of a committed transaction.
type TxnResult struct {
	Succeeded bool
	Revision  uint64
	Duplicate bool
	Responses []TxnOpResult
}

func txnOpResultsFromProto(rs []*pb.TxnOpResult) []TxnOpResult {
	out := make([]TxnOpResult, len(rs))
	for i, r := range rs {
		tr := TxnOpResult{Key: r.Key, Found: r.Found, Deleted: r.Deleted}
		switch r.Type {
		case pb.TxnOpType_TXN_OP_GET:
			tr.Type = "get"
		case pb.TxnOpType_TXN_OP_RANGE:
			tr.Type = "range"
		case pb.TxnOpType_TXN_OP_PUT:
			tr.Type = "put"
		case pb.TxnOpType_TXN_OP_DELETE:
			tr.Type = "delete"
		}
		if r.Kv != nil {
			tr.KV = KV{Key: r.Kv.Key, Value: r.Kv.Value, CreateRevision: r.Kv.CreateRevision, ModRevision: r.Kv.ModRevision, Version: r.Kv.Version}
		}
		for _, it := range r.Items {
			tr.Items = append(tr.Items, KV{Key: it.Key, Value: it.Value, CreateRevision: it.CreateRevision, ModRevision: it.ModRevision, Version: it.Version})
		}
		out[i] = tr
	}
	return out
}

// TxnBuilder builds and commits an atomic transaction:
//
//	res, err := cli.Txn(ctx).
//	    If(client.Value("acct:a", "=", "100")).
//	    Then(client.OpPut("acct:a", "70"), client.OpPut("acct:b", "80")).
//	    Else(client.OpGet("acct:a")).
//	    Commit()
type TxnBuilder struct {
	c    *Client
	ctx  context.Context
	cmps []*pb.Compare
	then []*pb.TxnOp
	els  []*pb.TxnOp
}

// Txn starts building a transaction bound to ctx.
func (c *Client) Txn(ctx context.Context) *TxnBuilder {
	return &TxnBuilder{c: c, ctx: ctx}
}

// If adds comparison predicates. All must hold for the Then branch to run.
func (b *TxnBuilder) If(cmps ...Cmp) *TxnBuilder {
	for _, c := range cmps {
		b.cmps = append(b.cmps, c.pb)
	}
	return b
}

// Then sets the operations executed when all comparisons succeed.
func (b *TxnBuilder) Then(ops ...Op) *TxnBuilder {
	for _, op := range ops {
		b.then = append(b.then, op.pb)
	}
	return b
}

// Else sets the operations executed when any comparison fails.
func (b *TxnBuilder) Else(ops ...Op) *TxnBuilder {
	for _, op := range ops {
		b.els = append(b.els, op.pb)
	}
	return b
}

// Commit proposes the transaction through Raft with exactly-once session
// semantics and waits for it to apply.
func (b *TxnBuilder) Commit() (TxnResult, error) {
	seq := b.c.seqNum.Add(1)
	req := &pb.TxnRequest{
		Compare:  b.cmps,
		ThenOps:  b.then,
		ElseOps:  b.els,
		ClientId: b.c.clientID,
		SeqNum:   seq,
	}
	addr := b.c.pickAddr()
	for attempt := 0; ; attempt++ {
		cl, err := b.c.getClient(addr)
		if err != nil {
			return TxnResult{}, err
		}
		rpcCtx, cancel := context.WithTimeout(b.ctx, 5*time.Second)
		resp, err := cl.Txn(rpcCtx, req)
		cancel()
		if err != nil && isTerminalRPCError(err) {
			return TxnResult{}, mapRPCError(err)
		}
		if isOverloadedErr(err) {
			if berr := sleepBackoff(b.ctx, attempt); berr != nil {
				return TxnResult{}, err
			}
			continue
		}
		if err == nil && !resp.NotLeader {
			b.c.setLeader(addr)
			return TxnResult{
				Succeeded: resp.Succeeded,
				Revision:  resp.Revision,
				Duplicate: resp.Duplicate,
				Responses: txnOpResultsFromProto(resp.Responses),
			}, nil
		}
		if b.ctx.Err() != nil {
			return TxnResult{}, b.ctx.Err()
		}
		if err == nil && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" && resp.LeaderHint.LeaderAddr != addr {
			addr = resp.LeaderHint.LeaderAddr
			b.c.setLeader(addr)
			continue
		}
		addr = b.c.rotateAddr(addr)
		if err := sleepBackoff(b.ctx, attempt); err != nil {
			return TxnResult{}, err
		}
	}
}

// ReadTxnResult is the outcome of a read-only transaction.
type ReadTxnResult struct {
	Revision  uint64
	Responses []TxnOpResult
}

// ReadTxn runs read-only operations atomically at rev (0 = latest,
// linearizable unless WithStale() is passed).
func (c *Client) ReadTxn(ctx context.Context, rev uint64, ops []Op, opts ...GetOption) (ReadTxnResult, error) {
	var ro readOpts
	for _, fn := range opts {
		fn(&ro)
	}
	pbOps := make([]*pb.TxnOp, len(ops))
	for i, op := range ops {
		pbOps[i] = op.pb
	}
	addr := c.pickAddr()
	for attempt := 0; ; attempt++ {
		cl, err := c.getClient(addr)
		if err != nil {
			return ReadTxnResult{}, err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := cl.ReadTxn(rpcCtx, &pb.ReadTxnRequest{Revision: rev, Ops: pbOps, Stale: ro.stale})
		cancel()
		if err != nil && isTerminalRPCError(err) {
			return ReadTxnResult{}, mapRPCError(err)
		}
		if err == nil && !resp.NotLeader {
			if !ro.stale {
				c.setLeader(addr)
			}
			return ReadTxnResult{Revision: resp.Revision, Responses: txnOpResultsFromProto(resp.Responses)}, nil
		}
		if ctx.Err() != nil {
			return ReadTxnResult{}, ctx.Err()
		}
		if err == nil && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" && resp.LeaderHint.LeaderAddr != addr {
			addr = resp.LeaderHint.LeaderAddr
			c.setLeader(addr)
			continue
		}
		addr = c.rotateAddr(addr)
		if err := sleepBackoff(ctx, attempt); err != nil {
			return ReadTxnResult{}, err
		}
	}
}
