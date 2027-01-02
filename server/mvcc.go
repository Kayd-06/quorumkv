package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/Kayd-06/quorumkv/kv"
	pb "github.com/Kayd-06/quorumkv/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// mvccStatusError maps MVCC read errors to gRPC status codes.
//   - kv.ErrCompacted      -> OutOfRange
//   - kv.ErrFutureRevision -> OutOfRange
//   - kv.ErrReadOnlyTxn    -> InvalidArgument
func mvccStatusError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, kv.ErrCompacted):
		return status.Error(codes.OutOfRange, err.Error())
	case errors.Is(err, kv.ErrFutureRevision):
		return status.Error(codes.OutOfRange, err.Error())
	case errors.Is(err, kv.ErrReadOnlyTxn):
		return status.Error(codes.InvalidArgument, err.Error())
	default:
		return err
	}
}

func itemsToProto(items []kv.Item) []*pb.KeyValue {
	out := make([]*pb.KeyValue, len(items))
	for i, it := range items {
		out[i] = &pb.KeyValue{
			Key:            it.Key,
			Value:          it.Value,
			CreateRevision: it.CreateRev,
			ModRevision:    it.ModRev,
			Version:        it.Version,
		}
	}
	return out
}

func compareTargetFromProto(t pb.CompareTarget) (kv.CompareTarget, error) {
	switch t {
	case pb.CompareTarget_COMPARE_TARGET_VALUE:
		return kv.CompareValue, nil
	case pb.CompareTarget_COMPARE_TARGET_VERSION:
		return kv.CompareVersion, nil
	case pb.CompareTarget_COMPARE_TARGET_CREATE_REVISION:
		return kv.CompareCreateRev, nil
	case pb.CompareTarget_COMPARE_TARGET_MOD_REVISION:
		return kv.CompareModRev, nil
	case pb.CompareTarget_COMPARE_TARGET_EXISTS:
		return kv.CompareExists, nil
	}
	return 0, fmt.Errorf("unknown compare target %v", t)
}

func compareOpFromProto(op pb.CompareOp) (kv.CompareOp, error) {
	switch op {
	case pb.CompareOp_COMPARE_OP_EQUAL:
		return kv.CompareEqual, nil
	case pb.CompareOp_COMPARE_OP_NOT_EQUAL:
		return kv.CompareNotEqual, nil
	case pb.CompareOp_COMPARE_OP_LESS:
		return kv.CompareLess, nil
	case pb.CompareOp_COMPARE_OP_GREATER:
		return kv.CompareGreater, nil
	}
	return 0, fmt.Errorf("unknown compare op %v", op)
}

func txnOpTypeFromProto(t pb.TxnOpType) (kv.TxnOpType, error) {
	switch t {
	case pb.TxnOpType_TXN_OP_GET:
		return kv.TxnOpGet, nil
	case pb.TxnOpType_TXN_OP_RANGE:
		return kv.TxnOpRange, nil
	case pb.TxnOpType_TXN_OP_PUT:
		return kv.TxnOpPut, nil
	case pb.TxnOpType_TXN_OP_DELETE:
		return kv.TxnOpDelete, nil
	}
	return 0, fmt.Errorf("unknown txn op type %v", t)
}

func txnOpTypeToProto(t kv.TxnOpType) pb.TxnOpType {
	switch t {
	case kv.TxnOpGet:
		return pb.TxnOpType_TXN_OP_GET
	case kv.TxnOpRange:
		return pb.TxnOpType_TXN_OP_RANGE
	case kv.TxnOpPut:
		return pb.TxnOpType_TXN_OP_PUT
	case kv.TxnOpDelete:
		return pb.TxnOpType_TXN_OP_DELETE
	}
	return pb.TxnOpType_TXN_OP_GET
}

func txnOpsFromProto(ops []*pb.TxnOp, allowWrites bool) ([]kv.TxnOp, error) {
	out := make([]kv.TxnOp, 0, len(ops))
	for _, op := range ops {
		if op == nil {
			return nil, errors.New("nil txn op")
		}
		typ, err := txnOpTypeFromProto(op.Type)
		if err != nil {
			return nil, err
		}
		if !allowWrites && (typ == kv.TxnOpPut || typ == kv.TxnOpDelete) {
			return nil, fmt.Errorf("%w: op type %v", kv.ErrReadOnlyTxn, op.Type)
		}
		if (typ == kv.TxnOpGet || typ == kv.TxnOpPut || typ == kv.TxnOpDelete) && op.Key == "" {
			return nil, fmt.Errorf("txn op %v requires a key", op.Type)
		}
		if op.Limit > 1<<31-1 {
			return nil, errors.New("txn range limit too large")
		}
		out = append(out, kv.TxnOp{
			Type:     typ,
			Key:      op.Key,
			Value:    op.Value,
			Prefix:   op.Prefix,
			StartKey: op.StartKey,
			EndKey:   op.EndKey,
			Limit:    int(op.Limit),
		})
	}
	return out, nil
}

func txnFromProto(req *pb.TxnRequest) (*kv.Txn, error) {
	txn := &kv.Txn{}
	for _, c := range req.Compare {
		if c == nil {
			return nil, errors.New("nil compare")
		}
		if c.Key == "" {
			return nil, errors.New("compare requires a key")
		}
		target, err := compareTargetFromProto(c.Target)
		if err != nil {
			return nil, err
		}
		op, err := compareOpFromProto(c.Op)
		if err != nil {
			return nil, err
		}
		if target == kv.CompareExists && op != kv.CompareEqual && op != kv.CompareNotEqual {
			return nil, errors.New("exists compare only supports = and !=")
		}
		txn.Compare = append(txn.Compare, kv.Compare{
			Key:        c.Key,
			Target:     target,
			Op:         op,
			IntValue:   c.IntValue,
			BytesValue: c.BytesValue,
			Exists:     c.Exists,
		})
	}
	var err error
	if txn.Then, err = txnOpsFromProto(req.ThenOps, true); err != nil {
		return nil, err
	}
	if txn.Else, err = txnOpsFromProto(req.ElseOps, true); err != nil {
		return nil, err
	}
	return txn, nil
}

func txnResultsToProto(rs []kv.TxnOpResult) []*pb.TxnOpResult {
	out := make([]*pb.TxnOpResult, len(rs))
	for i, r := range rs {
		pr := &pb.TxnOpResult{
			Type:    txnOpTypeToProto(r.Type),
			Key:     r.Key,
			Found:   r.Found,
			Deleted: r.Deleted,
			Items:   itemsToProto(r.Items),
		}
		if r.Type == kv.TxnOpGet && r.Found {
			pr.Kv = &pb.KeyValue{
				Key:            r.Key,
				Value:          r.Version.Value,
				CreateRevision: r.Version.CreateRev,
				ModRevision:    r.Version.ModRev,
				Version:        r.Version.Version,
			}
		}
		out[i] = pr
	}
	return out
}

// Txn proposes an atomic etcd-style transaction as a single Raft entry.
func (s *Server) Txn(ctx context.Context, req *pb.TxnRequest) (*pb.TxnResponse, error) {
	s.reqTxnTotal.Add(1)
	txn, err := txnFromProto(req)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	res, err := s.proposeCommand(ctx, kv.Command{
		Op:       kv.OpTxn,
		ClientID: req.ClientId,
		SeqNum:   req.SeqNum,
		Txn:      txn,
	})
	if isRetryableLeaderErr(err) {
		s.reqNotLeader.Add(1)
		return &pb.TxnResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
	}
	if err != nil {
		return nil, writeStatusError(err)
	}
	resp := &pb.TxnResponse{Duplicate: res.Duplicate, Revision: res.Revision}
	if res.Txn != nil {
		resp.Succeeded = res.Txn.Succeeded
		resp.Revision = res.Txn.Revision
		resp.Responses = txnResultsToProto(res.Txn.Responses)
	}
	return resp, nil
}

// ReadTxn runs read-only operations atomically at one revision.
// revision 0 is a linearizable latest read (ReadIndex) unless stale is set.
// A historical revision is served after the same confirmation, so it never
// observes a revision newer than the committed state confirmed by ReadIndex.
func (s *Server) ReadTxn(ctx context.Context, req *pb.ReadTxnRequest) (*pb.ReadTxnResponse, error) {
	s.reqReadTxnTotal.Add(1)
	ops, err := txnOpsFromProto(req.Ops, false)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if req.Stale {
		s.reqStaleRead.Add(1)
	} else if err := s.waitLinearizableRead(ctx); err != nil {
		if isRetryableLeaderErr(err) {
			s.reqNotLeader.Add(1)
			return &pb.ReadTxnResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
		}
		return nil, err
	}
	tr, err := s.kvStore.ReadTxn(req.Revision, ops)
	if err != nil {
		return nil, mvccStatusError(err)
	}
	return &pb.ReadTxnResponse{Revision: tr.Revision, Responses: txnResultsToProto(tr.Responses)}, nil
}

// Compact proposes a replicated MVCC compaction up to revision.
func (s *Server) Compact(ctx context.Context, req *pb.CompactRequest) (*pb.CompactResponse, error) {
	s.reqCompactTotal.Add(1)
	if req.Revision == 0 {
		return nil, status.Error(codes.InvalidArgument, "compact revision must be > 0")
	}
	res, err := s.proposeCommand(ctx, kv.Command{
		Op:         kv.OpCompact,
		ClientID:   req.ClientId,
		SeqNum:     req.SeqNum,
		CompactRev: req.Revision,
	})
	if isRetryableLeaderErr(err) {
		s.reqNotLeader.Add(1)
		return &pb.CompactResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
	}
	if err != nil {
		return nil, writeStatusError(err)
	}
	if !res.Compacted {
		if req.Revision > res.Revision {
			return nil, status.Errorf(codes.OutOfRange, "kv: requested revision is in the future: %d > %d", req.Revision, res.Revision)
		}
		return nil, status.Errorf(codes.OutOfRange, "kv: requested revision has been compacted: %d < %d", req.Revision, res.CompactedRev)
	}
	return &pb.CompactResponse{
		Compacted:         true,
		CompactedRevision: res.CompactedRev,
		Revision:          res.Revision,
		Duplicate:         res.Duplicate,
	}, nil
}
