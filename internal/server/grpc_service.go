package server

import (
	"context"
	"errors"
	"io"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const snapshotChunkEntries = 500

// GRPCService implements cachev1.CacheServiceServer backed by Storage and LeaseManager.
type GRPCService struct {
	cachev1.UnimplementedCacheServiceServer
	storage *Storage
	leases  *LeaseManager
}

// NewGRPCService constructs a GRPCService and wires Storage's MetaIndex event hook
// into the LeaseManager.
func NewGRPCService(storage *Storage, leases *LeaseManager) *GRPCService {
	storage.MetaIndex().SetEventRecorder(leases.RecordEvent)
	return &GRPCService{
		storage: storage,
		leases:  leases,
	}
}

func (s *GRPCService) GetSnapshot(req *cachev1.GetSnapshotRequest, stream cachev1.CacheService_GetSnapshotServer) error {
	seq, entries, err := s.storage.Snapshot(req.GetMounts())
	if err != nil {
		return err
	}
	instanceID := s.leases.ServerInstanceID()
	if len(entries) == 0 {
		return stream.Send(&cachev1.GetSnapshotChunk{
			ServerInstanceId: instanceID,
			CurrentSeq:       seq,
		})
	}
	for i := 0; i < len(entries); i += snapshotChunkEntries {
		end := i + snapshotChunkEntries
		if end > len(entries) {
			end = len(entries)
		}
		if err := stream.Send(&cachev1.GetSnapshotChunk{
			ServerInstanceId: instanceID,
			CurrentSeq:       seq,
			Entries:          entries[i:end],
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *GRPCService) Watch(stream cachev1.CacheService_WatchServer) error {
	firstMsg, err := stream.Recv()
	if err != nil {
		return err
	}
	reg := firstMsg.GetRegister()
	if reg == nil {
		return status.Error(codes.InvalidArgument, "first Watch message must be RegisterRequest")
	}

	if len(reg.Mounts) > 0 {
		if _, _, err := s.storage.Snapshot(reg.Mounts); err != nil {
			return err
		}
	}

	sess, regResp, fullResync := s.leases.Register(reg)
	if fullResync != nil {
		return stream.Send(&cachev1.WatchServerMsg{
			Payload: &cachev1.WatchServerMsg_FullResync{FullResync: fullResync},
		})
	}
	defer s.leases.UnregisterSession(sess.id)

	if err := stream.Send(&cachev1.WatchServerMsg{
		Payload: &cachev1.WatchServerMsg_Registered{Registered: regResp},
	}); err != nil {
		return err
	}

	recvErrCh := make(chan error, 1)
	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				recvErrCh <- err
				return
			}
			switch p := msg.Payload.(type) {
			case *cachev1.WatchClientMsg_Heartbeat:
				hb := p.Heartbeat
				ack, err := s.leases.HandleHeartbeat(hb.GetSessionId(), hb.GetTimestampNs())
				if err != nil {
					recvErrCh <- err
					return
				}
				select {
				case sess.sendCh <- &cachev1.WatchServerMsg{
					Payload: &cachev1.WatchServerMsg_HeartbeatAck{HeartbeatAck: ack},
				}:
				case <-sess.doneCh:
					return
				default:
				}
			case *cachev1.WatchClientMsg_Ack:
				ack := p.Ack
				if err := s.leases.HandleAck(ack.GetSessionId(), ack.GetSeq()); err != nil {
					recvErrCh <- err
					return
				}
			case *cachev1.WatchClientMsg_Register:
				recvErrCh <- status.Error(codes.InvalidArgument, "unexpected duplicate RegisterRequest")
				return
			default:
				recvErrCh <- status.Error(codes.InvalidArgument, "empty WatchClientMsg payload")
				return
			}
		}
	}()

	ctx := stream.Context()
	for {
		select {
		case msg := <-sess.sendCh:
			if err := stream.Send(msg); err != nil {
				return err
			}
		case <-sess.doneCh:
			return status.Error(codes.Canceled, "session lease terminated")
		case err := <-recvErrCh:
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (s *GRPCService) GetFile(req *cachev1.GetFileRequest, stream cachev1.CacheService_GetFileServer) error {
	return s.storage.GetFile(stream.Context(), req.GetMount(), req.GetPath(), defaultChunkSize, stream.Send)
}

type putStreamReader struct {
	stream cachev1.CacheService_PutFileServer
	buf    []byte
}

func (r *putStreamReader) Read(p []byte) (int, error) {
	for len(r.buf) == 0 {
		msg, err := r.stream.Recv()
		if err != nil {
			return 0, err
		}
		switch payload := msg.Payload.(type) {
		case *cachev1.PutFileChunk_Data:
			r.buf = payload.Data
		case *cachev1.PutFileChunk_Header:
			return 0, status.Error(codes.InvalidArgument, "unexpected duplicate PutFileHeader")
		default:
			return 0, status.Error(codes.InvalidArgument, "empty PutFileChunk payload")
		}
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

func (s *GRPCService) PutFile(stream cachev1.CacheService_PutFileServer) error {
	firstMsg, err := stream.Recv()
	if err != nil {
		return err
	}
	hdr := firstMsg.GetHeader()
	if hdr == nil {
		return status.Error(codes.InvalidArgument, "first PutFileChunk must contain PutFileHeader")
	}

	reader := &putStreamReader{stream: stream}
	entry, ev, err := s.storage.PutFile(
		stream.Context(),
		hdr.GetSessionId(),
		hdr.GetMount(),
		hdr.GetPath(),
		hdr.GetMode(),
		hdr.GetSetMtime(),
		hdr.GetMtimeNs(),
		hdr.GetExclusive(),
		reader,
	)
	if err != nil {
		s.leases.WaitForSessionCatchUp(stream.Context(), hdr.GetSessionId())
		return err
	}

	s.leases.WaitForBarrier(stream.Context(), hdr.GetSessionId(), ev)
	return stream.SendAndClose(&cachev1.PutFileResponse{
		Entry: entry,
		Seq:   ev.GetSeq(),
	})
}

func (s *GRPCService) CreateFile(ctx context.Context, req *cachev1.CreateFileRequest) (*cachev1.MutationResponse, error) {
	entry, ev, err := s.storage.CreateFile(ctx, req.GetSessionId(), req.GetMount(), req.GetPath(), req.GetMode(), req.GetExclusive())
	if err != nil {
		s.leases.WaitForSessionCatchUp(ctx, req.GetSessionId())
		return nil, err
	}
	s.leases.WaitForBarrier(ctx, req.GetSessionId(), ev)
	return &cachev1.MutationResponse{Entry: entry, Seq: ev.GetSeq()}, nil
}

func (s *GRPCService) Unlink(ctx context.Context, req *cachev1.UnlinkRequest) (*cachev1.MutationResponse, error) {
	ev, err := s.storage.Unlink(ctx, req.GetSessionId(), req.GetMount(), req.GetPath())
	if err != nil {
		s.leases.WaitForSessionCatchUp(ctx, req.GetSessionId())
		return nil, err
	}
	s.leases.WaitForBarrier(ctx, req.GetSessionId(), ev)
	return &cachev1.MutationResponse{Seq: ev.GetSeq()}, nil
}

func (s *GRPCService) Mkdir(ctx context.Context, req *cachev1.MkdirRequest) (*cachev1.MutationResponse, error) {
	entry, ev, err := s.storage.Mkdir(ctx, req.GetSessionId(), req.GetMount(), req.GetPath(), req.GetMode())
	if err != nil {
		s.leases.WaitForSessionCatchUp(ctx, req.GetSessionId())
		return nil, err
	}
	s.leases.WaitForBarrier(ctx, req.GetSessionId(), ev)
	return &cachev1.MutationResponse{Entry: entry, Seq: ev.GetSeq()}, nil
}

func (s *GRPCService) Rmdir(ctx context.Context, req *cachev1.RmdirRequest) (*cachev1.MutationResponse, error) {
	ev, err := s.storage.Rmdir(ctx, req.GetSessionId(), req.GetMount(), req.GetPath())
	if err != nil {
		s.leases.WaitForSessionCatchUp(ctx, req.GetSessionId())
		return nil, err
	}
	s.leases.WaitForBarrier(ctx, req.GetSessionId(), ev)
	return &cachev1.MutationResponse{Seq: ev.GetSeq()}, nil
}

func (s *GRPCService) Rename(ctx context.Context, req *cachev1.RenameRequest) (*cachev1.MutationResponse, error) {
	entry, ev, err := s.storage.Rename(ctx, req.GetSessionId(), req.GetMount(), req.GetOldPath(), req.GetNewPath())
	if err != nil {
		s.leases.WaitForSessionCatchUp(ctx, req.GetSessionId())
		return nil, err
	}
	s.leases.WaitForBarrier(ctx, req.GetSessionId(), ev)
	return &cachev1.MutationResponse{Entry: entry, Seq: ev.GetSeq()}, nil
}

func (s *GRPCService) Truncate(ctx context.Context, req *cachev1.TruncateRequest) (*cachev1.MutationResponse, error) {
	entry, ev, err := s.storage.Truncate(ctx, req.GetSessionId(), req.GetMount(), req.GetPath(), req.GetSize())
	if err != nil {
		s.leases.WaitForSessionCatchUp(ctx, req.GetSessionId())
		return nil, err
	}
	s.leases.WaitForBarrier(ctx, req.GetSessionId(), ev)
	return &cachev1.MutationResponse{Entry: entry, Seq: ev.GetSeq()}, nil
}

func (s *GRPCService) SetAttr(ctx context.Context, req *cachev1.SetAttrRequest) (*cachev1.MutationResponse, error) {
	entry, ev, err := s.storage.SetAttr(ctx, req.GetSessionId(), req.GetMount(), req.GetPath(), req.GetSetMode(), req.GetMode(), req.GetSetMtime(), req.GetMtimeNs())
	if err != nil {
		s.leases.WaitForSessionCatchUp(ctx, req.GetSessionId())
		return nil, err
	}
	s.leases.WaitForBarrier(ctx, req.GetSessionId(), ev)
	return &cachev1.MutationResponse{Entry: entry, Seq: ev.GetSeq()}, nil
}

func (s *GRPCService) Symlink(ctx context.Context, req *cachev1.SymlinkRequest) (*cachev1.MutationResponse, error) {
	entry, ev, err := s.storage.Symlink(ctx, req.GetSessionId(), req.GetMount(), req.GetPath(), req.GetTarget())
	if err != nil {
		s.leases.WaitForSessionCatchUp(ctx, req.GetSessionId())
		return nil, err
	}
	s.leases.WaitForBarrier(ctx, req.GetSessionId(), ev)
	return &cachev1.MutationResponse{Entry: entry, Seq: ev.GetSeq()}, nil
}
