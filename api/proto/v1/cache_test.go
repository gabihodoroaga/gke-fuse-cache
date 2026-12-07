package cachev1

import (
	"testing"

	"google.golang.org/protobuf/proto"
)

func TestProtoRoundTrip(t *testing.T) {
	sampleMeta := &MetaEntry{
		Mount:         "img",
		Path:          "p/1/2/12.jpg",
		Ino:           4201,
		Size:          32768,
		Mode:          0o100644,
		MtimeNs:       1732700000123456789,
		IsDir:         false,
		IsSymlink:     false,
		SymlinkTarget: "",
		Version:       7,
	}

	dirMeta := &MetaEntry{
		Mount:   "var-cache",
		Path:    "prod_old",
		Ino:     9001,
		Size:    4096,
		Mode:    0o040755,
		MtimeNs: 1732700001000000000,
		IsDir:   true,
		Version: 3,
	}

	symlinkMeta := &MetaEntry{
		Mount:         "modules",
		Path:          "current",
		Ino:           9002,
		Size:          12,
		Mode:          0o120777,
		MtimeNs:       1732700002000000000,
		IsSymlink:     true,
		SymlinkTarget: "releases/v2",
		Version:       1,
	}

	// Test every RPC request/response message type.
	rpcMessages := []struct {
		name string
		msg  proto.Message
		dest func() proto.Message
	}{
		{
			name: "GetSnapshotRequest",
			msg:  &GetSnapshotRequest{Mounts: []string{"img", "var-cache"}},
			dest: func() proto.Message { return &GetSnapshotRequest{} },
		},
		{
			name: "GetSnapshotChunk",
			msg: &GetSnapshotChunk{
				ServerInstanceId: "srv-uuid-1",
				CurrentSeq:       105,
				Entries:          []*MetaEntry{sampleMeta, dirMeta, symlinkMeta},
			},
			dest: func() proto.Message { return &GetSnapshotChunk{} },
		},
		{
			name: "WatchClientMsg_Register",
			msg: &WatchClientMsg{
				Payload: &WatchClientMsg_Register{
					Register: &RegisterRequest{
						ClientId:             "prestashop-pod-1",
						Mounts:               []string{"img", "upload"},
						PrevServerInstanceId: "srv-uuid-1",
						LastSeq:              99,
					},
				},
			},
			dest: func() proto.Message { return &WatchClientMsg{} },
		},
		{
			name: "WatchClientMsg_Heartbeat",
			msg: &WatchClientMsg{
				Payload: &WatchClientMsg_Heartbeat{
					Heartbeat: &HeartbeatRequest{
						SessionId:   "sess-1",
						TimestampNs: 1732700005000000000,
					},
				},
			},
			dest: func() proto.Message { return &WatchClientMsg{} },
		},
		{
			name: "WatchClientMsg_Ack",
			msg: &WatchClientMsg{
				Payload: &WatchClientMsg_Ack{
					Ack: &InvalidationAck{
						SessionId: "sess-1",
						Seq:       106,
					},
				},
			},
			dest: func() proto.Message { return &WatchClientMsg{} },
		},
		{
			name: "WatchServerMsg_Registered",
			msg: &WatchServerMsg{
				Payload: &WatchServerMsg_Registered{
					Registered: &RegisteredResponse{
						SessionId:        "sess-1",
						ServerInstanceId: "srv-uuid-1",
						CurrentSeq:       105,
						ReplayCount:      6,
						ServerVersion:    "1.0.3",
						ServerCommit:     "81e69ca",
					},
				},
			},
			dest: func() proto.Message { return &WatchServerMsg{} },
		},
		{
			name: "WatchServerMsg_FullResync",
			msg: &WatchServerMsg{
				Payload: &WatchServerMsg_FullResync{
					FullResync: &FullResyncRequired{
						ServerInstanceId: "srv-uuid-2",
						CurrentSeq:       1,
						Reason:           "server_restarted",
					},
				},
			},
			dest: func() proto.Message { return &WatchServerMsg{} },
		},
		{
			name: "WatchServerMsg_HeartbeatAck",
			msg: &WatchServerMsg{
				Payload: &WatchServerMsg_HeartbeatAck{
					HeartbeatAck: &HeartbeatAck{
						TimestampNs: 1732700005000000000,
						CurrentSeq:  106,
					},
				},
			},
			dest: func() proto.Message { return &WatchServerMsg{} },
		},
		{
			name: "GetFileRequest",
			msg:  &GetFileRequest{Mount: "img", Path: "p/1/2/12.jpg"},
			dest: func() proto.Message { return &GetFileRequest{} },
		},
		{
			name: "GetFileChunk",
			msg:  &GetFileChunk{Entry: sampleMeta, Data: []byte("jpeg-bytes")},
			dest: func() proto.Message { return &GetFileChunk{} },
		},
		{
			name: "PutFileChunk_Header",
			msg: &PutFileChunk{
				Payload: &PutFileChunk_Header{
					Header: &PutFileHeader{
						SessionId:    "sess-1",
						Mount:        "img",
						Path:         "p/1/2/12.jpg",
						Mode:         0o644,
						MtimeNs:      1732700000000000000,
						SetMtime:     true,
						Exclusive:    false,
						ExpectedSize: 1024,
					},
				},
			},
			dest: func() proto.Message { return &PutFileChunk{} },
		},
		{
			name: "PutFileChunk_Data",
			msg: &PutFileChunk{
				Payload: &PutFileChunk_Data{Data: []byte("chunk-payload")},
			},
			dest: func() proto.Message { return &PutFileChunk{} },
		},
		{
			name: "PutFileResponse",
			msg:  &PutFileResponse{Entry: sampleMeta, Seq: 107},
			dest: func() proto.Message { return &PutFileResponse{} },
		},
		{
			name: "CreateFileRequest",
			msg:  &CreateFileRequest{SessionId: "sess-1", Mount: "img", Path: "new.tmp", Mode: 0o644, Exclusive: true},
			dest: func() proto.Message { return &CreateFileRequest{} },
		},
		{
			name: "UnlinkRequest",
			msg:  &UnlinkRequest{SessionId: "sess-1", Mount: "img", Path: "old.jpg"},
			dest: func() proto.Message { return &UnlinkRequest{} },
		},
		{
			name: "MkdirRequest",
			msg:  &MkdirRequest{SessionId: "sess-1", Mount: "var-cache", Path: "prod/twig", Mode: 0o755},
			dest: func() proto.Message { return &MkdirRequest{} },
		},
		{
			name: "RmdirRequest",
			msg:  &RmdirRequest{SessionId: "sess-1", Mount: "var-cache", Path: "prod/twig"},
			dest: func() proto.Message { return &RmdirRequest{} },
		},
		{
			name: "RenameRequest",
			msg:  &RenameRequest{SessionId: "sess-1", Mount: "var-cache", OldPath: "prod", NewPath: "prod_old"},
			dest: func() proto.Message { return &RenameRequest{} },
		},
		{
			name: "TruncateRequest",
			msg:  &TruncateRequest{SessionId: "sess-1", Mount: "upload", Path: "log.txt", Size: 512},
			dest: func() proto.Message { return &TruncateRequest{} },
		},
		{
			name: "SetAttrRequest",
			msg: &SetAttrRequest{
				SessionId: "sess-1",
				Mount:     "img",
				Path:      "p/1/2/12.jpg",
				SetMode:   true,
				Mode:      0o640,
				SetMtime:  true,
				MtimeNs:   1732700009000000000,
			},
			dest: func() proto.Message { return &SetAttrRequest{} },
		},
		{
			name: "SymlinkRequest",
			msg:  &SymlinkRequest{SessionId: "sess-1", Mount: "modules", Path: "current", Target: "releases/v2"},
			dest: func() proto.Message { return &SymlinkRequest{} },
		},
		{
			name: "MutationResponse",
			msg:  &MutationResponse{Entry: sampleMeta, Seq: 108},
			dest: func() proto.Message { return &MutationResponse{} },
		},
	}

	for _, tc := range rpcMessages {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := proto.Marshal(tc.msg)
			if err != nil {
				t.Fatalf("marshal %s: %v", tc.name, err)
			}
			got := tc.dest()
			if err := proto.Unmarshal(raw, got); err != nil {
				t.Fatalf("unmarshal %s: %v", tc.name, err)
			}
			if !proto.Equal(tc.msg, got) {
				t.Fatalf("round-trip mismatch for %s:\ngot:  %v\nwant: %v", tc.name, got, tc.msg)
			}
		})
	}

	// Test every InvalidationEvent variant wrapped inside WatchServerMsg.
	invalidationVariants := []struct {
		name  string
		event *InvalidationEvent
	}{
		{
			name: "PUT",
			event: &InvalidationEvent{
				Seq: 1, Kind: InvalidationKind_INVALIDATION_KIND_PUT,
				Mount: "img", Path: "p/1/2/12.jpg", Entry: sampleMeta, OriginSessionId: "sess-1",
			},
		},
		{
			name: "CREATE",
			event: &InvalidationEvent{
				Seq: 2, Kind: InvalidationKind_INVALIDATION_KIND_CREATE,
				Mount: "img", Path: "p/1/2/empty.tmp", Entry: sampleMeta, OriginSessionId: "sess-1",
			},
		},
		{
			name: "UNLINK",
			event: &InvalidationEvent{
				Seq: 3, Kind: InvalidationKind_INVALIDATION_KIND_UNLINK,
				Mount: "img", Path: "p/1/2/12.jpg", OriginSessionId: "sess-1",
			},
		},
		{
			name: "MKDIR",
			event: &InvalidationEvent{
				Seq: 4, Kind: InvalidationKind_INVALIDATION_KIND_MKDIR,
				Mount: "var-cache", Path: "prod", Entry: dirMeta, OriginSessionId: "sess-1",
			},
		},
		{
			name: "RMDIR",
			event: &InvalidationEvent{
				Seq: 5, Kind: InvalidationKind_INVALIDATION_KIND_RMDIR,
				Mount: "var-cache", Path: "prod_old", OriginSessionId: "sess-1",
			},
		},
		{
			name: "RENAME_FILE",
			event: &InvalidationEvent{
				Seq: 6, Kind: InvalidationKind_INVALIDATION_KIND_RENAME_FILE,
				Mount: "img", Path: "p/1/2/12.jpg.tmp", NewPath: "p/1/2/12.jpg",
				Entry: sampleMeta, ReplacedTarget: true, OriginSessionId: "sess-1",
			},
		},
		{
			name: "RENAME_DIR",
			event: &InvalidationEvent{
				Seq: 7, Kind: InvalidationKind_INVALIDATION_KIND_RENAME_DIR,
				Mount: "var-cache", Path: "prod", NewPath: "prod_old",
				Entry: dirMeta, ReplacedTarget: false, OriginSessionId: "sess-1",
			},
		},
		{
			name: "SETATTR",
			event: &InvalidationEvent{
				Seq: 8, Kind: InvalidationKind_INVALIDATION_KIND_SETATTR,
				Mount: "img", Path: "p/1/2/12.jpg", Entry: sampleMeta, OriginSessionId: "sess-1",
			},
		},
		{
			name: "TRUNCATE",
			event: &InvalidationEvent{
				Seq: 9, Kind: InvalidationKind_INVALIDATION_KIND_TRUNCATE,
				Mount: "upload", Path: "log.txt", Entry: sampleMeta, OriginSessionId: "sess-1",
			},
		},
		{
			name: "SYMLINK",
			event: &InvalidationEvent{
				Seq: 10, Kind: InvalidationKind_INVALIDATION_KIND_SYMLINK,
				Mount: "modules", Path: "current", Entry: symlinkMeta, OriginSessionId: "sess-1",
			},
		},
	}

	for _, tc := range invalidationVariants {
		t.Run("InvalidationEvent_"+tc.name, func(t *testing.T) {
			wrapped := &WatchServerMsg{
				Payload: &WatchServerMsg_Event{Event: tc.event},
			}
			raw, err := proto.Marshal(wrapped)
			if err != nil {
				t.Fatalf("marshal %s: %v", tc.name, err)
			}
			var got WatchServerMsg
			if err := proto.Unmarshal(raw, &got); err != nil {
				t.Fatalf("unmarshal %s: %v", tc.name, err)
			}
			if !proto.Equal(wrapped, &got) {
				t.Fatalf("round-trip mismatch for InvalidationEvent %s:\ngot:  %v\nwant: %v", tc.name, &got, wrapped)
			}
		})
	}
}
