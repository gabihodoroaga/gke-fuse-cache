package fusefs

import (
	"context"
	"errors"
	"path"
	"sync"
	"syscall"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/client"
	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

type readFileHandle struct {
	mount *MountFS
	data  []byte
	entry *cachev1.MetaEntry
}

var (
	_ fs.FileReader    = (*readFileHandle)(nil)
	_ fs.FileGetattrer = (*readFileHandle)(nil)
)

func (h *readFileHandle) Read(_ context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if off < 0 {
		return nil, syscall.EINVAL
	}
	if off >= int64(len(h.data)) {
		return fuse.ReadResultData(nil), 0
	}
	end := off + int64(len(dest))
	if end > int64(len(h.data)) {
		end = int64(len(h.data))
	}
	return fuse.ReadResultData(h.data[off:end]), 0
}

func (h *readFileHandle) Getattr(_ context.Context, out *fuse.AttrOut) syscall.Errno {
	h.mount.fillAttr(h.entry, &out.Attr)
	h.mount.applyAttrTimeout(out)
	return 0
}

type writeFileHandle struct {
	mount      *MountFS
	mu         sync.Mutex
	path       string
	buf        []byte
	reserved   int64
	dirty      bool
	appendMode bool
	mode       uint32
	setMtime   bool
	mtimeNs    int64
	entry      *cachev1.MetaEntry
}

var (
	_ fs.FileReader    = (*writeFileHandle)(nil)
	_ fs.FileWriter    = (*writeFileHandle)(nil)
	_ fs.FileFlusher   = (*writeFileHandle)(nil)
	_ fs.FileFsyncer   = (*writeFileHandle)(nil)
	_ fs.FileReleaser  = (*writeFileHandle)(nil)
	_ fs.FileGetattrer = (*writeFileHandle)(nil)
)

func newWriteFileHandle(
	mount *MountFS,
	relPath string,
	entry *cachev1.MetaEntry,
	mode uint32,
	flags uint32,
	initial []byte,
	dirty bool,
) *writeFileHandle {
	return &writeFileHandle{
		mount:      mount,
		path:       relPath,
		buf:        initial,
		reserved:   int64(len(initial)),
		dirty:      dirty,
		appendMode: (flags & uint32(syscall.O_APPEND)) != 0,
		mode:       mode,
		entry:      entry,
	}
}

func (h *writeFileHandle) currentSize() (uint64, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.dirty {
		return 0, false
	}
	return uint64(len(h.buf)), true
}

func (h *writeFileHandle) isDirty() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.dirty
}

func (h *writeFileHandle) updateAttr(setMode bool, mode uint32, setMtime bool, mtimeNs int64) {
	h.mu.Lock()
	if setMode {
		h.mode = mode & 0o7777
	}
	if setMtime {
		h.setMtime = true
		h.mtimeNs = mtimeNs
	}
	h.mu.Unlock()
}

func (h *writeFileHandle) truncateAndCommitLocked(ctx context.Context, size uint64) (*cachev1.MetaEntry, syscall.Errno) {
	if size > uint64(h.mount.cfg.MaxFileSize) {
		return nil, syscall.EFBIG
	}

	wasDirty := h.dirty
	newLen := int(size)

	switch {
	case newLen == 0:
		if h.reserved > 0 {
			h.mount.client.ReleaseDirtyBytes(h.reserved)
			h.reserved = 0
		}
		h.buf = nil
	case newLen < len(h.buf):
		shrunk := make([]byte, newLen)
		copy(shrunk, h.buf[:newLen])
		h.buf = shrunk
		if excess := h.reserved - int64(newLen); excess > 0 {
			h.mount.client.ReleaseDirtyBytes(excess)
			h.reserved -= excess
		}
	case newLen > len(h.buf):
		delta := int64(newLen) - h.reserved
		if delta > 0 {
			if err := h.mount.client.AcquireDirtyBytes(delta); err != nil {
				return nil, client.ToErrno(err)
			}
			h.reserved += delta
		}
		grown := make([]byte, newLen)
		copy(grown, h.buf)
		h.buf = grown
	}

	var (
		entry *cachev1.MetaEntry
		err   error
	)
	if wasDirty {
		entry, err = h.mount.client.PutFile(ctx, h.mount.export, h.path, h.buf, h.mode, h.setMtime, h.mtimeNs, false)
	} else {
		entry, err = h.mount.client.Truncate(ctx, h.mount.export, h.path, size)
	}
	if err != nil {
		return nil, client.ToErrno(err)
	}

	h.dirty = false
	h.setMtime = false
	h.entry = entry
	return entry, 0
}

func (h *writeFileHandle) syncTruncatedLocked(buf []byte, entry *cachev1.MetaEntry) syscall.Errno {
	newLen := len(buf)
	if newLen == 0 {
		if h.reserved > 0 {
			h.mount.client.ReleaseDirtyBytes(h.reserved)
			h.reserved = 0
		}
		h.buf = nil
	} else {
		delta := int64(newLen) - h.reserved
		if delta > 0 {
			if err := h.mount.client.AcquireDirtyBytes(delta); err != nil {
				return client.ToErrno(err)
			}
			h.reserved += delta
		} else if delta < 0 {
			h.mount.client.ReleaseDirtyBytes(-delta)
			h.reserved += delta
		}
		copied := make([]byte, newLen)
		copy(copied, buf)
		h.buf = copied
	}
	h.dirty = false
	h.setMtime = false
	if entry != nil {
		h.entry = entry
	}
	return 0
}

func (h *writeFileHandle) Read(_ context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if off < 0 {
		return nil, syscall.EINVAL
	}
	h.mu.Lock()
	defer h.mu.Unlock()

	if off >= int64(len(h.buf)) {
		return fuse.ReadResultData(nil), 0
	}
	end := off + int64(len(dest))
	if end > int64(len(h.buf)) {
		end = int64(len(h.buf))
	}
	snap := make([]byte, end-off)
	copy(snap, h.buf[off:end])
	return fuse.ReadResultData(snap), 0
}

func (h *writeFileHandle) Write(_ context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	if off < 0 {
		return 0, syscall.EINVAL
	}
	h.mu.Lock()
	defer h.mu.Unlock()

	writeOff := off
	if h.appendMode {
		writeOff = int64(len(h.buf))
	}
	end := writeOff + int64(len(data))
	if end > int64(h.mount.cfg.MaxFileSize) {
		return 0, syscall.EFBIG
	}

	if end > h.reserved {
		delta := end - h.reserved
		if err := h.mount.client.AcquireDirtyBytes(delta); err != nil {
			return 0, client.ToErrno(err)
		}
		h.reserved += delta
	}

	if end > int64(cap(h.buf)) {
		newCap := int(end)
		if newCap < len(h.buf)*2 {
			newCap = len(h.buf) * 2
		}
		if newCap > int(h.mount.cfg.MaxFileSize) {
			newCap = int(h.mount.cfg.MaxFileSize)
		}
		grown := make([]byte, end, newCap)
		copy(grown, h.buf)
		h.buf = grown
	} else if end > int64(len(h.buf)) {
		oldLen := len(h.buf)
		h.buf = h.buf[:end]
		clear(h.buf[oldLen:end])
	}

	copy(h.buf[writeOff:end], data)
	h.dirty = true
	h.setMtime = false
	return uint32(len(data)), 0
}

func (h *writeFileHandle) Flush(ctx context.Context) syscall.Errno {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.flushLocked(ctx)
}

func (h *writeFileHandle) Fsync(ctx context.Context, _ uint32) syscall.Errno {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.flushLocked(ctx)
}

func (h *writeFileHandle) flushLocked(ctx context.Context) syscall.Errno {
	if !h.dirty {
		return 0
	}
	entry, err := h.mount.client.PutFile(ctx, h.mount.export, h.path, h.buf, h.mode, h.setMtime, h.mtimeNs, false)
	if err != nil && errors.Is(err, syscall.ENOENT) {
		if parentRel := path.Dir(h.path); parentRel != "" && parentRel != "." {
			if healErr := h.mount.ensureDirChain(ctx, parentRel); healErr == nil {
				entry, err = h.mount.client.PutFile(ctx, h.mount.export, h.path, h.buf, h.mode, h.setMtime, h.mtimeNs, false)
			}
		}
	}
	if err != nil {
		return client.ToErrno(err)
	}
	h.dirty = false
	h.entry = entry
	return 0
}

func (h *writeFileHandle) Release(_ context.Context) syscall.Errno {
	h.mu.Lock()
	if h.dirty {
		ctx, cancel := context.WithTimeout(context.Background(), h.mount.cfg.RPCTimeout)
		_ = h.flushLocked(ctx)
		cancel()
	}
	if h.reserved > 0 {
		h.mount.client.ReleaseDirtyBytes(h.reserved)
		h.reserved = 0
	}
	h.buf = nil
	h.mu.Unlock()

	h.mount.unregisterWriteHandle(h)
	return 0
}

func (h *writeFileHandle) Getattr(_ context.Context, out *fuse.AttrOut) syscall.Errno {
	h.mu.Lock()
	entry := h.entry
	size := uint64(len(h.buf))
	dirty := h.dirty
	h.mu.Unlock()

	if entry == nil {
		return syscall.ENOENT
	}
	h.mount.fillAttr(entry, &out.Attr)
	if dirty {
		out.Size = size
		out.Blocks = (size + 511) / 512
	}
	h.mount.applyAttrTimeout(out)
	return 0
}
