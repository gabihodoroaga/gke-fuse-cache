package fusefs

import (
	"context"
	"errors"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/client"
	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

// fuseNode implements hanwen/go-fuse/v2/fs node interfaces backed by client.Client.
type fuseNode struct {
	fs.Inode
	mount        *MountFS
	pathMu       sync.RWMutex
	fallbackPath string
	ver          atomic.Uint64
}

func newFuseNode(m *MountFS, rel string, ver uint64) *fuseNode {
	fn := &fuseNode{
		mount:        m,
		fallbackPath: rel,
	}
	fn.ver.Store(ver)
	return fn
}

var (
	_ fs.NodeLookuper   = (*fuseNode)(nil)
	_ fs.NodeGetattrer  = (*fuseNode)(nil)
	_ fs.NodeReaddirer  = (*fuseNode)(nil)
	_ fs.NodeOpener     = (*fuseNode)(nil)
	_ fs.NodeCreater    = (*fuseNode)(nil)
	_ fs.NodeUnlinker   = (*fuseNode)(nil)
	_ fs.NodeMkdirer    = (*fuseNode)(nil)
	_ fs.NodeRmdirer    = (*fuseNode)(nil)
	_ fs.NodeRenamer    = (*fuseNode)(nil)
	_ fs.NodeSetattrer  = (*fuseNode)(nil)
	_ fs.NodeSymlinker  = (*fuseNode)(nil)
	_ fs.NodeReadlinker = (*fuseNode)(nil)
	_ fs.NodeStatfser   = (*fuseNode)(nil)
)

func (n *fuseNode) relPath() (string, bool) {
	if n.mount != nil && n == n.mount.root {
		return "", false
	}
	p := n.Path(n.Root())
	if p == "." {
		return "", false
	}
	if strings.Contains(p, ".go-fuse.") {
		n.pathMu.RLock()
		fb := n.fallbackPath
		n.pathMu.RUnlock()
		return fb, true
	}
	n.pathMu.Lock()
	n.fallbackPath = p
	n.pathMu.Unlock()
	return p, false
}

func joinRel(parent, name string) string {
	if parent == "" {
		return name
	}
	return parent + "/" + name
}

func stableMode(entry *cachev1.MetaEntry) uint32 {
	if entry.IsDir {
		return syscall.S_IFDIR
	}
	if entry.IsSymlink {
		return syscall.S_IFLNK
	}
	return syscall.S_IFREG
}

func (m *MountFS) fillAttr(entry *cachev1.MetaEntry, out *fuse.Attr) {
	ino := entry.Ino
	if ino == 0 {
		ino = 1
	}
	size := entry.Size
	if !entry.IsDir && !entry.IsSymlink {
		if dirtySize, ok := m.dirtyFileSize(entry.Path); ok {
			size = dirtySize
		}
	}

	out.Ino = ino
	out.Size = size
	out.Mode = entry.Mode
	out.Uid = uint32(m.cfg.UID)
	out.Gid = uint32(m.cfg.GID)

	sec := uint64(entry.MtimeNs / 1e9)
	nsec := uint32(entry.MtimeNs % 1e9)
	if entry.MtimeNs < 0 {
		sec = 0
		nsec = 0
	}
	out.Mtime = sec
	out.Mtimensec = nsec
	out.Ctime = sec
	out.Ctimensec = nsec
	out.Atime = sec
	out.Atimensec = nsec

	if entry.IsDir {
		out.Nlink = 2
	} else {
		out.Nlink = 1
	}
	out.Blksize = 4096
	out.Blocks = (size + 511) / 512
}

func (m *MountFS) applyEntryTimeouts(out *fuse.EntryOut) {
	if m.cfg.DirectIO {
		out.SetEntryTimeout(0)
		out.SetAttrTimeout(0)
		return
	}
	out.SetEntryTimeout(m.cfg.EntryTimeout)
	out.SetAttrTimeout(m.cfg.AttrTimeout)
}

func (m *MountFS) applyAttrTimeout(out *fuse.AttrOut) {
	if m.cfg.DirectIO {
		out.SetTimeout(0)
		return
	}
	out.SetTimeout(m.cfg.AttrTimeout)
}

func (n *fuseNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	parentRel, orphaned := n.relPath()
	if orphaned {
		return nil, syscall.ENOENT
	}
	childRel := joinRel(parentRel, name)
	entry, err := n.mount.client.Lookup(n.mount.export, childRel)
	if err != nil {
		return nil, client.ToErrno(err)
	}
	n.mount.fillAttr(entry, &out.Attr)
	n.mount.applyEntryTimeouts(out)

	child := n.NewInode(ctx, newFuseNode(n.mount, childRel, entry.Version), fs.StableAttr{
		Mode: stableMode(entry),
		Ino:  entry.Ino,
	})
	if fn, ok := child.Operations().(*fuseNode); ok {
		fn.pathMu.Lock()
		fn.fallbackPath = childRel
		fn.pathMu.Unlock()
	}
	return child, 0
}

func (n *fuseNode) Getattr(ctx context.Context, fh fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	if fg, ok := fh.(fs.FileGetattrer); ok {
		return fg.Getattr(ctx, out)
	}
	rel, orphaned := n.relPath()
	if orphaned && rel == "" {
		return syscall.ENOENT
	}
	entry, err := n.mount.client.Lookup(n.mount.export, rel)
	if err != nil {
		return client.ToErrno(err)
	}
	n.mount.fillAttr(entry, &out.Attr)
	n.mount.applyAttrTimeout(out)
	return 0
}

func (n *fuseNode) Readdir(_ context.Context) (fs.DirStream, syscall.Errno) {
	rel, orphaned := n.relPath()
	if orphaned {
		return nil, syscall.ENOENT
	}
	entries, err := n.mount.client.Readdir(n.mount.export, rel)
	if err != nil {
		return nil, client.ToErrno(err)
	}
	list := make([]fuse.DirEntry, 0, len(entries))
	for _, e := range entries {
		list = append(list, fuse.DirEntry{
			Name: path.Base(e.Path),
			Ino:  e.Ino,
			Mode: e.Mode,
		})
	}
	return fs.NewListDirStream(list), 0
}

func (n *fuseNode) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	rel, orphaned := n.relPath()
	if orphaned && rel == "" {
		return nil, 0, syscall.ENOENT
	}
	acc := flags & uint32(syscall.O_ACCMODE)
	trunc := (flags & uint32(syscall.O_TRUNC)) != 0

	if acc == syscall.O_RDONLY && !trunc {
		data, entry, err := n.mount.client.ReadFile(ctx, n.mount.export, rel)
		if err != nil {
			return nil, 0, client.ToErrno(err)
		}
		prevVer := n.ver.Load()
		fuseFlags := uint32(fuse.FOPEN_KEEP_CACHE)
		if n.mount.cfg.DirectIO || orphaned || entry.Ino != n.StableAttr().Ino || prevVer != entry.Version {
			fuseFlags = fuse.FOPEN_DIRECT_IO
			if !orphaned && entry.Ino == n.StableAttr().Ino {
				n.ver.Store(entry.Version)
			}
		}
		return &readFileHandle{
			mount: n.mount,
			data:  data,
			entry: entry,
		}, fuseFlags, 0
	}

	if orphaned {
		return nil, 0, syscall.ENOENT
	}
	if n.mount.client.State() != client.StateConnected {
		return nil, 0, syscall.EIO
	}
	entry, err := n.mount.client.Lookup(n.mount.export, rel)
	if err != nil {
		return nil, 0, client.ToErrno(err)
	}
	if entry.IsDir {
		return nil, 0, syscall.EISDIR
	}

	var initial []byte
	if trunc {
		tEntry, errno := n.mount.truncatePath(ctx, rel, 0, nil)
		if errno != 0 {
			return nil, 0, errno
		}
		entry = tEntry
	} else if entry.Size > 0 {
		existing, _, err := n.mount.client.ReadFile(ctx, n.mount.export, rel)
		if err != nil {
			return nil, 0, client.ToErrno(err)
		}
		if err := n.mount.client.AcquireDirtyBytes(int64(len(existing))); err != nil {
			return nil, 0, client.ToErrno(err)
		}
		initial = make([]byte, len(existing))
		copy(initial, existing)
	}

	wfh := newWriteFileHandle(n.mount, rel, entry, entry.Mode&0o7777, flags, initial, false)
	n.mount.registerWriteHandle(wfh)
	return wfh, fuse.FOPEN_DIRECT_IO, 0
}

func (n *fuseNode) Create(ctx context.Context, name string, flags uint32, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	parentRel, orphaned := n.relPath()
	if orphaned {
		return nil, nil, 0, syscall.ENOENT
	}
	n.mount.lockDir(parentRel)
	defer n.mount.unlockDir(parentRel)

	childRel := joinRel(parentRel, name)
	excl := (flags & uint32(syscall.O_EXCL)) != 0
	trunc := (flags & uint32(syscall.O_TRUNC)) != 0

	entry, err := n.mount.client.CreateFile(ctx, n.mount.export, childRel, mode, excl)
	if err != nil && errors.Is(err, syscall.ENOENT) && parentRel != "" {
		if healErr := n.mount.ensureDirChain(ctx, parentRel); healErr == nil {
			entry, err = n.mount.client.CreateFile(ctx, n.mount.export, childRel, mode, excl)
		}
	}
	if err != nil {
		return nil, nil, 0, client.ToErrno(err)
	}

	var initial []byte
	if trunc && entry.Size > 0 {
		tEntry, errno := n.mount.truncatePath(ctx, childRel, 0, nil)
		if errno != 0 {
			return nil, nil, 0, errno
		}
		entry = tEntry
	} else if !trunc && entry.Size > 0 {
		existing, _, err := n.mount.client.ReadFile(ctx, n.mount.export, childRel)
		if err != nil {
			return nil, nil, 0, client.ToErrno(err)
		}
		if err := n.mount.client.AcquireDirtyBytes(int64(len(existing))); err != nil {
			return nil, nil, 0, client.ToErrno(err)
		}
		initial = make([]byte, len(existing))
		copy(initial, existing)
	}

	n.mount.fillAttr(entry, &out.Attr)
	n.mount.applyEntryTimeouts(out)

	inode := n.NewInode(ctx, newFuseNode(n.mount, childRel, entry.Version), fs.StableAttr{
		Mode: syscall.S_IFREG,
		Ino:  entry.Ino,
	})
	if fn, ok := inode.Operations().(*fuseNode); ok {
		fn.pathMu.Lock()
		fn.fallbackPath = childRel
		fn.pathMu.Unlock()
	}
	wfh := newWriteFileHandle(n.mount, childRel, entry, entry.Mode&0o7777, flags, initial, false)
	n.mount.registerWriteHandle(wfh)
	return inode, wfh, fuse.FOPEN_DIRECT_IO, 0
}

func (n *fuseNode) Unlink(ctx context.Context, name string) syscall.Errno {
	parentRel, orphaned := n.relPath()
	if orphaned {
		return syscall.ENOENT
	}
	n.mount.lockDir(parentRel)
	defer n.mount.unlockDir(parentRel)

	childRel := joinRel(parentRel, name)
	if err := n.mount.client.Unlink(ctx, n.mount.export, childRel); err != nil {
		return client.ToErrno(err)
	}
	return 0
}

func (n *fuseNode) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	parentRel, orphaned := n.relPath()
	if orphaned {
		return nil, syscall.ENOENT
	}
	n.mount.lockDir(parentRel)
	defer n.mount.unlockDir(parentRel)

	childRel := joinRel(parentRel, name)
	entry, err := n.mount.client.Mkdir(ctx, n.mount.export, childRel, mode)
	if err != nil && errors.Is(err, syscall.ENOENT) && parentRel != "" {
		if healErr := n.mount.ensureDirChain(ctx, parentRel); healErr == nil {
			entry, err = n.mount.client.Mkdir(ctx, n.mount.export, childRel, mode)
		}
	}
	if err != nil {
		return nil, client.ToErrno(err)
	}
	n.mount.fillAttr(entry, &out.Attr)
	n.mount.applyEntryTimeouts(out)

	child := n.NewInode(ctx, newFuseNode(n.mount, childRel, entry.Version), fs.StableAttr{
		Mode: syscall.S_IFDIR,
		Ino:  entry.Ino,
	})
	if fn, ok := child.Operations().(*fuseNode); ok {
		fn.pathMu.Lock()
		fn.fallbackPath = childRel
		fn.pathMu.Unlock()
	}
	return child, 0
}

func (n *fuseNode) Rmdir(ctx context.Context, name string) syscall.Errno {
	parentRel, orphaned := n.relPath()
	if orphaned {
		return syscall.ENOENT
	}
	n.mount.lockDir(parentRel)
	defer n.mount.unlockDir(parentRel)

	childRel := joinRel(parentRel, name)
	if err := n.mount.client.Rmdir(ctx, n.mount.export, childRel); err != nil {
		return client.ToErrno(err)
	}
	return 0
}

func (n *fuseNode) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	if flags != 0 {
		return syscall.EINVAL
	}
	destParent, ok := newParent.(*fuseNode)
	if !ok || destParent.mount != n.mount {
		return syscall.EXDEV
	}

	oldParentRel, oldOrphaned := n.relPath()
	newParentRel, newOrphaned := destParent.relPath()
	if oldOrphaned || newOrphaned {
		return syscall.ENOENT
	}

	n.mount.lockDir(oldParentRel)
	defer n.mount.unlockDir(oldParentRel)
	if newParentRel != oldParentRel {
		n.mount.lockDir(newParentRel)
		defer n.mount.unlockDir(newParentRel)
	}

	oldRel := joinRel(oldParentRel, name)
	newRel := joinRel(newParentRel, newName)

	// Flush any open dirty handles under oldRel before renaming on server.
	if err := n.mount.flushHandlesForPath(ctx, oldRel); err != 0 {
		return err
	}

	if _, err := n.mount.client.Rename(ctx, n.mount.export, oldRel, newRel); err != nil {
		return client.ToErrno(err)
	}

	n.mount.repathOpenHandles(oldRel, newRel)
	return 0
}

func (n *fuseNode) Setattr(ctx context.Context, fh fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	rel, orphaned := n.relPath()
	if orphaned && rel == "" {
		return syscall.ENOENT
	}

	// UID/GID changes (chown/chgrp) are intentionally treated as silent no-ops;
	// fixed configured UID/GID (e.g. 33:33) is always reported.
	var latest *cachev1.MetaEntry

	size, hasSize := in.GetSize()
	if hasSize {
		if size > uint64(n.mount.cfg.MaxFileSize) {
			return syscall.EFBIG
		}
		wfh, _ := fh.(*writeFileHandle)
		entry, errno := n.mount.truncatePath(ctx, rel, size, wfh)
		if errno != 0 {
			return errno
		}
		latest = entry
	}

	mode, hasMode := in.GetMode()
	mtime, hasMtime := in.GetMTime()
	if hasSize && (in.Valid&fuse.FATTR_MTIME_NOW) != 0 {
		hasMtime = false
	}
	if hasMode || hasMtime {
		entry, err := n.mount.client.SetAttr(ctx, n.mount.export, rel, hasMode, mode, hasMtime, mtime.UnixNano())
		if err != nil {
			return client.ToErrno(err)
		}
		latest = entry
		n.mount.updateOpenHandlesAttr(rel, hasMode, mode, hasMtime, mtime.UnixNano())
	}

	if latest == nil {
		entry, err := n.mount.client.Lookup(n.mount.export, rel)
		if err != nil {
			return client.ToErrno(err)
		}
		latest = entry
	}
	n.mount.fillAttr(latest, &out.Attr)
	n.mount.applyAttrTimeout(out)
	return 0
}

func (n *fuseNode) Symlink(ctx context.Context, target, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	parentRel, orphaned := n.relPath()
	if orphaned {
		return nil, syscall.ENOENT
	}
	n.mount.lockDir(parentRel)
	defer n.mount.unlockDir(parentRel)

	childRel := joinRel(parentRel, name)
	entry, err := n.mount.client.Symlink(ctx, n.mount.export, childRel, target)
	if err != nil {
		return nil, client.ToErrno(err)
	}
	n.mount.fillAttr(entry, &out.Attr)
	n.mount.applyEntryTimeouts(out)

	child := n.NewInode(ctx, newFuseNode(n.mount, childRel, entry.Version), fs.StableAttr{
		Mode: syscall.S_IFLNK,
		Ino:  entry.Ino,
	})
	if fn, ok := child.Operations().(*fuseNode); ok {
		fn.pathMu.Lock()
		fn.fallbackPath = childRel
		fn.pathMu.Unlock()
	}
	return child, 0
}

func (n *fuseNode) Readlink(_ context.Context) ([]byte, syscall.Errno) {
	rel, orphaned := n.relPath()
	if orphaned && rel == "" {
		return nil, syscall.ENOENT
	}
	entry, err := n.mount.client.Lookup(n.mount.export, rel)
	if err != nil {
		return nil, client.ToErrno(err)
	}
	if !entry.IsSymlink {
		return nil, syscall.EINVAL
	}
	return []byte(entry.SymlinkTarget), 0
}

func (n *fuseNode) Statfs(_ context.Context, out *fuse.StatfsOut) syscall.Errno {
	const blockSize = 4096
	const totalBlocks = (64 * 1024 * 1024 * 1024) / blockSize // 64 GiB virtual capacity
	out.Bsize = blockSize
	out.Frsize = blockSize
	out.Blocks = totalBlocks
	out.Bfree = totalBlocks / 2
	out.Bavail = totalBlocks / 2
	out.Files = 1000000
	out.Ffree = 900000
	out.NameLen = 255
	return 0
}

func hasPathPrefix(p, prefix string) bool {
	return p == prefix || strings.HasPrefix(p, prefix+"/")
}
