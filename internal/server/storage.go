package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	tempFilePrefix   = ".fusecache-tmp-"
	defaultChunkSize = 1 << 20 // 1 MiB
)

// Storage manages the PD-backed export directories, safe path resolution,
// atomic filesystem mutations, and the synchronized in-memory MetaIndex.
type Storage struct {
	cfg         *config.ServerConfig
	metrics     *metrics.ServerMetrics
	index       *MetaIndex
	exportRoots map[string]string
	mountLocks  map[string]*sync.RWMutex
}

// NewStorage initializes export directories, cleans up orphaned temporary files,
// scans existing entries into the MetaIndex in parallel, and returns the Storage.
func NewStorage(ctx context.Context, cfg *config.ServerConfig, m *metrics.ServerMetrics) (*Storage, error) {
	if cfg == nil {
		return nil, errors.New("server config is nil")
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create data_dir %q: %w", cfg.DataDir, err)
	}

	absDataDir, err := filepath.Abs(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("resolve data_dir %q: %w", cfg.DataDir, err)
	}
	if resolved, err := filepath.EvalSymlinks(absDataDir); err == nil {
		absDataDir = resolved
	}

	s := &Storage{
		cfg:         cfg,
		metrics:     m,
		index:       NewMetaIndex(cfg.Exports),
		exportRoots: make(map[string]string, len(cfg.Exports)),
		mountLocks:  make(map[string]*sync.RWMutex, len(cfg.Exports)),
	}

	for _, exp := range cfg.Exports {
		root := filepath.Join(absDataDir, exp)
		if err := os.MkdirAll(root, 0o755); err != nil {
			return nil, fmt.Errorf("create export dir %q: %w", root, err)
		}
		s.exportRoots[exp] = root
		s.mountLocks[exp] = &sync.RWMutex{}
	}

	for _, exp := range cfg.Exports {
		records, err := scanExport(ctx, exp, s.exportRoots[exp])
		if err != nil {
			return nil, fmt.Errorf("scan export %q: %w", exp, err)
		}
		s.index.LoadMount(exp, records)
		if s.metrics != nil {
			s.metrics.MetadataEntries.WithLabelValues(exp).Set(float64(len(records)))
		}
	}
	if s.metrics != nil {
		s.metrics.CurrentSeq.Set(float64(s.index.CurrentSeq()))
	}

	return s, nil
}

// MetaIndex returns the authoritative in-memory metadata index.
func (s *Storage) MetaIndex() *MetaIndex {
	return s.index
}

// Snapshot returns the current sequence number and metadata entries for the requested mounts.
func (s *Storage) Snapshot(mounts []string) (uint64, []*cachev1.MetaEntry, error) {
	return s.index.Snapshot(mounts)
}

// NormalizeRelPath validates and normalizes a relative POSIX path within an export.
// Traversal attempts, absolute paths, backslashes, NUL bytes, and reserved temp names
// are rejected with codes.PermissionDenied.
func NormalizeRelPath(rel string, allowRoot bool) (string, error) {
	if strings.ContainsRune(rel, '\x00') || strings.ContainsRune(rel, '\\') {
		return "", status.Errorf(codes.PermissionDenied, "invalid characters in path %q", rel)
	}
	if strings.HasPrefix(rel, "/") {
		return "", status.Errorf(codes.PermissionDenied, "absolute path not allowed: %q", rel)
	}
	if rel == "" || rel == "." {
		if allowRoot {
			return "", nil
		}
		return "", status.Errorf(codes.PermissionDenied, "root path not allowed for this operation")
	}

	rawParts := strings.Split(rel, "/")
	cleanParts := make([]string, 0, len(rawParts))
	for _, seg := range rawParts {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			return "", status.Errorf(codes.PermissionDenied, "path traversal blocked: %q", rel)
		}
		if strings.HasPrefix(seg, tempFilePrefix) {
			return "", status.Errorf(codes.PermissionDenied, "reserved temporary filename: %q", rel)
		}
		cleanParts = append(cleanParts, seg)
	}
	if len(cleanParts) == 0 {
		if allowRoot {
			return "", nil
		}
		return "", status.Errorf(codes.PermissionDenied, "empty relative path not allowed")
	}
	return strings.Join(cleanParts, "/"), nil
}

func (s *Storage) resolveMount(mount string) (string, *sync.RWMutex, error) {
	root, ok := s.exportRoots[mount]
	if !ok {
		return "", nil, status.Errorf(codes.NotFound, "unknown mount %q", mount)
	}
	return root, s.mountLocks[mount], nil
}

func (s *Storage) fullPath(exportRoot, relPath string) (string, error) {
	if relPath == "" {
		return exportRoot, nil
	}
	joined := filepath.Join(exportRoot, filepath.FromSlash(relPath))
	prefix := exportRoot + string(filepath.Separator)
	if !strings.HasPrefix(joined, prefix) {
		return "", status.Errorf(codes.PermissionDenied, "path escapes export root: %q", relPath)
	}
	return joined, nil
}

// ensureNoSymlinkAncestors verifies that every ancestor directory of relPath
// inside exportRoot exists as a real directory (not a symlink).
func ensureNoSymlinkAncestors(exportRoot, relPath string) error {
	if relPath == "" {
		return nil
	}
	parts := strings.Split(relPath, "/")
	cur := exportRoot
	for i := 0; i < len(parts)-1; i++ {
		cur = filepath.Join(cur, parts[i])
		info, err := os.Lstat(cur)
		if err != nil {
			if os.IsNotExist(err) {
				return status.Errorf(codes.NotFound, "parent directory does not exist: %q", strings.Join(parts[:i+1], "/"))
			}
			return mapOSError(err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return status.Errorf(codes.PermissionDenied, "symlink traversal blocked at %q", strings.Join(parts[:i+1], "/"))
		}
		if !info.IsDir() {
			return status.Errorf(codes.FailedPrecondition, "ENOTDIR: %q is not a directory", strings.Join(parts[:i+1], "/"))
		}
	}
	return nil
}

func fileInfoToMetaRecord(mount, relPath string, info os.FileInfo, symlinkTarget string) MetaRecord {
	var ino uint64
	if st, ok := info.Sys().(*syscall.Stat_t); ok && st != nil {
		ino = st.Ino
	}

	m := info.Mode()
	perm := uint32(m.Perm())
	if m&os.ModeSetuid != 0 {
		perm |= 0o4000
	}
	if m&os.ModeSetgid != 0 {
		perm |= 0o2000
	}
	if m&os.ModeSticky != 0 {
		perm |= 0o1000
	}

	isDir := info.IsDir()
	isSymlink := m&os.ModeSymlink != 0

	var fileType uint32
	switch {
	case isDir:
		fileType = 0o040000
	case isSymlink:
		fileType = 0o120000
	default:
		fileType = 0o100000
	}

	return MetaRecord{
		Mount:         mount,
		Path:          relPath,
		Ino:           ino,
		Size:          uint64(info.Size()),
		Mode:          fileType | perm,
		MtimeNs:       info.ModTime().UnixNano(),
		IsDir:         isDir,
		IsSymlink:     isSymlink,
		SymlinkTarget: symlinkTarget,
	}
}

func mapOSError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		switch errno {
		case syscall.ENOENT:
			return status.Error(codes.NotFound, err.Error())
		case syscall.EISDIR:
			return status.Error(codes.FailedPrecondition, "EISDIR: "+err.Error())
		case syscall.ENOTDIR:
			return status.Error(codes.FailedPrecondition, "ENOTDIR: "+err.Error())
		case syscall.ENOTEMPTY:
			return status.Error(codes.FailedPrecondition, "ENOTEMPTY: "+err.Error())
		case syscall.EEXIST:
			return status.Error(codes.AlreadyExists, err.Error())
		case syscall.ELOOP:
			return status.Error(codes.PermissionDenied, "symlink loop or O_NOFOLLOW blocked: "+err.Error())
		case syscall.EACCES, syscall.EPERM:
			return status.Error(codes.PermissionDenied, err.Error())
		case syscall.EINVAL:
			return status.Error(codes.InvalidArgument, err.Error())
		}
	}
	if os.IsNotExist(err) {
		return status.Error(codes.NotFound, err.Error())
	}
	if os.IsExist(err) {
		return status.Error(codes.AlreadyExists, err.Error())
	}
	if os.IsPermission(err) {
		return status.Error(codes.PermissionDenied, err.Error())
	}
	return status.Error(codes.Internal, err.Error())
}

func fsyncDir(dirPath string) error {
	d, err := os.Open(dirPath)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func randomTempName() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return tempFilePrefix + hex.EncodeToString(b[:]), nil
}

func scanExport(ctx context.Context, mount, exportRoot string) ([]MetaRecord, error) {
	rootInfo, err := os.Lstat(exportRoot)
	if err != nil {
		return nil, err
	}

	records := []MetaRecord{fileInfoToMetaRecord(mount, "", rootInfo, "")}

	type dirTask struct {
		relPath string
		absPath string
	}

	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		firstMu sync.Mutex
		firstEr error
	)
	setErr := func(err error) {
		firstMu.Lock()
		if firstEr == nil {
			firstEr = err
		}
		firstMu.Unlock()
	}

	workers := runtime.GOMAXPROCS(0) * 2
	if workers < 4 {
		workers = 4
	}
	if workers > 32 {
		workers = 32
	}

	// Bounded semaphore to avoid exhausting open file descriptors on deep trees.
	sem := make(chan struct{}, workers)

	var visitDir func(task dirTask)
	visitDir = func(task dirTask) {
		defer wg.Done()
		if ctx.Err() != nil {
			setErr(ctx.Err())
			return
		}

		sem <- struct{}{}
		entries, err := os.ReadDir(task.absPath)
		<-sem
		if err != nil {
			setErr(err)
			return
		}

		localRecords := make([]MetaRecord, 0, len(entries))
		var subDirs []dirTask

		for _, entry := range entries {
			name := entry.Name()
			absChild := filepath.Join(task.absPath, name)
			if strings.HasPrefix(name, tempFilePrefix) {
				_ = os.RemoveAll(absChild)
				continue
			}

			info, err := os.Lstat(absChild)
			if err != nil {
				setErr(err)
				return
			}

			relChild := joinRelPath(task.relPath, name)
			var symTarget string
			if info.Mode()&os.ModeSymlink != 0 {
				symTarget, err = os.Readlink(absChild)
				if err != nil {
					setErr(err)
					return
				}
			}

			localRecords = append(localRecords, fileInfoToMetaRecord(mount, relChild, info, symTarget))
			if info.IsDir() {
				subDirs = append(subDirs, dirTask{relPath: relChild, absPath: absChild})
			}
		}

		if len(localRecords) > 0 {
			mu.Lock()
			records = append(records, localRecords...)
			mu.Unlock()
		}

		for _, sub := range subDirs {
			wg.Add(1)
			go visitDir(sub)
		}
	}

	wg.Add(1)
	go visitDir(dirTask{relPath: "", absPath: exportRoot})
	wg.Wait()

	if firstEr != nil {
		return nil, firstEr
	}
	return records, nil
}

func (s *Storage) recordMutationMetric(op string, err error) {
	if s.metrics == nil {
		return
	}
	st := "ok"
	if err != nil {
		st = "error"
	}
	s.metrics.MutationsTotal.WithLabelValues(op, st).Inc()
	if err == nil {
		s.metrics.CurrentSeq.Set(float64(s.index.CurrentSeq()))
	}
}

// GetFile streams the metadata and contents of a regular file in chunks.
// The read lock is released before streaming data so slow readers do not block writers.
func (s *Storage) GetFile(ctx context.Context, mount, relPath string, chunkSize int, send func(*cachev1.GetFileChunk) error) error {
	norm, err := NormalizeRelPath(relPath, false)
	if err != nil {
		return err
	}
	exportRoot, lock, err := s.resolveMount(mount)
	if err != nil {
		return err
	}
	full, err := s.fullPath(exportRoot, norm)
	if err != nil {
		return err
	}
	if chunkSize <= 0 {
		chunkSize = defaultChunkSize
	}

	lock.RLock()
	if err := ensureNoSymlinkAncestors(exportRoot, norm); err != nil {
		lock.RUnlock()
		return err
	}
	linfo, err := os.Lstat(full)
	if err != nil {
		lock.RUnlock()
		return mapOSError(err)
	}
	if linfo.IsDir() {
		lock.RUnlock()
		return status.Errorf(codes.FailedPrecondition, "EISDIR: %q is a directory", norm)
	}
	if linfo.Mode()&os.ModeSymlink != 0 {
		lock.RUnlock()
		return status.Errorf(codes.InvalidArgument, "symlink %q cannot be opened as a regular file", norm)
	}
	f, err := os.OpenFile(full, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		lock.RUnlock()
		return mapOSError(err)
	}
	finfo, statErr := f.Stat()
	idxEntry, hasIdx := s.index.Get(mount, norm)
	lock.RUnlock()

	defer f.Close()
	if statErr != nil {
		return mapOSError(statErr)
	}

	rec := fileInfoToMetaRecord(mount, norm, finfo, "")
	if hasIdx {
		rec.Ino = idxEntry.Ino
		rec.Version = idxEntry.Version
	}
	entryProto := rec.ToProto()

	buf := make([]byte, chunkSize)
	first := true
	for {
		if err := ctx.Err(); err != nil {
			return status.FromContextError(err).Err()
		}
		n, readErr := f.Read(buf)
		if n > 0 || (first && errors.Is(readErr, io.EOF)) {
			chunk := &cachev1.GetFileChunk{}
			if first {
				chunk.Entry = entryProto
				first = false
			}
			if n > 0 {
				dataCopy := make([]byte, n)
				copy(dataCopy, buf[:n])
				chunk.Data = dataCopy
			}
			if err := send(chunk); err != nil {
				return err
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return mapOSError(readErr)
		}
	}
	return nil
}

// PutFile streams data from r into a temporary file, enforces MaxFileSize,
// applies mode/mtime/fsync, and atomically moves the file into place.
func (s *Storage) PutFile(
	ctx context.Context,
	sessionID, mount, relPath string,
	mode uint32,
	setMtime bool,
	mtimeNs int64,
	exclusive bool,
	r io.Reader,
) (entry *cachev1.MetaEntry, event *cachev1.InvalidationEvent, retErr error) {
	defer func() { s.recordMutationMetric("put", retErr) }()

	norm, err := NormalizeRelPath(relPath, false)
	if err != nil {
		return nil, nil, err
	}
	exportRoot, lock, err := s.resolveMount(mount)
	if err != nil {
		return nil, nil, err
	}
	destFull, err := s.fullPath(exportRoot, norm)
	if err != nil {
		return nil, nil, err
	}

	lock.RLock()
	err = ensureNoSymlinkAncestors(exportRoot, norm)
	lock.RUnlock()
	if err != nil {
		return nil, nil, err
	}

	tmpName, err := randomTempName()
	if err != nil {
		return nil, nil, status.Errorf(codes.Internal, "generate temp filename: %v", err)
	}
	tmpPath := filepath.Join(exportRoot, tmpName)
	tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, nil, mapOSError(err)
	}

	cleanupTmp := true
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	maxBytes := int64(s.cfg.MaxFileSize)
	var written int64
	buf := make([]byte, 64*1024)
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, status.FromContextError(err).Err()
		}
		n, readErr := r.Read(buf)
		if n > 0 {
			if written+int64(n) > maxBytes {
				return nil, nil, status.Errorf(codes.ResourceExhausted, "EFBIG: file size exceeds max_file_size (%d bytes)", maxBytes)
			}
			if _, werr := tmpFile.Write(buf[:n]); werr != nil {
				return nil, nil, mapOSError(werr)
			}
			written += int64(n)
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, nil, mapOSError(readErr)
		}
	}

	perm := os.FileMode(mode & 0o7777)
	if perm == 0 {
		perm = 0o644
	}
	if err := tmpFile.Chmod(perm); err != nil {
		return nil, nil, mapOSError(err)
	}
	if s.cfg.FsyncWrites {
		if err := tmpFile.Sync(); err != nil {
			return nil, nil, mapOSError(err)
		}
	}
	if err := tmpFile.Close(); err != nil {
		tmpFile = nil
		return nil, nil, mapOSError(err)
	}
	tmpFile = nil

	if setMtime {
		mt := time.Unix(0, mtimeNs)
		if err := os.Chtimes(tmpPath, mt, mt); err != nil {
			return nil, nil, mapOSError(err)
		}
	}

	lock.Lock()
	defer lock.Unlock()

	if err := ensureNoSymlinkAncestors(exportRoot, norm); err != nil {
		return nil, nil, err
	}
	if info, err := os.Lstat(destFull); err == nil {
		if info.IsDir() {
			return nil, nil, status.Errorf(codes.FailedPrecondition, "EISDIR: %q is a directory", norm)
		}
	} else if !os.IsNotExist(err) {
		return nil, nil, mapOSError(err)
	}

	if exclusive {
		if err := os.Link(tmpPath, destFull); err != nil {
			return nil, nil, mapOSError(err)
		}
		_ = os.Remove(tmpPath)
		cleanupTmp = false
	} else {
		if err := os.Rename(tmpPath, destFull); err != nil {
			return nil, nil, mapOSError(err)
		}
		cleanupTmp = false
	}

	if s.cfg.FsyncWrites {
		if err := fsyncDir(filepath.Dir(destFull)); err != nil {
			return nil, nil, mapOSError(err)
		}
	}

	info, err := os.Lstat(destFull)
	if err != nil {
		return nil, nil, mapOSError(err)
	}

	entry, event = s.index.Upsert(mount, fileInfoToMetaRecord(mount, norm, info, ""), cachev1.InvalidationKind_INVALIDATION_KIND_PUT, sessionID)
	if s.metrics != nil {
		s.metrics.MetadataEntries.WithLabelValues(mount).Set(float64(s.index.MountEntryCount(mount)))
	}
	return entry, event, nil
}

// CreateFile creates an empty regular file, supporting O_EXCL via exclusive.
func (s *Storage) CreateFile(ctx context.Context, sessionID, mount, relPath string, mode uint32, exclusive bool) (entry *cachev1.MetaEntry, event *cachev1.InvalidationEvent, retErr error) {
	defer func() { s.recordMutationMetric("create", retErr) }()

	if err := ctx.Err(); err != nil {
		return nil, nil, status.FromContextError(err).Err()
	}
	norm, err := NormalizeRelPath(relPath, false)
	if err != nil {
		return nil, nil, err
	}
	exportRoot, lock, err := s.resolveMount(mount)
	if err != nil {
		return nil, nil, err
	}
	full, err := s.fullPath(exportRoot, norm)
	if err != nil {
		return nil, nil, err
	}

	perm := os.FileMode(mode & 0o7777)
	if perm == 0 {
		perm = 0o644
	}

	flags := os.O_CREATE | os.O_WRONLY | syscall.O_NOFOLLOW
	if exclusive {
		flags |= os.O_EXCL
	}

	lock.Lock()
	defer lock.Unlock()

	if err := ensureNoSymlinkAncestors(exportRoot, norm); err != nil {
		return nil, nil, err
	}
	if info, err := os.Lstat(full); err == nil {
		if info.IsDir() {
			return nil, nil, status.Errorf(codes.FailedPrecondition, "EISDIR: %q is a directory", norm)
		}
		if info.Mode()&os.ModeSymlink != 0 && !exclusive {
			return nil, nil, status.Errorf(codes.PermissionDenied, "refusing to follow symlink %q", norm)
		}
	}

	f, err := os.OpenFile(full, flags, perm)
	if err != nil {
		return nil, nil, mapOSError(err)
	}
	if err := f.Chmod(perm); err != nil {
		_ = f.Close()
		return nil, nil, mapOSError(err)
	}
	if s.cfg.FsyncWrites {
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, nil, mapOSError(err)
		}
	}
	if err := f.Close(); err != nil {
		return nil, nil, mapOSError(err)
	}
	if s.cfg.FsyncWrites {
		if err := fsyncDir(filepath.Dir(full)); err != nil {
			return nil, nil, mapOSError(err)
		}
	}

	info, err := os.Lstat(full)
	if err != nil {
		return nil, nil, mapOSError(err)
	}
	entry, event = s.index.Upsert(mount, fileInfoToMetaRecord(mount, norm, info, ""), cachev1.InvalidationKind_INVALIDATION_KIND_CREATE, sessionID)
	if s.metrics != nil {
		s.metrics.MetadataEntries.WithLabelValues(mount).Set(float64(s.index.MountEntryCount(mount)))
	}
	return entry, event, nil
}

// Unlink removes a regular file or symbolic link.
func (s *Storage) Unlink(ctx context.Context, sessionID, mount, relPath string) (event *cachev1.InvalidationEvent, retErr error) {
	defer func() { s.recordMutationMetric("unlink", retErr) }()

	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	norm, err := NormalizeRelPath(relPath, false)
	if err != nil {
		return nil, err
	}
	exportRoot, lock, err := s.resolveMount(mount)
	if err != nil {
		return nil, err
	}
	full, err := s.fullPath(exportRoot, norm)
	if err != nil {
		return nil, err
	}

	lock.Lock()
	defer lock.Unlock()

	if err := ensureNoSymlinkAncestors(exportRoot, norm); err != nil {
		return nil, err
	}
	info, err := os.Lstat(full)
	if err != nil {
		return nil, mapOSError(err)
	}
	if info.IsDir() {
		return nil, status.Errorf(codes.FailedPrecondition, "EISDIR: %q is a directory", norm)
	}
	if err := syscall.Unlink(full); err != nil {
		return nil, mapOSError(err)
	}
	if s.cfg.FsyncWrites {
		if err := fsyncDir(filepath.Dir(full)); err != nil {
			return nil, mapOSError(err)
		}
	}

	ev, _ := s.index.Remove(mount, norm, cachev1.InvalidationKind_INVALIDATION_KIND_UNLINK, sessionID)
	if s.metrics != nil {
		s.metrics.MetadataEntries.WithLabelValues(mount).Set(float64(s.index.MountEntryCount(mount)))
	}
	return ev, nil
}

// Mkdir creates a directory with the specified mode bits.
func (s *Storage) Mkdir(ctx context.Context, sessionID, mount, relPath string, mode uint32) (entry *cachev1.MetaEntry, event *cachev1.InvalidationEvent, retErr error) {
	defer func() { s.recordMutationMetric("mkdir", retErr) }()

	if err := ctx.Err(); err != nil {
		return nil, nil, status.FromContextError(err).Err()
	}
	norm, err := NormalizeRelPath(relPath, false)
	if err != nil {
		return nil, nil, err
	}
	exportRoot, lock, err := s.resolveMount(mount)
	if err != nil {
		return nil, nil, err
	}
	full, err := s.fullPath(exportRoot, norm)
	if err != nil {
		return nil, nil, err
	}

	perm := os.FileMode(mode & 0o7777)
	if perm == 0 {
		perm = 0o755
	}

	lock.Lock()
	defer lock.Unlock()

	if err := ensureNoSymlinkAncestors(exportRoot, norm); err != nil {
		return nil, nil, err
	}
	if err := os.Mkdir(full, perm); err != nil {
		return nil, nil, mapOSError(err)
	}
	if err := os.Chmod(full, perm); err != nil {
		return nil, nil, mapOSError(err)
	}
	if s.cfg.FsyncWrites {
		if err := fsyncDir(filepath.Dir(full)); err != nil {
			return nil, nil, mapOSError(err)
		}
	}

	info, err := os.Lstat(full)
	if err != nil {
		return nil, nil, mapOSError(err)
	}
	entry, event = s.index.Upsert(mount, fileInfoToMetaRecord(mount, norm, info, ""), cachev1.InvalidationKind_INVALIDATION_KIND_MKDIR, sessionID)
	if s.metrics != nil {
		s.metrics.MetadataEntries.WithLabelValues(mount).Set(float64(s.index.MountEntryCount(mount)))
	}
	return entry, event, nil
}

// Rmdir removes an empty directory.
func (s *Storage) Rmdir(ctx context.Context, sessionID, mount, relPath string) (event *cachev1.InvalidationEvent, retErr error) {
	defer func() { s.recordMutationMetric("rmdir", retErr) }()

	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	norm, err := NormalizeRelPath(relPath, false)
	if err != nil {
		return nil, err
	}
	exportRoot, lock, err := s.resolveMount(mount)
	if err != nil {
		return nil, err
	}
	full, err := s.fullPath(exportRoot, norm)
	if err != nil {
		return nil, err
	}

	lock.Lock()
	defer lock.Unlock()

	if err := ensureNoSymlinkAncestors(exportRoot, norm); err != nil {
		return nil, err
	}
	info, err := os.Lstat(full)
	if err != nil {
		return nil, mapOSError(err)
	}
	if !info.IsDir() {
		return nil, status.Errorf(codes.FailedPrecondition, "ENOTDIR: %q is not a directory", norm)
	}
	if err := syscall.Rmdir(full); err != nil {
		return nil, mapOSError(err)
	}
	if s.cfg.FsyncWrites {
		if err := fsyncDir(filepath.Dir(full)); err != nil {
			return nil, mapOSError(err)
		}
	}

	ev, _ := s.index.Remove(mount, norm, cachev1.InvalidationKind_INVALIDATION_KIND_RMDIR, sessionID)
	if s.metrics != nil {
		s.metrics.MetadataEntries.WithLabelValues(mount).Set(float64(s.index.MountEntryCount(mount)))
	}
	return ev, nil
}

// Rename atomically renames a file, symlink, or directory within the same mount.
func (s *Storage) Rename(ctx context.Context, sessionID, mount, oldRel, newRel string) (entry *cachev1.MetaEntry, event *cachev1.InvalidationEvent, retErr error) {
	defer func() { s.recordMutationMetric("rename", retErr) }()

	if err := ctx.Err(); err != nil {
		return nil, nil, status.FromContextError(err).Err()
	}
	oldNorm, err := NormalizeRelPath(oldRel, false)
	if err != nil {
		return nil, nil, err
	}
	newNorm, err := NormalizeRelPath(newRel, false)
	if err != nil {
		return nil, nil, err
	}
	if strings.HasPrefix(newNorm, oldNorm+"/") {
		return nil, nil, status.Errorf(codes.InvalidArgument, "cannot rename directory %q into its own subtree %q", oldNorm, newNorm)
	}

	exportRoot, lock, err := s.resolveMount(mount)
	if err != nil {
		return nil, nil, err
	}
	oldFull, err := s.fullPath(exportRoot, oldNorm)
	if err != nil {
		return nil, nil, err
	}
	newFull, err := s.fullPath(exportRoot, newNorm)
	if err != nil {
		return nil, nil, err
	}

	lock.Lock()
	defer lock.Unlock()

	if err := ensureNoSymlinkAncestors(exportRoot, oldNorm); err != nil {
		return nil, nil, err
	}
	if err := ensureNoSymlinkAncestors(exportRoot, newNorm); err != nil {
		return nil, nil, err
	}

	srcInfo, err := os.Lstat(oldFull)
	if err != nil {
		return nil, nil, mapOSError(err)
	}

	if oldNorm == newNorm {
		var symTarget string
		if srcInfo.Mode()&os.ModeSymlink != 0 {
			symTarget, _ = os.Readlink(oldFull)
		}
		rec := fileInfoToMetaRecord(mount, oldNorm, srcInfo, symTarget)
		entry, event, _ = s.index.Rename(mount, oldNorm, newNorm, rec, sessionID)
		return entry, event, nil
	}

	var replacingEmptyDir bool
	if dstInfo, err := os.Lstat(newFull); err == nil {
		if srcInfo.IsDir() && !dstInfo.IsDir() {
			return nil, nil, status.Errorf(codes.FailedPrecondition, "ENOTDIR: cannot overwrite non-directory %q with directory %q", newNorm, oldNorm)
		}
		if !srcInfo.IsDir() && dstInfo.IsDir() {
			return nil, nil, status.Errorf(codes.FailedPrecondition, "EISDIR: cannot overwrite directory %q with non-directory %q", newNorm, oldNorm)
		}
		if srcInfo.IsDir() && dstInfo.IsDir() {
			children, err := os.ReadDir(newFull)
			if err != nil {
				return nil, nil, mapOSError(err)
			}
			if len(children) > 0 {
				return nil, nil, status.Errorf(codes.FailedPrecondition, "ENOTEMPTY: target directory %q is not empty", newNorm)
			}
			replacingEmptyDir = true
		}
	} else if !os.IsNotExist(err) {
		return nil, nil, mapOSError(err)
	}

	if err := os.Rename(oldFull, newFull); err != nil {
		// On macOS APFS/BSD, rename(2) over an existing empty directory returns EEXIST.
		// Since we already hold the mount write lock and verified newFull is empty,
		// remove the empty target directory and retry the rename.
		if replacingEmptyDir && os.IsExist(err) {
			if rmErr := syscall.Rmdir(newFull); rmErr != nil {
				return nil, nil, mapOSError(rmErr)
			}
			if retryErr := os.Rename(oldFull, newFull); retryErr != nil {
				return nil, nil, mapOSError(retryErr)
			}
		} else {
			return nil, nil, mapOSError(err)
		}
	}

	if s.cfg.FsyncWrites {
		oldParent := filepath.Dir(oldFull)
		newParent := filepath.Dir(newFull)
		if err := fsyncDir(oldParent); err != nil {
			return nil, nil, mapOSError(err)
		}
		if newParent != oldParent {
			if err := fsyncDir(newParent); err != nil {
				return nil, nil, mapOSError(err)
			}
		}
	}

	newInfo, err := os.Lstat(newFull)
	if err != nil {
		return nil, nil, mapOSError(err)
	}
	var symTarget string
	if newInfo.Mode()&os.ModeSymlink != 0 {
		symTarget, err = os.Readlink(newFull)
		if err != nil {
			return nil, nil, mapOSError(err)
		}
	}

	rec := fileInfoToMetaRecord(mount, newNorm, newInfo, symTarget)
	entry, event, _ = s.index.Rename(mount, oldNorm, newNorm, rec, sessionID)
	if s.metrics != nil {
		s.metrics.MetadataEntries.WithLabelValues(mount).Set(float64(s.index.MountEntryCount(mount)))
	}
	return entry, event, nil
}

// Truncate resizes an existing regular file up to MaxFileSize.
func (s *Storage) Truncate(ctx context.Context, sessionID, mount, relPath string, size uint64) (entry *cachev1.MetaEntry, event *cachev1.InvalidationEvent, retErr error) {
	defer func() { s.recordMutationMetric("truncate", retErr) }()

	if err := ctx.Err(); err != nil {
		return nil, nil, status.FromContextError(err).Err()
	}
	if size > uint64(s.cfg.MaxFileSize) {
		return nil, nil, status.Errorf(codes.ResourceExhausted, "EFBIG: truncate size %d exceeds max_file_size (%d)", size, s.cfg.MaxFileSize)
	}

	norm, err := NormalizeRelPath(relPath, false)
	if err != nil {
		return nil, nil, err
	}
	exportRoot, lock, err := s.resolveMount(mount)
	if err != nil {
		return nil, nil, err
	}
	full, err := s.fullPath(exportRoot, norm)
	if err != nil {
		return nil, nil, err
	}

	lock.Lock()
	defer lock.Unlock()

	if err := ensureNoSymlinkAncestors(exportRoot, norm); err != nil {
		return nil, nil, err
	}
	info, err := os.Lstat(full)
	if err != nil {
		return nil, nil, mapOSError(err)
	}
	if info.IsDir() {
		return nil, nil, status.Errorf(codes.FailedPrecondition, "EISDIR: %q is a directory", norm)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, nil, status.Errorf(codes.InvalidArgument, "cannot truncate symlink %q", norm)
	}

	f, err := os.OpenFile(full, os.O_RDWR|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, nil, mapOSError(err)
	}
	if err := f.Truncate(int64(size)); err != nil {
		_ = f.Close()
		return nil, nil, mapOSError(err)
	}
	if s.cfg.FsyncWrites {
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, nil, mapOSError(err)
		}
	}
	if err := f.Close(); err != nil {
		return nil, nil, mapOSError(err)
	}

	newInfo, err := os.Lstat(full)
	if err != nil {
		return nil, nil, mapOSError(err)
	}
	entry, event = s.index.Upsert(mount, fileInfoToMetaRecord(mount, norm, newInfo, ""), cachev1.InvalidationKind_INVALIDATION_KIND_TRUNCATE, sessionID)
	return entry, event, nil
}

// SetAttr persists mode bits and/or mtime changes on a file or directory.
func (s *Storage) SetAttr(
	ctx context.Context,
	sessionID, mount, relPath string,
	setMode bool,
	mode uint32,
	setMtime bool,
	mtimeNs int64,
) (entry *cachev1.MetaEntry, event *cachev1.InvalidationEvent, retErr error) {
	defer func() { s.recordMutationMetric("setattr", retErr) }()

	if err := ctx.Err(); err != nil {
		return nil, nil, status.FromContextError(err).Err()
	}
	norm, err := NormalizeRelPath(relPath, true)
	if err != nil {
		return nil, nil, err
	}
	exportRoot, lock, err := s.resolveMount(mount)
	if err != nil {
		return nil, nil, err
	}
	full, err := s.fullPath(exportRoot, norm)
	if err != nil {
		return nil, nil, err
	}

	lock.Lock()
	defer lock.Unlock()

	if err := ensureNoSymlinkAncestors(exportRoot, norm); err != nil {
		return nil, nil, err
	}
	info, err := os.Lstat(full)
	if err != nil {
		return nil, nil, mapOSError(err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, nil, status.Errorf(codes.InvalidArgument, "cannot setattr on symlink %q", norm)
	}

	if setMode {
		perm := os.FileMode(mode & 0o7777)
		if info.IsDir() {
			if err := os.Chmod(full, perm); err != nil {
				return nil, nil, mapOSError(err)
			}
		} else {
			f, err := os.OpenFile(full, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
			if err != nil {
				return nil, nil, mapOSError(err)
			}
			chmodErr := f.Chmod(perm)
			closeErr := f.Close()
			if chmodErr != nil {
				return nil, nil, mapOSError(chmodErr)
			}
			if closeErr != nil {
				return nil, nil, mapOSError(closeErr)
			}
		}
	}

	if setMtime {
		mt := time.Unix(0, mtimeNs)
		if err := os.Chtimes(full, mt, mt); err != nil {
			return nil, nil, mapOSError(err)
		}
	}

	newInfo, err := os.Lstat(full)
	if err != nil {
		return nil, nil, mapOSError(err)
	}
	entry, event = s.index.Upsert(mount, fileInfoToMetaRecord(mount, norm, newInfo, ""), cachev1.InvalidationKind_INVALIDATION_KIND_SETATTR, sessionID)
	return entry, event, nil
}

// Symlink creates a symbolic link at relPath pointing to target.
func (s *Storage) Symlink(ctx context.Context, sessionID, mount, relPath, target string) (entry *cachev1.MetaEntry, event *cachev1.InvalidationEvent, retErr error) {
	defer func() { s.recordMutationMetric("symlink", retErr) }()

	if err := ctx.Err(); err != nil {
		return nil, nil, status.FromContextError(err).Err()
	}
	if target == "" || strings.ContainsRune(target, '\x00') {
		return nil, nil, status.Errorf(codes.InvalidArgument, "invalid symlink target %q", target)
	}
	norm, err := NormalizeRelPath(relPath, false)
	if err != nil {
		return nil, nil, err
	}
	exportRoot, lock, err := s.resolveMount(mount)
	if err != nil {
		return nil, nil, err
	}
	full, err := s.fullPath(exportRoot, norm)
	if err != nil {
		return nil, nil, err
	}

	lock.Lock()
	defer lock.Unlock()

	if err := ensureNoSymlinkAncestors(exportRoot, norm); err != nil {
		return nil, nil, err
	}
	if err := os.Symlink(target, full); err != nil {
		return nil, nil, mapOSError(err)
	}
	if s.cfg.FsyncWrites {
		if err := fsyncDir(filepath.Dir(full)); err != nil {
			return nil, nil, mapOSError(err)
		}
	}

	info, err := os.Lstat(full)
	if err != nil {
		return nil, nil, mapOSError(err)
	}
	entry, event = s.index.Upsert(mount, fileInfoToMetaRecord(mount, norm, info, target), cachev1.InvalidationKind_INVALIDATION_KIND_SYMLINK, sessionID)
	if s.metrics != nil {
		s.metrics.MetadataEntries.WithLabelValues(mount).Set(float64(s.index.MountEntryCount(mount)))
	}
	return entry, event, nil
}
