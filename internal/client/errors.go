package client

import (
	"context"
	"errors"
	"strings"
	"syscall"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type errnoError struct {
	msg   string
	errno syscall.Errno
}

func (e *errnoError) Error() string { return e.msg }
func (e *errnoError) Unwrap() error { return e.errno }

var (
	// ErrDisconnected indicates the cache-server is unreachable and the operation
	// requires live server connectivity (cache miss or mutation).
	ErrDisconnected error = &errnoError{msg: "cache server disconnected", errno: syscall.EIO}

	// ErrFileTooLarge indicates a file exceeds the configured max_file_size (128 MiB).
	ErrFileTooLarge error = &errnoError{msg: "file exceeds maximum allowed size", errno: syscall.EFBIG}

	// ErrDirtyBudgetExceeded indicates open dirty write buffers exceed max_dirty_bytes.
	ErrDirtyBudgetExceeded error = &errnoError{msg: "dirty write buffer budget exceeded", errno: syscall.ENOSPC}
)

// ToErrno maps any client or gRPC error to the corresponding POSIX syscall.Errno.
func ToErrno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno
	}
	if errors.Is(err, context.Canceled) {
		return syscall.EINTR
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return syscall.ETIMEDOUT
	}
	st, ok := status.FromError(err)
	if !ok {
		return syscall.EIO
	}
	msg := st.Message()
	switch st.Code() {
	case codes.NotFound:
		return syscall.ENOENT
	case codes.AlreadyExists:
		return syscall.EEXIST
	case codes.PermissionDenied:
		return syscall.EACCES
	case codes.InvalidArgument:
		return syscall.EINVAL
	case codes.ResourceExhausted:
		if strings.Contains(msg, "EFBIG") {
			return syscall.EFBIG
		}
		return syscall.ENOSPC
	case codes.FailedPrecondition:
		switch {
		case strings.Contains(msg, "EISDIR"):
			return syscall.EISDIR
		case strings.Contains(msg, "ENOTDIR"):
			return syscall.ENOTDIR
		case strings.Contains(msg, "ENOTEMPTY"):
			return syscall.ENOTEMPTY
		default:
			return syscall.EIO
		}
	case codes.DeadlineExceeded:
		return syscall.ETIMEDOUT
	case codes.Unavailable, codes.Canceled:
		return syscall.EIO
	default:
		return syscall.EIO
	}
}
