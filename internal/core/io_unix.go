//go:build !windows

package core

import (
	"os"
	"syscall"

	"gdl/internal/platform"
)

// preallocFile 优先走平台层（posix_fallocate / ftruncate 兜底）；
// 平台层不可用（CGO_ENABLED=0）时退回本机原语。
func preallocFile(f *os.File, size int64) error {
	if platform.PreallocateSupported() {
		if err := platformPrealloc(f, size); err == nil {
			return nil
		}
	}
	if err := falloc(f, size); err != nil {
		return ErrPreallocUnsupported
	}
	return nil
}

// newMmapWriter 优先走平台层；平台层不可用时退回 syscall.Mmap。
//
// Unix 的 syscall.Mmap 是纯 Go 的（不需要 cgo），所以 CGO_ENABLED=0 的 Linux
// 构建仍然有真正的映射，不会因为平台层缺席而退化。
func newMmapWriter(f *os.File, total int64) (writer, error) {
	if w, err := platformMappedWriter(f, total); err == nil {
		return w, nil
	}
	return newSyscallMmapWriter(f, total)
}

type mmapWriter struct {
	f    *os.File
	data []byte
}

func newSyscallMmapWriter(f *os.File, total int64) (writer, error) {
	if total <= 0 {
		return nil, ErrPreallocUnsupported
	}
	data, err := syscall.Mmap(int(f.Fd()), 0, int(total), syscall.PROT_WRITE|syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return nil, err
	}
	return &mmapWriter{f: f, data: data}, nil
}

func (w *mmapWriter) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 || off+int64(len(p)) > int64(len(w.data)) {
		return 0, os.ErrInvalid
	}
	return copy(w.data[off:], p), nil
}

func (w *mmapWriter) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off+int64(len(p)) > int64(len(w.data)) {
		return 0, os.ErrInvalid
	}
	return copy(p, w.data[off:]), nil
}

// Sync 用 fsync 而不是 msync。
//
// 两个原因：
//  1. Linux 的 syscall 包没有 Msync（只有 darwin/bsd 有），用它会让
//     GOOS=linux 直接编不过——而 io_unix.go 只在非 Windows 编译，
//     在 Windows 上永远发现不了这个错误；
//  2. fsync 刷的本来就是该 inode 的脏页，映射写脏的页也在里面，
//     语义上够用。
func (w *mmapWriter) Sync() error { return w.f.Sync() }

func (w *mmapWriter) Close() error {
	if w.data != nil {
		err := syscall.Munmap(w.data)
		w.data = nil
		return err
	}
	return nil
}
