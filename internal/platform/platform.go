// Package platform 是 gdl 的落盘平台层：一套 Go API，按构建标签切实现。
//
//	默认构建（不带 -tags dlplat）
//	        纯 Go：os.File + Truncate。映射与预分配都报告「不支持」，由
//	        internal/core 退回它自己的平台原语（Windows 的
//	        SetFileInformationByHandle、Unix 的 fallocate / syscall.Mmap）。
//	        产物与引入平台层之前完全一致：不编译任何 C 代码、无 cgo 依赖。
//
//	-tags dlplat（且 CGO_ENABLED=1）
//	        调 internal/platform/csrc 里的 C 库：Windows 走 CreateFileW /
//	        SetFileInformationByHandle / CreateFileMappingW，Unix 走 open /
//	        posix_fallocate / mmap。映射基址只保存在 C 结构体里，Go 侧只拿到
//	        不透明句柄——不需要 uintptr → unsafe.Pointer 的往返。
//
//	-tags dlplat 但 CGO_ENABLED=0
//	        配置错误：ErrNeedsCGO，进程启动即失败（见 platform_nocgo.go），
//	        不会悄悄退回纯 Go。
//
// 语义约定：
//   - Open(path, total) 创建/打开文件并把长度定为 total；total < 0 表示不动长度。
//   - 读写偏移必须落在 [0, total) 内，越界返回 ErrOutOfRange；
//     未指定 total（负数）时不做 Go 侧边界检查。
//   - Map 之后 WriteAt/ReadAt 是纯内存拷贝（C 侧 memcpy），不再走系统调用。
//   - Close 可以重复调用，第二次是空操作。
package platform

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

// ErrUnsupported 表示当前构建 / 平台没有这个能力（典型情形是 CGO_ENABLED=0 时的映射）。
var ErrUnsupported = errors.New("platform: operation not supported on this platform")

// ErrOutOfRange 表示偏移 + 长度越过了文件定长。
var ErrOutOfRange = errors.New("platform: offset out of range")

// File 是一个定长文件。映射建立之后，读写就是内存拷贝。
//
// 同一个 File 可以被多个 goroutine 并发读写**不同偏移**：映射建立后
// C 侧只做 memcpy，没有共享可变状态；Go 侧的互斥只保护「关闭 / 映射 / 预分配」
// 这类状态变更，不让 Close 在别人写的时候把底层句柄释放掉。
type File struct {
	path  string
	total int64
	b     backend

	mu     sync.RWMutex
	mapped bool
	closed bool
}

// backend 是按构建选择的实现。
type backend interface {
	prealloc(size int64) error
	mapFile() error
	write(p []byte, off int64) (int, error)
	read(p []byte, off int64) (int, error)
	syncFile() error
	closeFile() error
}

// Open 创建/打开文件并把长度定为 total（total < 0 表示保持原长度）。
func Open(path string, total int64) (*File, error) {
	b, err := openBackend(path, total)
	if err != nil {
		return nil, err
	}
	return &File{path: path, total: total, b: b}, nil
}

// Path 返回打开时使用的路径。
func (f *File) Path() string { return f.path }

// Preallocate 预分配 size 字节空间；不改变文件长度。
// 平台不支持时返回 ErrUnsupported。
func (f *File) Preallocate(size int64) error {
	if size <= 0 {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return os.ErrClosed
	}
	return f.b.prealloc(size)
}

// Map 建立整文件的读写映射。成功后 WriteAt/ReadAt 走内存拷贝。
// 平台不支持时返回 ErrUnsupported；重复调用是空操作。
func (f *File) Map() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return os.ErrClosed
	}
	if f.mapped {
		return nil
	}
	if err := f.b.mapFile(); err != nil {
		return err
	}
	f.mapped = true
	return nil
}

// IsMapped 报告当前是否已建立映射。
func (f *File) IsMapped() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.mapped && !f.closed
}

// WriteAt 在 off 处写入 p。
func (f *File) WriteAt(p []byte, off int64) (int, error) {
	if err := f.rangeCheck(int64(len(p)), off); err != nil {
		return 0, err
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	n, err := f.b.write(p, off)
	if err != nil {
		return n, err
	}
	if n < len(p) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

// ReadAt 从 off 处读取 p。短读返回 io.EOF。
func (f *File) ReadAt(p []byte, off int64) (int, error) {
	if err := f.rangeCheck(int64(len(p)), off); err != nil {
		return 0, err
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	n, err := f.b.read(p, off)
	if err != nil {
		return n, err
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// Sync 把数据刷到磁盘（映射路径会先 FlushViewOfFile / msync）。
func (f *File) Sync() error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return os.ErrClosed
	}
	return f.b.syncFile()
}

// Close 解除映射并关闭句柄。重复调用安全。
func (f *File) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil
	}
	f.closed = true
	f.mapped = false
	return f.b.closeFile()
}

// MMapSupported 报告当前构建是否支持文件映射。
func MMapSupported() bool { return mmapSupported }

// PreallocateSupported 报告当前构建是否支持真正的预分配（不改变文件长度）。
func PreallocateSupported() bool { return preallocSupported }

func (f *File) rangeCheck(n, off int64) error {
	if n < 0 || off < 0 {
		return fmt.Errorf("%w: off=%d n=%d", ErrOutOfRange, off, n)
	}
	if f.total < 0 {
		return nil
	}
	if off > f.total || n > f.total-off {
		return fmt.Errorf("%w: off=%d n=%d total=%d", ErrOutOfRange, off, n, f.total)
	}
	return nil
}
