//go:build dlplat && cgo

package platform

/*
#cgo windows LDFLAGS: -lkernel32

// _GNU_SOURCE 必须在这里、在任何系统头之前定义。
// 放进 .c 文件里是无效的：glibc 的特性宏在第一个系统头被 include 时就已经定型，
// 那时 .c 里的 #define 还没执行到（实测：FALLOC_FL_KEEP_SIZE 因此不可见，
// 预分配退化成了会把文件撑大的 posix_fallocate）。
#if !defined(_WIN32) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE
#endif

#include <stdlib.h>

// 平台层 C 库只在这一个带构建标签的文件里被拉进编译。
// 本包（internal/platform）以外的任何包都不 import "C"；csrc/ 里也没有 Go 文件，
// 所以默认构建（不带 -tags dlplat）连 C 代码都看不到。
// 两个实现文件都由 #ifdef 包住，同一时刻只有一个有符号。
#include "csrc/dlpform.h"
#include "csrc/dlpform_windows.c"
#include "csrc/dlpform_unix.c"
*/
import "C"

import (
	"fmt"
	"unsafe"
)

// 有 C 库：真正的预分配与映射（Windows 上是 CreateFileMappingW / MapViewOfFile）。
const (
	mmapSupported     = true
	preallocSupported = true
)

// cgoBackend 持有 C 侧的不透明句柄。
//
// 映射基址（MapViewOfFile / mmap 的返回值）只在 C 结构体里，Go 侧拿不到，
// 因此不需要 uintptr → unsafe.Pointer 往返：写入时 Go 只把字节切片指针传进去，
// C 侧直接 memcpy。
type cgoBackend struct {
	p *C.dlpf_file
}

func openBackend(path string, total int64) (backend, error) {
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))

	h := C.dlpf_open(cpath, C.longlong(total))
	if h == nil {
		return nil, cgoError("open", 0)
	}
	return &cgoBackend{p: h}, nil
}

func (b *cgoBackend) prealloc(size int64) error {
	if rc := int(C.dlpf_prealloc(b.p, C.longlong(size))); rc != 0 {
		return cgoError("prealloc", int64(rc))
	}
	return nil
}

func (b *cgoBackend) mapFile() error {
	if rc := int(C.dlpf_map(b.p)); rc != 0 {
		return cgoError("map", int64(rc))
	}
	return nil
}

func (b *cgoBackend) write(p []byte, off int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	n := int64(C.dlpf_write(b.p, unsafe.Pointer(&p[0]), C.longlong(len(p)), C.longlong(off)))
	if n < 0 {
		return 0, cgoError("write", n)
	}
	return int(n), nil
}

func (b *cgoBackend) read(p []byte, off int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	n := int64(C.dlpf_read(b.p, unsafe.Pointer(&p[0]), C.longlong(len(p)), C.longlong(off)))
	if n < 0 {
		return 0, cgoError("read", n)
	}
	return int(n), nil
}

func (b *cgoBackend) syncFile() error {
	if rc := int(C.dlpf_sync(b.p)); rc != 0 {
		return cgoError("sync", int64(rc))
	}
	return nil
}

func (b *cgoBackend) closeFile() error {
	if b.p == nil {
		return nil
	}
	rc := int(C.dlpf_close(b.p))
	b.p = nil
	if rc != 0 {
		return cgoError("close", int64(rc))
	}
	return nil
}

// cgoError 取 C 侧最近一次错误的可读描述。
//
// dlpf_last_error 的缓冲是线程局部的：失败与读取在同一次 cgo 调用序列里，
// 正常都能拿到描述；极端情况下（goroutine 在两次 cgo 调用之间换了系统线程）
// 描述可能为空，所以错误信息始终带上数值码。
func cgoError(op string, code int64) error {
	msg := C.GoString(C.dlpf_last_error())
	if msg == "" {
		return fmt.Errorf("dlpform: %s failed (error code %d)", op, code)
	}
	return fmt.Errorf("dlpform: %s failed: %s (error code %d)", op, msg, code)
}
