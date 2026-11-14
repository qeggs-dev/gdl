//go:build windows

package core

import (
	"os"
	"syscall"
	"unsafe"

	"gdl/internal/platform"
)

var (
	kernel32                       = syscall.NewLazyDLL("kernel32.dll")
	procSetFileInformationByHandle = kernel32.NewProc("SetFileInformationByHandle")
)

// fileAllocationInfo 与 windows.h 里的 FILE_ALLOCATION_INFO 字节一致
// （只有一个 LARGE_INTEGER AllocationSize）。
type fileAllocationInfo struct {
	AllocationSize int64
}

// FileAllocationInfo 的类号是 5（Vista+）。
//
// 注意不是 18：18 是 FileIdInfo，它要 24 字节的 FILE_ID_INFO，拿 18 去传
// 8 字节的 FILE_ALLOCATION_INFO 只会得到 ERROR_INVALID_PARAMETER(87)。
// 预分配失败又常被调用方忽略，于是看起来"生效了"，实际一个簇都没占。
const fileAllocationInfoClass = 5

// preallocFile 优先走 internal/platform：cgo 下由 C 库调 SetFileInformationByHandle。
// CGO_ENABLED=0 时平台层报告不支持，退回下面的 syscall 实现——两者语义一致，
// 所以无 cgo 的 Windows 构建也不会丢掉预分配。
func preallocFile(f *os.File, size int64) error {
	if platform.PreallocateSupported() {
		if err := platformPrealloc(f, size); err == nil {
			return nil
		}
	}
	return preallocFileSyscall(f, size)
}

// preallocFileSyscall 用 SetFileInformationByHandle 直接向文件系统申请空间。
//
// 这不是「写零」：NTFS 会立刻分配簇并把文件标成已分配，
// 后续写入不会因为磁盘满而在中途失败。
func preallocFileSyscall(f *os.File, size int64) error {
	info := fileAllocationInfo{AllocationSize: size}
	r, _, err := procSetFileInformationByHandle.Call(
		f.Fd(),
		uintptr(fileAllocationInfoClass),
		uintptr(unsafe.Pointer(&info)),
		unsafe.Sizeof(info),
	)
	if r == 0 {
		return err
	}
	return nil
}

// newMmapWriter 在 Windows 上通过平台层建立真正的内存映射。
//
// 以前这里直接返回错误（Windows 降级为直写），原因是 MapViewOfFile 返回 uintptr，
// 转成 Go 的 []byte 必须做 uintptr → unsafe.Pointer 往返，go vet 判为 possible misuse。
// 现在映射基址只保存在 C 结构体里（internal/platform/csrc），Go 侧拿的是不透明句柄，
// 读写由 C 侧 memcpy 完成——unsafe 往返整条消失，Windows 不再降级。
func newMmapWriter(f *os.File, total int64) (writer, error) {
	return platformMappedWriter(f, total)
}
