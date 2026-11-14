//go:build !dlplat

package platform

import "os"

// 默认构建（不带 -tags dlplat）：平台层退回纯 Go，只做 os.File + Truncate。
//
// 映射与预分配都报告"不支持"，由 internal/core 再退回它自己的平台原语
// （Windows 的 SetFileInformationByHandle、Unix 的 fallocate / syscall.Mmap）。
// 这样默认产物与引入平台层之前完全一致：纯 Go、没有 cgo 依赖、体积不变。
const (
	mmapSupported     = false
	preallocSupported = false
)

type pureBackend struct{ f *os.File }

func openBackend(path string, total int64) (backend, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if total >= 0 {
		fi, err := f.Stat()
		if err != nil {
			f.Close()
			return nil, err
		}
		if fi.Size() != total {
			if err := f.Truncate(total); err != nil {
				f.Close()
				return nil, err
			}
		}
	}
	return &pureBackend{f: f}, nil
}

func (b *pureBackend) prealloc(size int64) error { return ErrUnsupported }
func (b *pureBackend) mapFile() error            { return ErrUnsupported }

func (b *pureBackend) write(p []byte, off int64) (int, error) { return b.f.WriteAt(p, off) }
func (b *pureBackend) read(p []byte, off int64) (int, error)  { return b.f.ReadAt(p, off) }
func (b *pureBackend) syncFile() error                        { return b.f.Sync() }
func (b *pureBackend) closeFile() error                       { return b.f.Close() }
