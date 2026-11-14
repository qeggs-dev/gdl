//go:build linux

package core

import (
	"os"
	"syscall"
)

// falloc 用 fallocate 一次性占住空间（块已分配，但文件大小不变）。
func falloc(f *os.File, size int64) error {
	return syscall.Fallocate(int(f.Fd()), 0, 0, size)
}
