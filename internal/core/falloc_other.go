//go:build !linux && !windows

package core

import "os"

// falloc 在这些平台上没有通用原语（darwin 要 fcntl F_PREALLOCATE），
// 直接报不支持，由上层降级为 truncate。
func falloc(f *os.File, size int64) error { return ErrPreallocUnsupported }
