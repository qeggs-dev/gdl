//go:build dlplat && !cgo

package platform

import "errors"

// ErrNeedsCGO 表示「加了 -tags dlplat，但没有 CGO_ENABLED=1」。
//
// 构建标签 dlplat 的语义是「把平台层 C 库编进来」。没有 cgo，C 库根本不存在，
// 这种情况必须当场失败：否则会得到一个「看起来启用了平台层、实际全走纯 Go」的
// 二进制——正是这次改造要避免的静默降级。
var ErrNeedsCGO = errors.New("platform: build tag dlplat requires CGO_ENABLED=1 (the C platform layer was not compiled in)")

func init() {
	// 构建配置错误不应该等到第一次 -mp 才被发现，也不应该被 core 的
	// 「映射失败就退回直写」逻辑吃掉。这里直接终止进程，错误信息就是 ErrNeedsCGO。
	panic(ErrNeedsCGO)
}

const (
	mmapSupported     = false
	preallocSupported = false
)

func openBackend(path string, total int64) (backend, error) { return nil, ErrNeedsCGO }
