package core

import "fmt"

// Planner 是跨资源的调度策略。与 -fst / -dp 一一对应，两者互斥。
type Planner uint8

const (
	// PlannerFixed 规则固定：按固定公式一次算定，之后只在通道集变化时
	// 用同一公式重算。不读运行中的实测速率，因此完全可复现。
	PlannerFixed Planner = iota
	// PlannerDynamic 每拍重解：按实测网络与磁盘重算分配表。
	PlannerDynamic
)

func (p Planner) String() string {
	if p == PlannerDynamic {
		return "dynamic"
	}
	return "fixed"
}

// Budget 是三层并发预算 + 若干开关。
//
//	全局：MaxConns / MinConns
//	主机：MaxPerHost / MinPerHost
//	资源：MaxHostsPerRes / MinHostsPerRes
type Budget struct {
	MaxConns       int  // -px 全局并发上限
	MinConns       int  // -pm 全局保底（与 Dynamic 互斥）
	MaxPerHost     int  // -hpx 单主机上限
	MinPerHost     int  // -hpm 单主机保底；0 表示不做粘连
	MaxHostsPerRes int  // -rpx 单资源最多几台主机
	MinHostsPerRes int  // -rpm 单资源最少主机数，不足即失败
	MultiHost      bool // -mh 允许单资源跨主机
	Verify         bool // -vf 强制校验（任务必须给 hash）
	Seq            bool // -seq 单资源单流顺序写，不续传
	ForceAddr      bool // --faddr 强制所有源支持 Range
	Planner        Planner
}

// DefaultBudget 返回默认预算：全局 16 条、每主机 4 条、单资源默认不跨主机。
//
// MultiHost 默认关闭是刻意的：-mh 是「允许」不是「默认」，
// 打开它意味着同一份文件会被拆到多个来源上拼装，风险自负。
func DefaultBudget() Budget {
	return Budget{
		MaxConns:       1024,
		MaxPerHost:     64,
		MaxHostsPerRes: 1,
		MinHostsPerRes: 1,
		MultiHost:      false,
		Planner:        PlannerFixed,
	}
}

// Normalize 填默认值并做软钳制，返回被钳制的说明（供 CLI 打成警告）。
func (b Budget) Normalize() (Budget, []string) {
	d := DefaultBudget()
	var warns []string

	if b.MaxConns <= 0 {
		b.MaxConns = d.MaxConns
	}
	if b.MaxPerHost <= 0 {
		b.MaxPerHost = d.MaxPerHost
	}
	if b.MaxHostsPerRes <= 0 {
		b.MaxHostsPerRes = d.MaxHostsPerRes
	}
	if b.MinHostsPerRes <= 0 {
		b.MinHostsPerRes = 1
	}

	// -mh 关闭的前提下，多主机参数没有意义，钳到 1 而不是报错：
	// 用户只是想单源下载，不该因此失败。
	if !b.MultiHost {
		if b.MaxHostsPerRes > 1 {
			warns = append(warns, fmt.Sprintf("-rpx=%d clamped to 1 (-mh is off, a single resource stays on one host)", b.MaxHostsPerRes))
			b.MaxHostsPerRes = 1
		}
		if b.MinHostsPerRes > 1 {
			warns = append(warns, fmt.Sprintf("-rpm=%d clamped to 1 (-mh is off, a single resource stays on one host)", b.MinHostsPerRes))
			b.MinHostsPerRes = 1
		}
	}
	// 低完整性/顺序写模式下，跨主机与强制寻址都不成立。
	if b.Seq {
		if b.MaxHostsPerRes > 1 {
			b.MaxHostsPerRes = 1
		}
		b.MinHostsPerRes = 1
	}
	// 单主机上限不超过全局上限。
	if b.MaxPerHost > b.MaxConns {
		b.MaxPerHost = b.MaxConns
	}
	if b.MinPerHost > b.MaxPerHost {
		b.MinPerHost = b.MaxPerHost
	}
	if b.MinConns > b.MaxConns {
		b.MinConns = b.MaxConns
	}
	return b, warns
}

// Validate 检查硬冲突。这类冲突一律报错，不做猜测性取舍。
func (b Budget) Validate() error {
	if b.MaxConns <= 0 {
		return fmt.Errorf("%w: -px must be greater than 0", ErrBadBudget)
	}
	if b.Planner == PlannerDynamic {
		if b.MinConns > 0 {
			return fmt.Errorf("%w: -dp conflicts with -pm (dynamic mode has no minimum budget)", ErrBadBudget)
		}
		if b.MinPerHost > 0 {
			return fmt.Errorf("%w: -dp conflicts with -hpm (stickiness is a by-product of the minimum)", ErrBadBudget)
		}
	}
	if b.MinConns > b.MaxConns {
		return fmt.Errorf("%w: -pm(%d) must not exceed -px(%d)", ErrBadBudget, b.MinConns, b.MaxConns)
	}
	if b.MinPerHost > b.MaxPerHost {
		return fmt.Errorf("%w: -hpm(%d) must not exceed -hpx(%d)", ErrBadBudget, b.MinPerHost, b.MaxPerHost)
	}
	if b.MinHostsPerRes > b.MaxHostsPerRes {
		return fmt.Errorf("%w: -rpm(%d) must not exceed -rpx(%d)", ErrBadBudget, b.MinHostsPerRes, b.MaxHostsPerRes)
	}
	if !b.MultiHost && b.MinHostsPerRes > 1 {
		return fmt.Errorf("%w: -rpm>1 requires -mh", ErrBadBudget)
	}
	if b.Seq {
		if b.MaxHostsPerRes > 1 || b.MinHostsPerRes > 1 || b.MultiHost {
			return fmt.Errorf("%w: -seq conflicts with -rpx/-rpm/-mh (a single resource has one sequential stream)", ErrBadBudget)
		}
		if b.ForceAddr {
			return fmt.Errorf("%w: -seq conflicts with --faddr (a sequential stream sends no Range, so addressable support cannot be checked)", ErrBadBudget)
		}
	}
	return nil
}
