// Package core 是多来源分片下载内核。
//
// 三条设计主线：
//
//  1. 单所有者调度。只有 run() 所在的 goroutine 读写任务状态；其余 goroutine
//     只做「领一片、下载、写盘、上报」这一件事，不碰任何共享结构。因此调度
//     逻辑不需要锁，可以按单线程程序来推理和测试。
//
//  2. 数据面不离进程。网络、内存缓冲、磁盘写入全部在核心内完成，片用 WriteAt
//     直接写到最终文件的偏移上，没有临时片文件、没有拼接步骤。
//
//  3. 对外只有事件流。生命周期事件（加入 / 元信息 / 完成 / 失败 / 暂停…）
//     不可丢；状态帧（tick）可丢，且内容是绝对值，丢一帧由下一帧自然治愈。
package core

import (
	"encoding/json"
	"net/http"
	"time"
)

// TaskID 是任务标识。纯内核自增，不与任何外部协议绑定的 id 格式有关。
type TaskID int64

// TaskState 是任务的公开状态机。
//
// 注意这里没有「blocked」：所有来源都不可用时任务仍是 active，只是速度归零，
// 由 options.BlockTimeout 决定多久之后升级为 failed。
type TaskState uint8

const (
	StatePending TaskState = iota // 已登记，正在探测元信息
	StateActive                   // 正在下载
	StatePaused                   // 用户暂停，保留已写区间
	StateComplete                 // 已完成
	StateFailed                   // 终态失败
	StateRemoved                  // 用户取消
)

func (s TaskState) String() string {
	switch s {
	case StatePending:
		return "pending"
	case StateActive:
		return "active"
	case StatePaused:
		return "paused"
	case StateComplete:
		return "complete"
	case StateFailed:
		return "failed"
	case StateRemoved:
		return "removed"
	}
	return "unknown"
}

// LaneState 是单条通道（一个 URL × 一个代理）的熔断状态。
type LaneState uint8

const (
	LaneHealthy  LaneState = iota // 正常
	LaneHalfOpen                  // 冷却结束，放一个探测请求
	LaneOpen                      // 熔断中，冷却期内不使用
	LaneDead                      // 已摘除：致命错误 / 长度不一致 / 不支持 Range
	LaneProbing                   // 正在探测、尚未验证，不可派发
)

func (s LaneState) String() string {
	switch s {
	case LaneHealthy:
		return "healthy"
	case LaneHalfOpen:
		return "half-open"
	case LaneOpen:
		return "open"
	case LaneDead:
		return "dead"
	case LaneProbing:
		return "probing"
	}
	return "unknown"
}

// Options 是引擎级参数。
//
// 与「推送节奏」有关的只有 TickInterval：它同时是合并窗口和保底心跳，
// 也就是上一轮讨论里的 MIN = MAX = TickInterval 的退化形式。
type Options struct {
	TickInterval        time.Duration // 状态帧周期（同时也是保底推送间隔）
	MaxTotalConcurrency int           // 全局同时在飞的请求数
	MaxPerTask          int           // 单任务并发上限（spec.Concurrency 为 0 时使用）
	MaxPerLane          int           // 单通道并发上限
	PieceSize           int64         // 默认片大小
	Align               int64         // 片边界对齐粒度（-alg），0 = 不对齐
	MinPieceSize        int64         // 尾部二分的最小片
	ProbeSize           int64         // 探测时每通道读多少字节
	SmallFile           int64         // 总长不超过它就单请求直下（-sft），0 = 关闭
	ProbeTimeout        time.Duration // 单通道探测超时
	BlockTimeout        time.Duration // 全部通道不可用多久之后判失败
	StateDir            string        // 断点续传状态目录；空 = 不持久化
	CooldownBase        time.Duration // 熔断冷却基数
	CooldownMax         time.Duration // 熔断冷却上限
	UserAgent           string

	// Budget 是三层并发预算与调度模式（-px/-pm/-hpx/-hpm/-rpx/-rpm/-mh/-vf/-seq/--faddr/-dp/-fst）。
	// 留空时由上面的旧字段折算，保证既有调用方行为不变。
	Budget Budget

	// PushURL 是 -pp：事件上报的 base_url，内核 POST <base>/events。
	PushURL      string
	PushInterval time.Duration // 上报批量间隔，默认 200ms
	// PushMode 选择上报传输方式：-ppw 长连接 WebSocket、-pps HTTP 流式。
	PushMode PushMode
	// WSPingInterval 是 -wsp：WebSocket 上报的 ping 间隔；0 表示不保活。
	WSPingInterval time.Duration
	// WSPingWait 是 -wspt：等待回应的窗口；0 表示等于 WSPingInterval。
	WSPingWait time.Duration
	// FastStartGrace 是快速启动时为「首选 URL」留的宽限期：
	// 其它通道先报总长时，最多等这么久，避免多镜像长度不一致时结果不可复现。
	FastStartGrace time.Duration

	// Preallocate 是 -sf：提前向系统申请整份空间（不支持则降级为 truncate）。
	Preallocate bool
	// MMap 是 -mp：把文件映射进内存，写入变成内存拷贝。
	MMap bool
	// BufferedIO 是 -bio <字节>：先攒在内存，超限时把最大连续段合并成一次大写入。
	// 与 MMap 互斥（同时给时以 BufferedIO 为准）。
	BufferedIO int64

	// VerifySampleEvery 是 -vfs：每完成这么多片就抽一片做内容校验；0 表示关闭。
	// 校验会向另一条通道取同样区间，与磁盘上已有的字节逐字节比对。
	VerifySampleEvery int
	// VerifySampleSize 是抽样校验比对多少字节，默认 64 KiB。
	VerifySampleSize int64

	// WarmupWindow 是 -dpw：动态模式的预热窗口；0 表示不预热。
	// 窗口内每个任务只放 1 条连接，用来在真实链路上量出各主机的稳态速率，
	// 同时后台做一次磁盘写入基线。窗口结束后才按计划放量。
	WarmupWindow time.Duration
	// PushHeaders 是 -ppa：附加上报请求的头（鉴权用），与下载头的 -hds 分开。
	PushHeaders http.Header

	// Inbound 处理服务端经 WS 下发的文本帧（动态提交新任务）。
	// 只在 PushMode 为 WebSocket 且非 nil 时生效；回调在独立 goroutine 里执行。
	Inbound func(payload []byte)
	// Headers 是 -hds：附加到每个下载请求的请求头（保留头不允许覆盖）。
	Headers http.Header
}

// DefaultOptions 返回一组面向家用宽带的默认值。
func DefaultOptions() Options {
	return Options{
		TickInterval:        300 * time.Millisecond,
		MaxTotalConcurrency: 1024,
		MaxPerTask:          64,
		MaxPerLane:          64,
		PieceSize:           4 << 20,
		MinPieceSize:        512 << 10,
		ProbeSize:           64 << 10,
		SmallFile:           256 << 10, // -sft 默认 256 KiB：再小就不值得分片
		ProbeTimeout:        6 * time.Second,
		BlockTimeout:        10 * time.Minute,
		CooldownBase:        4 * time.Second,
		CooldownMax:         5 * time.Minute,
		UserAgent:           "gdl/0.1",
	}
}

// TaskSpec 是加入任务时提供的输入。
type TaskSpec struct {
	URLs    []string // 主 URL + 镜像，视为同一份文件
	Proxies []string // 可选：每个 URL 与每个代理两两组合成一条通道；空 = 直连
	Dir     string   // 下载根目录
	Out     string   // 文件名（可含子目录）；空 = 从 URL 推导

	SHA256 string   // 可选：完整校验的摘要（字段名沿用 SHA256，但按 Algo/长度可支持 md5/sha1/sha512）
	Algo   HashAlgo // 可选：摘要算法；空/零值按 SHA256，也会从摘要长度自动推断
	Verify bool   // 不清空：SHA256 非空时自动为 true

	Concurrency int   // 单任务并发；0 = Options.MaxPerTask
	PieceSize   int64 // 片大小；0 = Options.PieceSize

	// IndexPath 是索引文件路径：空 = 默认写在 <输出文件>.idx；"off" = 不写。
	// 索引记录「每个区间是谁下的」与各源统计，用于事后定点修复与下次选源。
	IndexPath string
	// ExcludeURLs 是 -es：这些源下载过的区间会被重新下载（需配合 RedoExcluded）。
	ExcludeURLs []string
	// CopyTo 是 -cpy：把输出写到这个新文件（而不是对照 -o 推导出的原目标）。
	// 相对路径按 Dir 解析；状态文件与索引都跟着它走。
	CopyTo string

	// RedoExcluded 是 -rty：只重下被排除源写过的区间，其余保留。
	RedoExcluded bool
}

// LaneFrame 是单通道的对外快照。
type LaneFrame struct {
	ID       int       `json:"id"`
	URL      string    `json:"url"`
	Proxy    string    `json:"proxy,omitempty"`
	State    LaneState `json:"state"`
	Speed    int64     `json:"speed"` // bytes/s
	Inflight int       `json:"inflight"`
	Cap      int       `json:"cap"`
	Done     int64     `json:"done"` // 该通道累计写入字节
}

// TaskFrame 是单任务的对外快照。它只装「不能廉价重算」的字段：
// 进度百分比、剩余时间、位图之类属于表现层的事，一律不进来。
type TaskFrame struct {
	ID        TaskID      `json:"id"`
	Rev       uint64      `json:"rev"`
	State     TaskState   `json:"state"`
	Total     int64       `json:"total"`
	Completed int64       `json:"completed"`
	Speed     int64       `json:"speed"` // bytes/s，滑动窗口采样
	Inflight  int         `json:"inflight"`
	Pending   int         `json:"pending"`
	// Path 是最终文件路径：给 UI 显示用（aria2 兼容层的 files[] 依赖它）。
	// 不从外部推导，是因为 -cpy / 索引都可能在运行中改变落点。
	Path      string      `json:"path,omitempty"`
	Lanes     []LaneFrame `json:"lanes,omitempty"`
	Err       string      `json:"err,omitempty"`
}

// ErrorKind 是上报用的错误分类。用户要能一眼看出「是 DNS 还是协议不支持」，
// 所以错误不能只压成一个字符串。
type ErrorKind uint8

const (
	ErrKindNone ErrorKind = iota
	ErrKindDNS            // 域名解析失败
	ErrKindTLS            // 证书 / 握手
	ErrKindProtocol       // 协议不支持（非 http/https）
	ErrKindStatus         // HTTP 状态码错误
	ErrKindTimeout        // 超时
	ErrKindRange          // Range 语义不诚实
	ErrKindSize           // 远端长度变化
	ErrKindHash           // 校验不通过
	ErrKindDisk           // 落盘失败
	ErrKindConnect        // 连不上对端（拒绝、重置、不可达）
	ErrKindOther          //
)

func (k ErrorKind) String() string {
	switch k {
	case ErrKindDNS:
		return "dns"
	case ErrKindTLS:
		return "tls"
	case ErrKindProtocol:
		return "protocol"
	case ErrKindStatus:
		return "status"
	case ErrKindTimeout:
		return "timeout"
	case ErrKindRange:
		return "range"
	case ErrKindSize:
		return "size"
	case ErrKindHash:
		return "hash"
	case ErrKindDisk:
		return "disk"
	case ErrKindConnect:
		return "connect"
	case ErrKindNone:
		return "none"
	}
	return "other"
}

// EventKind 区分两类事件：离散的生命周期事件、可丢的状态帧。
type EventKind uint8

const (
	EvAdded     EventKind = iota // 任务已登记
	EvMeta                       // 元信息解析完（Total 已确定）
	EvStarted                    // 开始传输
	EvPaused                     //
	EvResumed                    //
	EvCompleted                  //
	EvFailed                     //
	EvRemoved                    //
	EvLaneDown                   // 通道熔断
	EvLaneUp                     // 通道恢复
	EvTick                       // 状态帧（可丢）
	EvVerifyStart                // 开始校验
	EvVerifyOK                   // 校验通过
	EvVerifyFail                 // 校验失败
	EvError                      // 带分类的错误（DNS / 协议 / 状态码…）
)

func (k EventKind) String() string {
	switch k {
	case EvAdded:
		return "added"
	case EvMeta:
		return "meta"
	case EvStarted:
		return "started"
	case EvPaused:
		return "paused"
	case EvResumed:
		return "resumed"
	case EvCompleted:
		return "completed"
	case EvFailed:
		return "failed"
	case EvRemoved:
		return "removed"
	case EvLaneDown:
		return "lane-down"
	case EvLaneUp:
		return "lane-up"
	case EvTick:
		return "tick"
	case EvVerifyStart:
		return "verify-start"
	case EvVerifyOK:
		return "verify-ok"
	case EvVerifyFail:
		return "verify-fail"
	case EvError:
		return "error"
	}
	return "unknown"
}

// Loseable 表示该事件允许丢失（只对状态帧成立）。
func (k EventKind) Loseable() bool { return k == EvTick }

// Event 是订阅方唯一能看到的东西。
//
// Seq 全局单调；快照里带上当时的 Seq，订阅方据此判断从哪里续上。
type Event struct {
	Seq  uint64    `json:"seq"`
	At   time.Time `json:"at"`
	Kind EventKind `json:"kind"`
	Task TaskID    `json:"task"`
	// Frame 用于单任务事件；Frames 用于 EvTick 批量帧。
	Frame  TaskFrame   `json:"frame"`
	Frames []TaskFrame `json:"frames,omitempty"`
	Detail string      `json:"detail,omitempty"`
	// Kind 为 EvError 时给出错误分类，便于上报端分类聚合。
	ErrKind ErrorKind `json:"errKind,omitempty"`
}

// MarshalJSON 让上报负载里的事件类型是可读字符串而不是数字。
func (k EventKind) MarshalJSON() ([]byte, error) { return json.Marshal(k.String()) }

// UnmarshalJSON 同时接受字符串与数字，方便接收端用同一份结构体回读。
func (k *EventKind) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		for v := EvAdded; v <= EvError; v++ {
			if v.String() == s {
				*k = v
				return nil
			}
		}
		*k = EvAdded
		return nil
	}
	var n uint8
	if err := json.Unmarshal(b, &n); err != nil {
		return err
	}
	*k = EventKind(n)
	return nil
}

// MarshalJSON 同理，错误分类也走字符串。
func (k ErrorKind) MarshalJSON() ([]byte, error) { return json.Marshal(k.String()) }

// UnmarshalJSON 接受字符串或数字。
func (k *ErrorKind) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		for v := ErrKindNone; v <= ErrKindOther; v++ {
			if v.String() == s {
				*k = v
				return nil
			}
		}
		*k = ErrKindOther
		return nil
	}
	var n uint8
	if err := json.Unmarshal(b, &n); err != nil {
		return err
	}
	*k = ErrorKind(n)
	return nil
}

// Snapshot 是冷启动锚点：一次性全量，之后只收增量。
type Snapshot struct {
	Seq   uint64      `json:"seq"`
	Tasks []TaskFrame `json:"tasks"`
}
