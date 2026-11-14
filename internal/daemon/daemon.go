// Package daemon 把 gdl 内核包成一个常驻服务。
//
// 与 get 子命令的区别只在生命周期：get 在任务结束后退出，daemon 一直挂着，
// 靠 aria2 JSON-RPC 收任务、查状态、控制，靠本地 ctl 端点接受
// list / pause / resume / cancel。
//
// 设计约束：
//
//   - 不做守护化、不 fork（Windows 上进程托管交给 nssm / 计划任务之类的外部工具）；
//   - 只有收到退出信号才停，任务下完继续等服务；
//   - 单实例判定复用 ctl 已有的 <状态目录>/gdl-ctl.json（token + 端口），
//     不引入新的锁文件格式：文件在、端口还活着、ctl 协议能正常应答，
//     就认定已有实例在跑；
//   - 退出时先暂停再关引擎：Pause 保留已写区间，Cancel 会删临时文件，
//     用 Cancel 退出会让「重启后未完成任务续传」直接失去意义。
package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"gdl/internal/aria2"
	"gdl/internal/core"
	"gdl/internal/ctl"
)

const (
	// DefaultRPCAddr 是 aria2 JSON-RPC 的默认监听地址（与 aria2 的默认端口一致）。
	DefaultRPCAddr = "127.0.0.1:6800"
	// DefaultStopTimeout 是优雅退出的窗口。
	DefaultStopTimeout = 5 * time.Second
)

// ErrAlreadyRunning 表示同一状态目录已有实例在跑。调用方可以用 errors.Is 判定。
var ErrAlreadyRunning = errors.New("gdl daemon: an instance is already running for this state dir")

// Config 是 daemon 的启动参数。零值字段按下面的规则补默认值：
//
//	Dir       空 = "."
//	StateDir  空 = <Dir>/.gdl
//	RPCAddr   空 = 127.0.0.1:6800
//	MaxConns  0  = core 的默认全局并发上限
//	MaxPerHost 0 = core 的默认单主机并发上限
//	Logf      nil = 标准 log（带时间戳，写 stderr）
type Config struct {
	Dir        string // 下载根目录
	StateDir   string // 续传状态目录，同时也是单实例判定的锚点
	RPCAddr    string // aria2 JSON-RPC 监听地址
	RPCSecret  string // aria2 RPC token；空 = 不校验
	MaxConns   int    // -px
	MaxPerHost int    // -hpx
	Logf       func(format string, args ...any)
}

// Daemon 是一个已经起来的常驻实例。Start 之后所有字段都只读。
type Daemon struct {
	cfg  Config
	logf func(format string, args ...any)

	eng     *core.Engine
	ctlSrv  *ctl.Server
	rpcSrv  *http.Server
	rpcAddr string

	cancel context.CancelFunc
	detach func() // 撤销事件订阅，让日志 goroutine 退出

	stopOnce sync.Once
	stopErr  error
}

// Start 起一个 daemon：校验参数 → 单实例判定 → 绑 RPC 端口 → 起引擎 →
// 挂事件日志 → 暴露 RPC / ctl 端点 → 恢复未完成任务。
//
// 任何一步失败都会把已经起来的部分收干净再返回错误，不会留下半开实例。
// 生命周期由 daemon 自己持有，退出走 Stop。
func Start(cfg Config) (*Daemon, error) {
	cfg, budget, err := normalize(cfg)
	if err != nil {
		return nil, err
	}

	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("gdl daemon: creating download dir %s failed: %w", cfg.Dir, err)
	}
	if err := os.MkdirAll(cfg.StateDir, 0o755); err != nil {
		return nil, fmt.Errorf("gdl daemon: creating state dir %s failed: %w", cfg.StateDir, err)
	}

	// 单实例：ctl 的发现文件 + 端口探活。端口被别的进程占着不算，
	// 必须能按 ctl 协议正常回一条 list 才认定实例还活着。
	if info, alive := probeInstance(cfg.StateDir); alive {
		return nil, fmt.Errorf("%w: pid=%d control port=%d state dir=%s",
			ErrAlreadyRunning, info.PID, info.Port, cfg.StateDir)
	}

	// 先绑端口再动状态目录：端口冲突是最常见的启动失败，
	// 这样失败时还没写任何发现文件，不会污染单实例判定。
	ln, err := net.Listen("tcp", cfg.RPCAddr)
	if err != nil {
		return nil, fmt.Errorf("gdl daemon: failed to listen on aria2 RPC address %s: %w", cfg.RPCAddr, err)
	}

	logf := cfg.Logf

	opts := core.DefaultOptions()
	opts.StateDir = cfg.StateDir // 续传状态由内核按这个目录读写
	opts.Budget = budget

	eng := core.New(opts)
	ctx, cancel := context.WithCancel(context.Background())
	d := &Daemon{
		cfg:    cfg,
		logf:   logf,
		eng:    eng,
		cancel: cancel,
	}

	eng.Start(ctx)
	cleanup := func() {
		cancel()
		eng.Close()
		_ = ln.Close()
	}

	d.logf("gdl daemon: download dir %s, state dir %s", cfg.Dir, cfg.StateDir)

	// 先订阅再恢复任务，这样恢复出来的任务的开始/完成/失败也能进日志。
	_, ch, detach, err := eng.Attach()
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("gdl daemon: subscribing to core events failed: %w", err)
	}
	d.detach = detach
	go d.logEvents(ch)

	d.rpcSrv = &http.Server{
		Handler: aria2.NewServer(&dirBackend{Backend: aria2.NewCoreBackend(eng), dir: cfg.Dir}, cfg.RPCSecret),
	}
	go func() { _ = d.rpcSrv.Serve(ln) }()
	d.rpcAddr = ln.Addr().String()
	d.logf("aria2 RPC: http://%s/jsonrpc", d.rpcAddr)

	ctlSrv, err := ctl.Start(cfg.StateDir, ctlHandler{eng: eng})
	if err != nil {
		_ = d.rpcSrv.Close()
		detach()
		cleanup()
		return nil, fmt.Errorf("gdl daemon: starting the local control endpoint failed: %w", err)
	}
	d.ctlSrv = ctlSrv
	d.logf("control endpoint: 127.0.0.1:%d (gdl list / pause / resume / cancel)", ctlSrv.Info().Port)

	if n := d.recoverTasks(); n > 0 {
		d.logf("recovered state from %s (%d unfinished tasks)", filepath.Join(cfg.StateDir, "gdl-state.json"), n)
	}
	return d, nil
}

// normalize 填默认值并把参数收敛成绝对路径。
func normalize(cfg Config) (Config, core.Budget, error) {
	if cfg.Logf == nil {
		lg := log.New(os.Stderr, "", log.LstdFlags)
		cfg.Logf = lg.Printf
	}
	if strings.TrimSpace(cfg.Dir) == "" {
		cfg.Dir = "."
	}
	dir, err := filepath.Abs(cfg.Dir)
	if err != nil {
		return cfg, core.Budget{}, fmt.Errorf("gdl daemon: resolving download dir failed: %w", err)
	}
	cfg.Dir = dir

	if strings.TrimSpace(cfg.StateDir) == "" {
		cfg.StateDir = filepath.Join(dir, ".gdl")
	} else {
		sd, err := filepath.Abs(cfg.StateDir)
		if err != nil {
			return cfg, core.Budget{}, fmt.Errorf("gdl daemon: resolving state dir failed: %w", err)
		}
		cfg.StateDir = sd
	}

	if strings.TrimSpace(cfg.RPCAddr) == "" {
		cfg.RPCAddr = DefaultRPCAddr
	}

	b := core.DefaultBudget()
	if cfg.MaxConns > 0 {
		b.MaxConns = cfg.MaxConns
	}
	if cfg.MaxPerHost > 0 {
		b.MaxPerHost = cfg.MaxPerHost
	}
	b, warns := b.Normalize()
	for _, w := range warns {
		// 这里没有终端可回显，警告交给日志。
		cfg.Logf("warning: %s", w)
	}
	if err := b.Validate(); err != nil {
		return cfg, core.Budget{}, fmt.Errorf("gdl daemon: %w", err)
	}
	return cfg, b, nil
}

// RPCAddr 返回实际监听地址（监听 :0 时是内核分配的端口）。
func (d *Daemon) RPCAddr() string { return d.rpcAddr }

// ControlPort 返回本地控制端点端口；未启用时为 0。
func (d *Daemon) ControlPort() int {
	if d.ctlSrv == nil {
		return 0
	}
	return d.ctlSrv.Info().Port
}

// Config 返回生效后的配置（目录已转绝对路径）。
func (d *Daemon) Config() Config { return d.cfg }

// Stop 优雅退出，可重复调用。顺序：
//
//  1. 关掉 RPC 监听与在处理的连接——不再接新任务；
//  2. 暂停所有未结束任务（保留已写区间，重启后才能续传）；
//  3. 等在飞请求排空（Pause 只是取消它们，回包还要由调度循环记账），
//     最多等 timeout；
//  4. 断开事件订阅、关闭引擎（引擎退出时同步写一份状态文件）；
//  5. 删除 ctl 发现文件，避免下次启动误判有实例在跑。
//
// timeout <= 0 时用 DefaultStopTimeout。返回错误表示窗口到期、有部分收尾
// 是强制做的；此时状态文件可能缺最后一小段进度，但不会写坏。
func (d *Daemon) Stop(timeout time.Duration) error {
	d.stopOnce.Do(func() { d.stopErr = d.stop(timeout) })
	return d.stopErr
}

func (d *Daemon) stop(timeout time.Duration) error {
	if timeout <= 0 {
		timeout = DefaultStopTimeout
	}
	deadline := time.Now().Add(timeout)

	// 1) 不再接新任务。
	if d.rpcSrv != nil {
		_ = d.rpcSrv.Close()
	}
	d.logf("shutting down: no longer accepting new tasks")

	// 2) 暂停未结束任务。用 Pause 而不是 Cancel：Cancel 会删 .part，
	//    那是「取消一个任务」，不是「关掉守护进程」。
	for _, f := range d.frames() {
		if f.State == core.StateActive || f.State == core.StatePending {
			_ = d.eng.Pause(f.ID)
		}
	}

	// 3) 等在飞请求排空。
	forced := false
	if !d.waitIdle(deadline) {
		forced = true
		d.logf("warning: %s graceful shutdown window reached, unflushed requests will be dropped", timeout)
	}

	// 4) 先断订阅（关事件通道），再关引擎。
	if d.detach != nil {
		d.detach()
		d.detach = nil
	}
	closed := make(chan struct{})
	go func() {
		d.eng.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(time.Until(deadline)):
		forced = true
	}

	// 5) 删发现文件（ctl.Close 幂等）。
	if d.ctlSrv != nil {
		d.ctlSrv.Close()
		d.ctlSrv = nil
	}
	d.cancel()
	d.logf("gdl daemon has exited")

	if forced {
		return fmt.Errorf("gdl daemon: graceful shutdown timed out (%s), forced close", timeout)
	}
	return nil
}

// idle 判断是否所有任务都不在动：没有在飞请求，也没有还在探测/收尾的任务。
func (d *Daemon) idle() bool {
	for _, f := range d.frames() {
		if f.Inflight > 0 || f.State == core.StateActive || f.State == core.StatePending {
			return false
		}
	}
	return true
}

func (d *Daemon) waitIdle(deadline time.Time) bool {
	for {
		if d.idle() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// frames 取一份任务快照。引擎已关闭时返回 nil。
func (d *Daemon) frames() []core.TaskFrame {
	snap, _, cancel, err := d.eng.Attach()
	if err != nil {
		return nil
	}
	cancel()
	return snap.Tasks
}

// logEvents 把生命周期事件压成一行一条日志。
//
// daemon 没有终端，进度条（EvTick）一律不打印：那是表现层的事，
// 常驻进程只需要「开始 / 完成 / 失败」这三条可检索的事实。
func (d *Daemon) logEvents(ch <-chan core.Event) {
	for ev := range ch {
		switch ev.Kind {
		case core.EvStarted:
			d.logf("task started gid=%s path=%s total=%d", gidOf(ev.Task), ev.Frame.Path, ev.Frame.Total)
		case core.EvCompleted:
			d.logf("task completed gid=%s path=%s bytes=%d", gidOf(ev.Task), ev.Frame.Path, ev.Frame.Completed)
		case core.EvFailed:
			d.logf("task failed gid=%s path=%s err=%s", gidOf(ev.Task), ev.Frame.Path, ev.Frame.Err)
		}
	}
}

// gidOf 与 internal/aria2 的 CoreBackend 保持同一套映射：任务号 → 16 位十六进制。
// 日志里的 gid 必须和 RPC 返回的 gid 对得上，否则前端按 gid 搜日志会搜不到。
func gidOf(id core.TaskID) string { return fmt.Sprintf("%016x", uint64(id)) }

// dirBackend 给 aria2.addUri 补默认下载目录。
//
// core 的 resolvePaths 在 Dir 为空时用 "."，对常驻进程来说那就是「启动时的工作目录」：
// 既不可预期，重启后状态文件里的相对 dir 也会指到别处。所以这里在协议层把缺省
// dir 换成 daemon 的 -d，相对 dir 也按 -d 解析——不改 core，也不改 aria2。
type dirBackend struct {
	aria2.Backend
	dir string
}

func (b *dirBackend) Add(uris []string, opts map[string]string) (string, error) {
	if opts == nil {
		opts = make(map[string]string)
	}
	if d := strings.TrimSpace(opts["dir"]); d == "" {
		opts["dir"] = b.dir
	} else if !filepath.IsAbs(d) {
		opts["dir"] = filepath.Join(b.dir, d)
	}
	return b.Backend.Add(uris, opts)
}

// ctlHandler 把本地控制命令翻译成引擎操作。get 里有一份等价实现，
// 但那个是 package main 的私有类型，这里只能再写一份（逻辑都是直传）。
type ctlHandler struct{ eng *core.Engine }

func (c ctlHandler) List() ([]json.RawMessage, error) {
	snap, _, cancel, err := c.eng.Attach()
	if err != nil {
		return nil, err
	}
	defer cancel()
	out := make([]json.RawMessage, 0, len(snap.Tasks))
	for _, f := range snap.Tasks {
		b, err := json.Marshal(f)
		if err != nil {
			continue
		}
		out = append(out, b)
	}
	return out, nil
}

func (c ctlHandler) Pause(id int64) error  { return c.eng.Pause(core.TaskID(id)) }
func (c ctlHandler) Resume(id int64) error { return c.eng.Resume(core.TaskID(id)) }
func (c ctlHandler) Cancel(id int64) error { return c.eng.Cancel(core.TaskID(id)) }

// probeInstance 用 ctl 的发现文件判断同一状态目录是否已有实例在跑。
//
// 只看文件不够：上次被强杀（Windows 上 Stop-Process 无法被捕获）会留下
// 陈旧文件。所以还要探一下端口，并按 ctl 协议发一条 list——能正常回
// OK 才说明那是一个活着的控制端点；端口被别的程序占着不算。
func probeInstance(stateDir string) (ctl.Info, bool) {
	info, err := ctl.Load(stateDir)
	if err != nil {
		return ctl.Info{}, false
	}
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(info.Port))
	conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
	if err != nil {
		return info, false
	}
	_ = conn.Close()
	if resp, err := ctl.Call(info, ctl.Request{Cmd: "list"}); err == nil && resp.OK {
		return info, true
	}
	return info, false
}
