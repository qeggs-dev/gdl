// gdl 是最小命令行外壳：一个 get，一个常驻 daemon，外加一个只用于本地验证的 serve。
//
//	get    —— 按并发预算下载（单 URL 或 -t 任务列表）
//	daemon —— 常驻服务：aria2 RPC 收任务、查状态、控制，任务结束不退出
//	serve  —— 把单个文件以支持 Range 的方式提供出去，供本地端到端验证
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"gdl/internal/aria2"
	"gdl/internal/buildinfo"
	"gdl/internal/core"
	"gdl/internal/ctl"
)

var errInterrupted = errors.New("interrupted")

// progressFlag 是 --progress/-prog 的解析结果；真正生效还要 stdout 是终端。
var progressFlag bool

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "get":
		os.Exit(getCmd(os.Args[2:]))
	case "daemon":
		os.Exit(daemonCmd(os.Args[2:]))
	case "serve":
		os.Exit(serveCmd(os.Args[2:]))
	case "list", "pause", "resume", "cancel":
		os.Exit(ctlCmd(os.Args[1], os.Args[2:]))
	case "-v", "--version", "version":
		fmt.Print(buildinfo.Get().String())
	case "-h", "--help", "help":
		usage()
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `gdl - multi-source segmented download engine

This binary is meant to be driven by other processes. Output is line-oriented,
ASCII-only, with no color or ANSI control sequences unless --progress is given
and stdout is a terminal.

Usage:
  gdl get [options] URL [URL...]
  gdl get [options] -t tasks.json
  gdl daemon -d <dir> [-rpc 127.0.0.1:6800] [-rpc-secret <token>]
  gdl list|pause|resume|cancel [-d <dir>] [task-id]
  gdl serve -f <file> -addr 127.0.0.1:18777
  gdl -v

Scheduling (pick one, default -fst):
  -fst          fixed rules: decided once, reproducible, no mid-run changes
  -dp           dynamic: re-solve every tick from measured network and disk
  -dpw dur      warm-up window for -dp: one connection per task first, then open up
  -seq          single sequential stream per resource (no Range, no resume)

Concurrency budget:
  -px int       global in-flight cap (default 1024)
  -pm int       global floor (mutually exclusive with -dp)
  -hpx int      per-host in-flight cap, shared across tasks (default 64)
  -hpm int      per-host floor; >0 enables stickiness
  -rpx int      max hosts per resource (default 1)
  -rpm int      min hosts per resource, fail if fewer
  -mh           allow one resource to use several hosts in parallel

Output:
  --progress    show a single-line live progress (alias -prog); only honored
                when stdout is a TTY, otherwise silently falls back to lines

Other:
  -t string     task list JSON file
  -vf           require a digest on every task
  -sha256 hex   expected digest (SHA256 by default; the field name is historical)
  -vh spec      default hash algorithm: md5 | sha1 | sha256 | sha512, or
                <algo>:<hex> to give both. A digest that names its own
                algorithm always wins; otherwise this default applies; without
                either, the algorithm is inferred from the digest length
  -vfs int      sample verification: every N pieces, compare one span against
                another lane (default 0 = off)
  -faddr        require every source to support Range
  -pp string    event push base_url, kernel POSTs to <base>/events
  -ppw          push over a WebSocket long connection
  -pps          push over HTTP client streaming (NDJSON)
  -wsp dur      WebSocket ping interval, e.g. 30s
  -wspt dur     ping wait window; defaults to -wsp (zero tolerance)
  -ppa string   push auth header "Name: Value", repeatable
  -sf           preallocate the whole file up front
  -mp           memory-map the file (Windows needs -tags dlplat build)
  -bio int      buffered writes: merge the largest contiguous run into one
                large write once this many bytes are pending; 0 = off
  -hds string   extra request header "Name: Value", repeatable
  -p string     proxy, repeatable; combined with URLs into lanes
  -c int        per-task concurrency (legacy knob)
  -s int        piece size in bytes (default 4MiB)
  -alg size     align every Range request start to a multiple of this size;
                accepts units and decimals (4K / 1M / 8M / 1.5M); default off.
                bisect points snap to the same grid, and gaps are floored to it
  -o string     output file name (default: derived from URL)
  -d string     download directory (default .)
  -state dir    resume state directory (default <dir>/.gdl)

Exit codes:
  0 success   1 other failure   2 usage or bad config
  3 network   4 disk            5 checksum mismatch   130 interrupted

Ctrl+C pauses tasks and writes the state file; rerun the same command to resume.
-seq does not resume: an interrupt restarts the whole file.

daemon is a foreground resident process: it does not fork, keeps serving after
tasks finish, and exposes aria2 JSON-RPC plus a local control endpoint.
`)
}

type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}

// taskJSON 是 -t 任务列表里的一条。
type taskJSON struct {
	URL     string   `json:"url"`
	URLs    []string `json:"urls"`
	Proxies []string `json:"proxies"`
	Dir     string   `json:"dir"`
	Out     string   `json:"out"`
	SHA256  string   `json:"sha256"`
	Conc    int      `json:"concurrency"`
	Piece   int64    `json:"pieceSize"`

	Verify bool `json:"-"`
}

type taskFile struct {
	Tasks []taskJSON `json:"tasks"`
}

func loadTasks(path string) ([]taskJSON, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var arr []taskJSON
	if err := json.Unmarshal(data, &arr); err == nil {
		return arr, nil
	}
	var obj taskFile
	if err := json.Unmarshal(data, &obj); err != nil {
		return nil, fmt.Errorf("task list is neither an array nor an object with a tasks field: %w", err)
	}
	return obj.Tasks, nil
}

func (t taskJSON) urls() []string {
	var out []string
	if t.URL != "" {
		out = append(out, t.URL)
	}
	out = append(out, t.URLs...)
	return out
}

func getCmd(args []string) int {
	fs := flag.NewFlagSet("get", flag.ExitOnError)

	out := fs.String("o", "", "output file name (default: derived from URL)")
	dir := fs.String("d", ".", "download dir")
	conc := fs.Int("c", 0, "per-task concurrency")
	piece := fs.Int64("s", 4<<20, "piece size in bytes")
	alignFlag := fs.String("alg", "", "align piece boundaries to a multiple of this size (e.g. 4K, 1M, 8M)")
	sftFlag := fs.String("sft", "256K", "small-file threshold: at or below this size, download in one request (accepts K/M/G, decimals, 0 = off)")
	fs.StringVar(alignFlag, "align", "", "alias of -alg")
	sha := fs.String("sha256", "", "expected SHA256 digest")
	vh := fs.String("vh", "", "hash algorithm: md5|sha1|sha256|sha512, or <algo>:<hex> to give both")
	stateDir := fs.String("state", "", "resume state dir")
	taskFile := fs.String("t", "", "task list JSON file")

	px := fs.Int("px", 0, "global in-flight cap (default 1024)")
	pm := fs.Int("pm", 0, "global in-flight floor (default 0 = none)")
	hpx := fs.Int("hpx", 0, "per-host in-flight cap (default 64)")
	hpm := fs.Int("hpm", 0, "per-host floor (default 0 = no stickiness)")
	rpx := fs.Int("rpx", 0, "max hosts per resource (default 1)")
	rpm := fs.Int("rpm", 0, "min hosts per resource (default 1)")

	mh := fs.Bool("mh", false, "allow one resource to use several hosts in parallel")
	vf := fs.Bool("vf", false, "require sha256 verification on every task")
	fs.BoolVar(&progressFlag, "progress", false, "show single-line live progress (TTY only)")
	fs.BoolVar(&progressFlag, "prog", false, "alias of --progress")
	// 不退出：任务下完之后保持运行，等待新任务（WS 下发或本地控制端点）。
	noExit := fs.Bool("ne", false, "keep running after all tasks finish; new tasks can arrive over WebSocket (-ppw) or the control endpoint")
	fs.BoolVar(noExit, "dm", false, "alias of -ne")
	fs.BoolVar(noExit, "no-exit", false, "alias of -ne")
	fs.BoolVar(noExit, "daemon", false, "alias of -ne (unlike the daemon subcommand, this keeps the current get session alive)")
	rpc := fs.String("rpc", "", "expose aria2 JSON-RPC on this address (e.g. 127.0.0.1:6800, for AriaNg and similar frontends)")
	rpcSecret := fs.String("rpc-secret", "", "token for aria2 RPC; empty = no auth")
	vfs := fs.Int("vfs", 0, "sample verification: every N pieces, compare one span against another lane; 0 = off")
	idx := fs.String("idx", "", "index file path; empty = next to the output file, off = do not write")
	cpy := fs.String("cpy", "", "copy the output to this new file (relative to the download dir, or absolute)")
	rty := fs.Bool("rty", false, "re-download only ranges written by excluded sources (needs -es)")
	lst := fs.Bool("lst", false, "print the index file contents and exit")
	var es multiFlag
	fs.Var(&es, "es", "excluded source (URL, same format as normal sources), repeatable")
	seq := fs.Bool("seq", false, "single sequential stream per resource")
	faddr := fs.Bool("faddr", false, "require every source to support Range")
	dp := fs.Bool("dp", false, "dynamic planning")
	dpw := fs.Duration("dpw", 0, "warm-up window for dynamic mode (only -dp), e.g. 2s")
	fst := fs.Bool("fst", false, "fixed rules")
	pp := fs.String("pp", "", "event push base_url")
	ppw := fs.Bool("ppw", false, "push over a WebSocket long connection")
	pps := fs.Bool("pps", false, "push over HTTP client streaming")
	sf := fs.Bool("sf", false, "preallocate the whole file up front")
	mp := fs.Bool("mp", false, "memory-map the file (Unix default; on Windows needs a -tags dlplat build, otherwise falls back to direct writes)")
	bio := fs.Int64("bio", 0, "buffered writes: merge the largest contiguous run into one large write once this many bytes are pending; 0 = off")
	wsp := fs.Duration("wsp", 0, "WebSocket ping interval for push (only -ppw), e.g. 30s")
	wspt := fs.Duration("wspt", 0, "WebSocket ping wait window; defaults to -wsp")
	var ppa multiFlag
	fs.Var(&ppa, "ppa", "push auth header Name: Value, repeatable")

	var proxies multiFlag
	fs.Var(&proxies, "p", "proxy, repeatable")
	var hds multiFlag
	fs.Var(&hds, "hds", "extra request header Name: Value, repeatable")
	_ = fs.Parse(args)

	if *dpw > 0 && !*dp {
		term.errln("usage", "-dpw only applies to -dp (dynamic planning)")
		return 2
	}
	if *dp && *fst {
		term.errln("usage", "-dp and -fst are mutually exclusive")
		return 2
	}
	if *ppw && *pps {
		term.errln("usage", "-ppw and -pps are mutually exclusive")
		return 2
	}
	if (*ppw || *pps) && *pp == "" {
		term.errln("usage", "-ppw / -pps require -pp <base_url>")
		return 2
	}
	if len(ppa) > 0 && *pp == "" {
		term.errln("usage", "-ppa requires -pp <base_url>")
		return 2
	}
	if *wsp > 0 && !*ppw {
		term.errln("usage", "-wsp only applies to -ppw (WebSocket push)")
		return 2
	}
	if *wspt > 0 && !*ppw {
		term.errln("usage", "-wspt only applies to -ppw (WebSocket push)")
		return 2
	}
	if *wspt > 0 && *wsp <= 0 {
		term.errln("usage", "-wspt requires -wsp (without a ping there is no reply to wait for)")
		return 2
	}
	pushMode := core.PushBatch
	switch {
	case *ppw:
		pushMode = core.PushWebSocket
	case *pps:
		pushMode = core.PushStream
	}
	planner := core.PlannerFixed
	if *dp {
		planner = core.PlannerDynamic
	}

	b := core.DefaultBudget()
	b.MaxConns = pickInt(*px, b.MaxConns)
	b.MinConns = *pm
	b.MaxPerHost = pickInt(*hpx, b.MaxPerHost)
	b.MinPerHost = *hpm
	b.MaxHostsPerRes = pickInt(*rpx, b.MaxHostsPerRes)
	b.MinHostsPerRes = pickInt(*rpm, b.MinHostsPerRes)
	b.MultiHost = *mh
	b.Verify = *vf
	b.Seq = *seq
	b.ForceAddr = *faddr
	b.Planner = planner

	if err := b.Validate(); err != nil {
		term.failErr(err)
		return 2
	}
	b, warns := b.Normalize()
	for _, w := range warns {
		fmt.Fprintln(os.Stderr, "warning:", w)
	}

	// -lst 只看索引，不需要 URL。
	if *lst {
		return printIndex(*idx, *dir, *out)
	}
	if *rty && len(es) == 0 {
		term.errln("usage", "-rty requires -es to name the sources to exclude")
		return 2
	}

	// 校验目标：-vh 设的是**默认算法**，不是强制算法。
	//
	// 优先级（从高到低）：
	//   1. 摘要自带算法名（`sha1:abcd…`，无论写在 -vh 还是 -sha256 里）；
	//   2. -vh 给的默认算法；
	//   3. 按摘要长度推断（32/40/64/128 分别对应 md5/sha1/sha256/sha512）。
	// 所以老用法 `-sha256 <hex>` 完全不用改，新算法只是多一个默认值。
	var digest core.Digest
	var derr error
	switch {
	case *vh != "" && strings.ContainsRune(*vh, ':'):
		digest, derr = core.ParseDigest(*vh)
	case *sha != "" && strings.ContainsRune(*sha, ':'):
		digest, derr = core.ParseDigest(*sha)
	case *vh != "" && *sha == "":
		term.errln("usage", "-vh <algo> needs the digest from -sha256, or write -vh <algo>:<hex>")
		return exitUsage
	case *vh != "":
		var algo core.HashAlgo
		algo, derr = core.ParseHashAlgo(*vh)
		if derr == nil {
			digest, derr = core.ParseDigest(algo.String() + ":" + *sha)
		}
	case *sha != "":
		digest, derr = core.ParseDigest(*sha)
	}
	if derr != nil {
		term.failErr(derr)
		return exitCodeFor(derr)
	}

	// 收集任务
	// 收集任务。命令行选项作为默认值，任务条目里的同名字段优先。
	def := specDefaults{
		dir: *dir, out: *out, sha: digest.Hex, algo: digest.Algo,
		piece: *piece, conc: *conc, copyTo: *cpy, index: *idx,
		exclude: es, redo: *rty, proxies: proxies,
	}
	var specs []core.TaskSpec
	if *taskFile != "" {
		items, err := loadTasks(*taskFile)
		if err != nil {
			term.errln("other", "failed to read task list: %v", err)
			return 2
		}
		for _, it := range items {
			if len(it.urls()) == 0 {
				continue
			}
			specs = append(specs, def.specFrom(it))
		}
	} else if urls := fs.Args(); len(urls) > 0 {
		specs = append(specs, def.specFrom(taskJSON{URLs: urls}))
	}
	if len(specs) == 0 && !*noExit {
		term.errln("usage", "no tasks: give a URL or use -t to name a task list")
		return 2
	}
	// -ne 允许零初始任务：纯监听，等 WS 或控制端点下发。

	sd := *stateDir
	if sd == "" {
		sd = filepath.Join(*dir, ".gdl")
	}
	opts := core.DefaultOptions()
	opts.StateDir = sd
	opts.Budget = b
	if *sftFlag != "" {
		v, serr := parseSize(*sftFlag)
		if serr != nil {
			term.errln("usage", "-sft: %v", serr)
			return exitUsage
		}
		opts.SmallFile = v
	}
	if *alignFlag != "" {
		v, aerr := parseSize(*alignFlag)
		if aerr != nil {
			term.errln("usage", "-alg: %v", aerr)
			return exitUsage
		}
		opts.Align = v
	}
	opts.WarmupWindow = *dpw
	opts.VerifySampleEvery = *vfs
	opts.Preallocate = *sf
	opts.MMap = *mp
	opts.BufferedIO = *bio
	opts.PushURL = *pp
	opts.PushMode = pushMode
	opts.WSPingInterval = *wsp
	opts.WSPingWait = *wspt
	if len(ppa) > 0 {
		hdr, err := core.ParsePushHeaders(ppa)
		if err != nil {
			term.failErr(err)
			return 2
		}
		opts.PushHeaders = hdr
	}
	if len(hds) > 0 {
		hdr, err := core.ParseHeaders(hds)
		if err != nil {
			term.failErr(err)
			return 2
		}
		opts.Headers = hdr
	}
	if *seq {
		opts.StateDir = "" // 顺序流不写状态
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// 入站任务：WS 模式下服务端可以推新任务包进来（-ne 时进程不退）。
	// 用变量接住 engine，闭包在真正调用时才解引用。
	var eng *core.Engine
	if pushMode == core.PushWebSocket {
		opts.Inbound = func(payload []byte) {
			if eng == nil {
				return
			}
			items, perr := parseInbound(payload)
			if perr != nil {
				term.errln("other", "inbound packet rejected: %v", perr)
				return
			}
			for _, it := range items {
				if len(it.urls()) == 0 {
					term.errln("usage", "inbound task has no URL")
					continue
				}
				id, aerr := eng.AddTask(def.specFrom(it))
				if aerr != nil {
					term.errln("other", "inbound task rejected: %v", aerr)
					continue
				}
				term.line("task %d added by remote", id)
			}
		}
	}

	eng = core.New(opts)
	eng.Start(ctx)
	defer eng.Close()

	// 运行期开一个本地控制端点：另一个 gdl 进程可以 list / pause / resume。
	ctlSrv, err := ctl.Start(sd, ctlHandler{eng: eng})
	if err != nil {
		fmt.Fprintln(os.Stderr, "warning: control endpoint not started:", err)
	}
	if ctlSrv != nil {
		defer ctlSrv.Close()
		fmt.Printf("control endpoint: 127.0.0.1:%d (gdl list / pause / resume)\n", ctlSrv.Info().Port)
	}

	// aria2 兼容端点：让现成前端（AriaNg 等）直接接上来。
	if *rpc != "" {
		ln, lerr := net.Listen("tcp", *rpc)
		if lerr != nil {
			fmt.Fprintln(os.Stderr, "warning: aria2 RPC not started:", lerr)
		} else {
			srv := &http.Server{Handler: aria2.NewServer(aria2.NewCoreBackend(eng), *rpcSecret)}
			go func() { _ = srv.Serve(ln) }()
			defer srv.Close()
			fmt.Printf("aria2 RPC: http://%s/jsonrpc\n", ln.Addr())
		}
	}

	var ids []core.TaskID
	for _, sp := range specs {
		id, err := eng.AddTask(sp)
		if err != nil {
			term.errln("other", "failed to add task: %v", err)
			return 1
		}
		ids = append(ids, id)
	}

	mode := "fst"
	switch {
	case b.Seq:
		mode = "seq"
	case b.Planner == core.PlannerDynamic:
		mode = "dp"
	}
	fmt.Printf("mode %s: %d task(s), global cap %d conns, per-host cap %d conns, %d-%d host(s) per resource\n",
		mode, len(ids), b.MaxConns, b.MaxPerHost, b.MinHostsPerRes, b.MaxHostsPerRes)

	runErr := trackAll(ctx, eng, ids, *noExit)
	switch {
	case errors.Is(runErr, errInterrupted):
		term.line("paused; rerun the same command to resume (-seq excepted)")
		return exitInterrupted
	case runErr != nil:
		return exitCodeFor(runErr)
	}
	term.line("all tasks completed")
	return exitOK
}

func pickInt(v, def int) int {
	if v > 0 {
		return v
	}
	return def
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func firstNonZero(a, b int64) int64 {
	if a > 0 {
		return a
	}
	return b
}

// trackAll 跟踪一批任务，直到全部结束。
//
// 默认是机器模式：只在状态变化时打一行（开始 / 完成 / 失败），不打进度。
// 给了 --progress 且 stdout 是终端时，才改成单行刷新。
// trackAll 跟踪任务直到结束。
//
// noExit=true 时不会在任务全部完成时返回：它继续等新任务（WS 下发或本地控制端点
// 加入的），直到被 Ctrl+C 中断。这正是 -ne / -dm / --no-exit / --daemon 的语义。
func trackAll(ctx context.Context, eng *core.Engine, ids []core.TaskID, noExit bool) error {
	mine := make(map[core.TaskID]bool, len(ids))
	for _, id := range ids {
		mine[id] = true
	}

	snap, ch, cancel, err := eng.Attach()
	if err != nil {
		return err
	}
	defer cancel()

	frames := make(map[core.TaskID]core.TaskFrame, len(ids))
	pending := make(map[core.TaskID]bool, len(ids))
	for _, id := range ids {
		pending[id] = true
	}
	failed := 0
	idle := false
	var worst core.ErrorKind // 最严重（数值最大）的失败类别，用来折算退出码
	for _, f := range snap.Tasks {
		// noExit 下，快照里已经存在、但不在初始 ids 里的任务也要接管：
		// 远程推送可能抢在 Attach 之前到达，那种任务属于本次会话。
		if !mine[f.ID] {
			if !noExit {
				continue
			}
			switch f.State {
			case core.StateActive, core.StatePending, core.StatePaused:
				mine[f.ID] = true
				pending[f.ID] = true
				frames[f.ID] = f
				term.line("task %d adopted (already running)", f.ID)
				continue
			}
			continue
		}
		frames[f.ID] = f
		switch f.State {
		case core.StateComplete:
			delete(pending, f.ID)
		case core.StateFailed:
			delete(pending, f.ID)
			failed++
		}
	}
	if term.progress {
		render(frames, len(mine), len(mine)-len(pending))
	}

	for {
		if len(pending) == 0 {
			if !noExit {
				break
			}
			if !idle {
				idle = true
				term.line("idle: all tasks finished, waiting for new ones (Ctrl+C to exit)")
			}
		}
		select {
		case <-ctx.Done():
			for id := range pending {
				_ = eng.Pause(id)
			}
			return errInterrupted
		case ev, ok := <-ch:
			if !ok {
				return errors.New("engine closed")
			}
			if ev.Kind == core.EvTick {
				for _, f := range ev.Frames {
					if mine[f.ID] {
						frames[f.ID] = f
					}
				}
				if term.progress {
					render(frames, len(mine), len(mine)-len(pending))
				}
				continue
			}
			switch ev.Kind {
			case core.EvAdded:
				// noExit 下把后来加入的任务（WS / 控制端点）也纳入跟踪。
				if noExit && !mine[ev.Task] {
					mine[ev.Task] = true
					pending[ev.Task] = true
					idle = false
					frames[ev.Task] = ev.Frame
					term.line("task %d added, tracking", ev.Task)
				}
				continue
			}
			if !mine[ev.Task] {
				continue
			}
			frames[ev.Task] = ev.Frame
			switch ev.Kind {
			case core.EvMeta:
				// 总长确定了就打一行：机器模式下没有进度条，若全程只有
				// 开头那两行横幅，会让人以为进程卡住了。
				term.line("task %d: %d bytes to fetch", ev.Task, ev.Frame.Total)
			case core.EvCompleted:
				delete(pending, ev.Task)
				term.line("task %d completed: %d bytes", ev.Task, ev.Frame.Completed)
			case core.EvFailed:
				delete(pending, ev.Task)
				failed++
				if ev.ErrKind > worst {
					worst = ev.ErrKind
				}
				term.errln(ev.ErrKind.String(), "task %d: %s", ev.Task, ev.Frame.Err)
			}
		}
	}
	if failed > 0 {
		return &taskError{kind: worst, msg: fmt.Sprintf("%d task(s) failed", failed)}
	}
	return nil
}

// render 只在进度模式下被调用。
func render(frames map[core.TaskID]core.TaskFrame, total, closed int) {
	if len(frames) == 1 {
		for _, f := range frames {
			draw(f)
		}
		return
	}
	var comp, active, speed int64
	for _, f := range frames {
		comp += f.Completed
		speed += f.Speed
		if f.State == core.StateActive {
			active++
		}
	}
	fmt.Printf("\rfinished %d/%d  active %d  %s  %s/s        ",
		closed, total, active, humanBytes(comp), humanBytes(speed))
}

func draw(f core.TaskFrame) {
	if f.Total <= 0 {
		// 已经在下但总长未知 = 流式模式（-seq 遇到 chunked）。
		if f.State == core.StateActive {
			fmt.Printf("\r[%s] received %s (total unknown)  %s/s  inflight %d   ",
				f.State, humanBytes(f.Completed), humanBytes(f.Speed), f.Inflight)
			return
		}
		fmt.Printf("\r[%s] probing...                    ", f.State)
		return
	}
	ok := 0
	for _, ln := range f.Lanes {
		if ln.State == core.LaneHealthy {
			ok++
		}
	}
	fmt.Printf("\r%6.2f%%  %s/%s  %s/s  lanes %d/%d  inflight %d   ",
		float64(f.Completed)/float64(f.Total)*100,
		humanBytes(f.Completed), humanBytes(f.Total), humanBytes(f.Speed),
		ok, len(f.Lanes), f.Inflight)
}

func humanBytes(n int64) string {
	if n < 0 {
		n = 0
	}
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit && exp < 5; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// serveCmd 是个本地夹具：http.ServeFile 完整实现了 Range，正好用来验证分片路径。
func serveCmd(args []string) int {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	file := fs.String("f", "", "file to serve")
	addr := fs.String("addr", "127.0.0.1:18777", "listen address")
	rate := fs.Int64("rate", 0, "per-connection rate limit in bytes/s, 0 = unlimited")
	_ = fs.Parse(args)
	if *file == "" {
		term.errln("usage", "need -f <file>")
		return 2
	}
	fmt.Printf("serving %s at http://%s/ (any path returns the same file, handy for multi-mirror tests)\n", *file, *addr)
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if *rate > 0 {
			http.ServeFile(&throttleWriter{ResponseWriter: w, rate: *rate}, r, *file)
			return
		}
		http.ServeFile(w, r, *file)
	})
	if err := http.ListenAndServe(*addr, nil); err != nil {
		term.failErr(err)
		return 1
	}
	return 0
}

// ---------------------------------------------------------------- 本地控制

// ctlHandler 把控制命令翻译成引擎操作。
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

// ctlCmd 处理 list / pause / resume / cancel：连上运行中的实例发一条命令。
func ctlCmd(name string, args []string) int {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	dir := fs.String("d", ".", "download dir")
	stateDir := fs.String("state", "", "state dir")
	_ = fs.Parse(args)

	sd := *stateDir
	if sd == "" {
		sd = filepath.Join(*dir, ".gdl")
	}
	info, err := ctl.Load(sd)
	if err != nil {
		term.failErr(err)
		return 1
	}

	if name == "list" {
		resp, err := ctl.Call(info, ctl.Request{Cmd: "list"})
		if err != nil {
			term.failErr(err)
			return 1
		}
		if !resp.OK {
			term.errln("ctl", "%s", resp.Err)
			return 1
		}
		fmt.Printf("%-4s %-9s %11s %11s %11s %9s\n", "ID", "state", "completed", "total", "speed", "inflight")
		for _, raw := range resp.Tasks {
			var f core.TaskFrame
			if json.Unmarshal(raw, &f) != nil {
				continue
			}
			fmt.Printf("%-4d %-9s %11s %11s %11s %9d\n",
				f.ID, f.State, humanBytes(f.Completed), humanBytes(f.Total),
				humanBytes(f.Speed)+"/s", f.Inflight)
		}
		return 0
	}

	if fs.NArg() < 1 {
		fmt.Fprintf(os.Stderr, "usage: gdl %s [options] <task-id>\n", name)
		return 2
	}
	id, err := strconv.ParseInt(fs.Arg(0), 10, 64)
	if err != nil {
		term.errln("usage", "task ID must be a number")
		return 2
	}
	resp, err := ctl.Call(info, ctl.Request{Cmd: name, ID: id})
	if err != nil {
		term.failErr(err)
		return 1
	}
	if !resp.OK {
		term.errln("ctl", "%s", resp.Err)
		return 1
	}
	fmt.Printf("%s %d ok\n", name, id)
	return 0
}

// throttleWriter 给本地测试源限速，方便验证 pause / resume 这类交互。
type throttleWriter struct {
	http.ResponseWriter
	rate int64
}

func (t *throttleWriter) Write(p []byte) (int, error) {
	n, err := t.ResponseWriter.Write(p)
	if n > 0 && t.rate > 0 {
		time.Sleep(time.Duration(float64(n) / float64(t.rate) * float64(time.Second)))
	}
	return n, err
}

// printIndex 是 -lst：把索引文件里的源、统计与区间概览打出来。
func printIndex(idxPath, dir, out string) int {
	path := idxPath
	if path == "" {
		outName := out
		if outName == "" {
			term.errln("usage", "-lst needs -idx <path>, or -o <output name>")
			return 2
		}
		path = filepath.Join(dir, outName) + ".idx"
	}
	idx, err := core.LoadIndex(path)
	if err != nil {
		term.failErr(err)
		return 1
	}
	if idx == nil {
		term.errln("other", "index not found: %s", path)
		return 1
	}

	fmt.Printf("index %s\n", path)
	fmt.Printf("file %s  total %s  updated %s\n",
		idx.File.Path, humanBytes(idx.File.Total), idx.File.UpdatedAt)

	fmt.Printf("\n%-3s %-52s %11s %7s %7s %11s %6s\n",
		"#", "source", "written", "ok", "fail", "speed", "score")
	for _, st := range idx.Stats {
		url := ""
		proxy := ""
		for _, l := range idx.Lanes {
			if l.ID == st.ID {
				url, proxy = l.URL, l.Proxy
			}
		}
		if proxy != "" {
			url += " @" + proxy
		}
		if len(url) > 52 {
			url = url[:49] + "..."
		}
		fmt.Printf("%-3d %-52s %11s %7d %7d %11s %5.0f%%\n",
			st.ID, url, humanBytes(st.Bytes), st.OK, st.Fail,
			humanBytes(st.Speed)+"/s", st.Score*100)
	}

	// 区间按源汇总，让人一眼看出"哪个源写了多少段"。
	perLane := make(map[int64]struct {
		runs int
		byt  int64
	})
	var totalRuns int
	for _, r := range idx.Runs {
		v := perLane[r[2]]
		v.runs++
		v.byt += r[1] - r[0]
		perLane[r[2]] = v
		totalRuns++
	}
	fmt.Printf("\nranges by source: %d run(s)\n", totalRuns)
	ids := make([]int64, 0, len(perLane))
	for id := range perLane {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		v := perLane[id]
		fmt.Printf("  source %d: %d run(s), %s\n", id, v.runs, humanBytes(v.byt))
	}
	return 0
}