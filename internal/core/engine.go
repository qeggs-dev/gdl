package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// abortReason 说明一个在飞请求为什么被取消。取消和取消不一样：
// 暂停要保留片、取消要丢弃、二分要立刻把剩下的区间排回队列。
type abortReason uint8

const (
	abortNone abortReason = iota
	abortSplit
	abortPause
	abortRemove
	abortRepair // 抽样校验判定该源不可信：结果作废，写入的字节不计入账本
)

type job struct {
	t      *task
	ln     *lane
	p      *piece
	ctx    context.Context
	cancel context.CancelFunc
	abort  abortReason
	split  bool
	start  time.Time
	// stream 表示这是一条「长度未知」的顺序流（-seq + chunked）。
	stream bool
	// handoff 表示这条 job 用的是探针交接过来的连接（不重新发请求）。
	handoff bool
	// written 由工作 goroutine 原子累加，调度侧只读：用来在总长未知时报进度。
	written atomic.Int64
}

type command struct {
	fn    func(*Engine) error
	reply chan error
}

type doneKind uint8

const (
	donePrepare doneKind = iota
	doneProbe             // 快速启动：单条通道的探测结果先到先处理
	doneVerify            // 抽样校验的结果
	donePiece
	doneFinal
)

type doneMsg struct {
	kind   doneKind
	t      *task
	j      *job
	probes []probeResult
	probe  probeResult
	result pieceResult
	err    error

	// 抽样校验：这一片是谁下的、比对的区间与参考字节
	owner        *lane
	vstart, vend int64
	vdata        []byte
}

type subscriber struct {
	ch chan Event
}

// Engine 是下载内核。
//
// 所有可变状态都在 run() 里被读写；外部只能通过命令通道进来、通过事件通道出去。
// 这就是所谓「单所有者」：调度逻辑可以当单线程程序写，不需要任何锁。
type Engine struct {
	// hostLoad 是「按出口主机」的在飞请求数，跨任务共享。
	// 单主机上限必须是全局的，否则 N 个任务打同一台主机就会开到 N×-hpx。
	hostLoad map[string]int
	opts Options

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	cmdCh  chan *command
	doneCh chan *doneMsg
	saveCh chan []byte // 待落盘的状态快照（大小为 1，后写覆盖先写）

	tasks map[TaskID]*task
	order []TaskID

	subs map[*subscriber]struct{}
	seq  uint64

	nextID    int64
	tickCount int

	inflightTotal int

	// 资源分配表：每拍由 planner 重算，派发层只读它。
	plan    map[TaskID]int
	diskCap int        // 磁盘能容纳的并发席位（动态模式用来压 C）
	wstat   writeStats // 写时延分布

	// 磁盘基线：-dpw 预热期间实测一次写入吞吐，单位 bytes/s。
	// 0 = 还没测；-1 = 已消费（或测失败）。
	diskRate atomic.Int64

	resume map[string]persistedTask

	// -pp 上报
	push *pusher
}

// New 构造引擎。Options 中为 0 的字段用默认值补齐。
func New(opts Options) *Engine {
	opts = withDefaults(opts)
	e := &Engine{
		hostLoad: make(map[string]int),
		opts:     opts,
		cmdCh:  make(chan *command, 64),
		doneCh: make(chan *doneMsg, 512),
		saveCh: make(chan []byte, 1),
		tasks:  make(map[TaskID]*task),
		subs:   make(map[*subscriber]struct{}),
		resume: make(map[string]persistedTask),
		plan:   make(map[TaskID]int),
	}
	e.diskCap = opts.Budget.MaxConns
	if opts.StateDir != "" {
		e.resume = loadState(opts.StateDir)
	}
	if p, err := newPusher(opts.PushURL, opts.UserAgent, opts.PushInterval, opts.PushMode, opts.WSPingInterval, opts.WSPingWait, opts.PushHeaders, opts.Inbound); err == nil {
		e.push = p
	}
	return e
}

func withDefaults(o Options) Options {
	d := DefaultOptions()
	if o.TickInterval <= 0 {
		o.TickInterval = d.TickInterval
	}
	if o.MaxTotalConcurrency <= 0 {
		o.MaxTotalConcurrency = d.MaxTotalConcurrency
	}
	if o.MaxPerTask <= 0 {
		o.MaxPerTask = d.MaxPerTask
	}
	if o.MaxPerLane <= 0 {
		o.MaxPerLane = d.MaxPerLane
	}
	if o.PieceSize <= 0 {
		o.PieceSize = d.PieceSize
	}
	if o.MinPieceSize <= 0 {
		o.MinPieceSize = d.MinPieceSize
	}
	if o.ProbeSize <= 0 {
		o.ProbeSize = d.ProbeSize
	}
	if o.ProbeTimeout <= 0 {
		o.ProbeTimeout = d.ProbeTimeout
	}
	if o.BlockTimeout <= 0 {
		o.BlockTimeout = d.BlockTimeout
	}
	if o.CooldownBase <= 0 {
		o.CooldownBase = d.CooldownBase
	}
	if o.CooldownMax <= 0 {
		o.CooldownMax = d.CooldownMax
	}
	if o.UserAgent == "" {
		o.UserAgent = d.UserAgent
	}
	if o.FastStartGrace == 0 {
		o.FastStartGrace = 150 * time.Millisecond
	}
	// 预算：没显式给就用旧的单旋钮字段折算，保证既有调用方行为不变。
	if o.Budget.MaxConns <= 0 {
		o.Budget = Budget{
			MaxConns:       o.MaxTotalConcurrency,
			MaxPerHost:     o.MaxPerLane,
			MaxHostsPerRes: 8,
			MinHostsPerRes: 1,
			MultiHost:      true,
		}
	}
	if o.Budget.MaxConns <= 0 {
		o.Budget.MaxConns = d.MaxTotalConcurrency
	}
	if o.Budget.MaxPerHost <= 0 {
		o.Budget.MaxPerHost = d.MaxPerLane
	}
	o.Budget, _ = o.Budget.Normalize()
	return o
}

// Start 启动调度循环。
func (e *Engine) Start(ctx context.Context) {
	if e.push != nil {
		// 需要接收入站任务的场景：启动就把连接建上，不等第一条事件。
		_ = e.push.Connect(ctx)
	}
	e.ctx, e.cancel = context.WithCancel(ctx)
	if e.opts.StateDir != "" {
		e.wg.Add(1)
		go e.stateWriter()
	}
	if e.push != nil {
		e.push.wg.Add(1)
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			e.push.run()
		}()
	}
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		e.run()
	}()
}

// Close 停止引擎并刷状态文件。
func (e *Engine) Close() {
	if e.cancel != nil {
		e.cancel()
	}
	e.wg.Wait()
}

// ---------------------------------------------------------------- 调度循环

func (e *Engine) run() {
	ticker := time.NewTicker(e.opts.TickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-e.ctx.Done():
			e.shutdown()
			return
		case c := <-e.cmdCh:
			c.reply <- c.fn(e)
		case m := <-e.doneCh:
			e.handle(m)
		case <-ticker.C:
			e.onTick()
		}
		e.pump()
	}
}

func (e *Engine) shutdown() {
	// 先停上报：让它把队列里剩下的关键事件刷出去。
	if e.push != nil {
		e.push.stopNow()
		e.push.close()
	}
	for _, t := range e.tasks {
		for j := range t.inflight {
			j.abort = abortRemove
			j.cancel()
		}
		// 先收写路径：映射要在这里解除并刷盘，否则 Windows 上文件会带着活跃 section
		// 被留着（既刷不干净、也没法删/改名）。
		if t.w != nil {
			_ = t.w.Sync()
			_ = t.w.Close()
			t.w = nil
		}
		if t.file != nil {
			t.file.Sync()
			t.file.Close()
			t.file = nil
		}
	}
	// 收尾必须同步写：stateWriter 已随 ctx 退出，最后一份状态不能丢。
	if data := e.encodeState(); len(data) > 0 {
		writeStateFile(e.opts.StateDir, data)
	}
	for s := range e.subs {
		close(s.ch)
		delete(e.subs, s)
	}
}

func (e *Engine) send(m *doneMsg) {
	select {
	case e.doneCh <- m:
	case <-e.ctx.Done():
	}
}

func (e *Engine) handle(m *doneMsg) {
	switch m.kind {
	case donePrepare:
		e.handlePrepare(m)
	case doneProbe:
		e.handleProbe(m)
	case doneVerify:
		e.handleVerify(m)
	case donePiece:
		e.handlePiece(m)
	case doneFinal:
		e.handleFinal(m)
	}
}

// pump 是唯一派发入口：每次状态变化后都跑一遍，保证不会漏掉空转的通道。
func (e *Engine) pump() {
	for _, id := range e.order {
		if t := e.tasks[id]; t != nil {
			e.pumpTask(t)
		}
	}
}

func (e *Engine) pumpTask(t *task) {
	// 流式任务的总长在收完之前一直是 0，所以不能拿 total 当「还没就绪」的判据。
	if t.state != StateActive || (t.total <= 0 && !t.streaming) || t.file == nil || t.finalizing {
		return
	}

	// 收尾判定放在派发之前：片可能是在「暂停打断」或「尾部二分」这些
	// 非成功路径上补齐的，那些路径不会走到 handlePiece 的成功分支，
	// 只靠那里判完成会让任务永远停在 active。
	// 流式模式没有总长，收尾由 handleStream 负责，这里直接派一条流。
	if t.streaming {
		if len(t.inflight) > 0 {
			return
		}
		if ln := t.pickLane(nil, time.Now()); ln != nil {
			e.startStreamJob(t, ln)
		}
		return
	}

	if t.rs.Total() >= t.total && len(t.inflight) == 0 && t.verifyInflight == 0 {
		e.finalize(t)
		return
	}

	// 一致性兜底：还有缺口、却没有待下片、也没有在飞请求——
	// 这是「某一拍把分片弄丢了」的症状（取消、修复、重排都可能踩到）。
	// 以前它会安静地卡死，现在要么就地重建、要么明确失败。
	if t.rs.Total() < t.total && len(t.pieces) == 0 && len(t.inflight) == 0 && t.verifyInflight == 0 {
		t.buildPieces()
		if len(t.pieces) == 0 {
			e.failTaskKind(t, "internal state inconsistent: gaps remain but chunks cannot be rebuilt", ErrKindOther)
			return
		}
	}

	// 分配表没给席位就先等着：席位由 planner 每拍重算。
	if t.slots <= 0 {
		return
	}

	now := time.Now()

	// 不支持 Range 的服务端：只能一条流从头跑到尾。
	if t.noRange {
		// 探针留下了现成连接就直接续读，不再发请求（小文件单请求的关键）。
		if t.handoff != nil && len(t.inflight) == 0 {
			h := t.handoff
			t.handoff = nil
			e.startHandoffJob(t, h)
			return
		}
		if len(t.inflight) > 0 || len(t.pieces) == 0 {
			return
		}
		ln := t.pickLane(nil, now)
		if ln == nil {
			return
		}
		p := t.pieces[0]
		t.removePiece(p)
		e.startJob(t, ln, p)
		return
	}

	for {
		if e.inflightTotal >= e.opts.Budget.MaxConns {
			return
		}
		if len(t.inflight) >= t.slots {
			return
		}
		p := t.peekPiece(now)
		if p == nil {
			break
		}
		ln := t.pickLane(p, now)
		if ln == nil {
			break
		}
		t.removePiece(p)
		e.startJob(t, ln, p)
	}

	// 尾部提速：没片可下但还有在飞的，挑最大的一片砍半，
	// 让刚刚空出来的通道去啃另一半，而不是干等最后一块慢片。
	if j := t.splitCandidate(e.opts.MinPieceSize); j != nil {
		j.split = true
		j.abort = abortSplit
		j.cancel()
	}
}

func (e *Engine) startJob(t *task, ln *lane, p *piece) {
	jctx, cancel := context.WithCancel(e.ctx)
	j := &job{t: t, ln: ln, p: p, ctx: jctx, cancel: cancel, start: time.Now()}
	t.inflight[j] = struct{}{}
	ln.inflight++
	if ln.host != nil {
		ln.host.inflight++
		e.hostLoad[ln.host.key]++
	}
	e.inflightTotal++
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		res := fetchPiece(jctx, ln, t.w, p.start, p.end, t.total, t.noRange, e.opts.UserAgent, &e.wstat, e.opts.Headers)
		cancel()
		e.send(&doneMsg{kind: donePiece, t: t, j: j, result: res})
	}()
}

// handoffStream 是一条"已经打开、已经读过开头一段"的响应。
type handoffStream struct {
	ln       *lane
	body     io.ReadCloser
	prefix   []byte
	total    int64
	complete bool // 探针已读完整份文件，无需再读
}

// startHandoffJob 把探针留下的连接直接当顺序流用：
// 先把已经读到的前缀写到 offset 0，再从当前位置续读到 total。
func (e *Engine) startHandoffJob(t *task, h *handoffStream) {
	jctx, cancel := context.WithCancel(e.ctx)
	p := newPiece(0, h.total)
	j := &job{t: t, ln: h.ln, p: p, ctx: jctx, cancel: cancel, start: time.Now(), handoff: true}
	t.inflight[j] = struct{}{}
	h.ln.inflight++
	if h.ln.host != nil {
		h.ln.host.inflight++
		e.hostLoad[h.ln.host.key]++
	}
	e.inflightTotal++
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		res := fetchFrom(jctx, h.ln, t.w, h.body, h.prefix, h.total, &e.wstat)
		cancel()
		e.send(&doneMsg{kind: donePiece, t: t, j: j, result: res})
	}()
}

// ---------------------------------------------------------------- 结果处理

func (e *Engine) handlePiece(m *doneMsg) {
	t, j, res := m.t, m.j, m.result

	delete(t.inflight, j)
	if j.ln.inflight > 0 {
		j.ln.inflight--
	}
	if j.ln.host != nil {
		if j.ln.host.inflight > 0 {
			j.ln.host.inflight--
		}
		if e.hostLoad[j.ln.host.key] > 0 {
			e.hostLoad[j.ln.host.key]--
		}
	}
	if e.inflightTotal > 0 {
		e.inflightTotal--
	}

	// 这条通道在下载途中被抽样校验判定不可信：它写下的字节一律作废，
	// 对应区间已从账本抹掉，会由可信通道重下。
	if j.abort == abortRepair {
		return
	}

	// 交接来的顺序流中途失败：已经写下的部分不可信，整份重来。
	// （普通顺序流的片起点恒为 0，重发请求即可；交接的起止是 [0,total)，
	//  若只回队剩余段会从非 0 偏移开始写，必须清账本重建。）
	if j.handoff && m.result.err != nil {
		t.rs = RangeSet{}
		t.handoff = nil
		t.buildPieces()
		return
	}

	// 长度未知的顺序流：没有片的概念，结果单独处理。
	if j.stream {
		e.handleStream(t, j, res)
		return
	}

	// 已经写进文件的那部分一律记账：这些字节确实在盘上，
	// 无论这次请求是成功、失败还是被打断。
	if res.written > 0 {
		t.rs.Add(j.p.start, j.p.start+res.written)
		j.ln.done += res.written
		// 归属必须与账本同粒度：只记完整片会让索引丢缺口，
		// 下次从索引重建账本时就会把那些字节当成"没下过"重下一遍。
		if t.indexEnabled() {
			t.owner = append(t.owner, ownerRec{start: j.p.start, end: j.p.start + res.written, lane: j.ln.id})
		}
	}

	switch j.abort {
	case abortRemove:
		return
	case abortPause:
		t.requeue(narrow(j.p, res.written))
		// 暂停期间用户又点了恢复：等最后一个在飞请求排干净再真正重建片列表。
		if t.state == StatePaused && t.wantActive && len(t.inflight) == 0 {
			e.activate(t)
		}
		return
	case abortSplit:
		if rest := narrow(j.p, res.written); rest.size() > 0 {
			e.requeueSplit(t, rest)
		}
		return
	}

	now := time.Now()

	// -seq：任何错误都不续传，丢掉已写部分整份重来。
	if res.err != nil && t.seq {
		e.seqRestart(t, res.err)
		return
	}

	if res.err == nil {
		j.ln.okPieces++
		if j.ln.recordSuccess() {
			e.publish(Event{Kind: EvLaneUp, Task: t.id, Detail: j.ln.url})
		}

		t.completedPieces++
		if every := e.opts.VerifySampleEvery; every > 0 && t.completedPieces%every == 0 {
			e.startVerify(t, j.p, j.ln)
		}
		if t.rs.Total() >= t.total && t.verifyInflight == 0 {
			e.finalize(t)
		}
		return
	}

	if errors.Is(res.err, ErrSizeChanged) {
		e.failTask(t, res.err.Error())
		return
	}

	j.ln.failPieces++
	if res.fatal {
		if j.ln.recordFailure(now, true) {
			e.publish(Event{
				Kind: EvLaneDown, Task: t.id, Detail: j.ln.url + ": " + res.err.Error(),
				ErrKind: classifyErr(res.err, res.status),
			})
		}
		// 这条通道对这份文件没救了：这个片上永久排除它。
		j.p.markFailed(j.ln.id, maxAttemptsPerLane)
	} else {
		if j.ln.recordFailure(now, false) {
			e.publish(Event{
				Kind: EvLaneDown, Task: t.id, Detail: j.ln.url + ": " + res.err.Error(),
				ErrKind: classifyErr(res.err, res.status),
			})
		}
		j.p.markFailed(j.ln.id, j.p.failedCount(j.ln.id)+1)
	}

	if rest := narrow(j.p, res.written); rest.size() > 0 {
		t.requeue(rest)
	}
}

func (e *Engine) handleFinal(m *doneMsg) {
	t := m.t
	t.finalizing = false
	if m.err != nil {
		if errors.Is(m.err, ErrHashMismatch) {
			e.publish(Event{Kind: EvVerifyFail, Task: t.id, ErrKind: ErrKindHash, Detail: m.err.Error()})
		}
		e.failTaskKind(t, m.err.Error(), classifyErr(m.err, 0))
		return
	}
	if t.spec.SHA256 != "" {
		e.publish(Event{Kind: EvVerifyOK, Task: t.id, Detail: t.spec.SHA256})
	}
	t.state = StateComplete
	t.speed = 0
	t.bump()
	e.saveIndex(t)
	e.removeState(t)
	e.publish(Event{Kind: EvCompleted, Task: t.id, Frame: t.frame()})
}

// finalize 在独立 goroutine 里做刷盘 / 校验 / 改名，不占用调度循环。
func (e *Engine) finalize(t *task) {
	if t.finalizing {
		return
	}
	t.finalizing = true
	t.state = StatePending
	if t.spec.SHA256 != "" {
		e.publish(Event{Kind: EvVerifyStart, Task: t.id, Frame: t.frame()})
	}
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		err := t.finish()
		e.send(&doneMsg{kind: doneFinal, t: t, err: err})
	}()
}

// ---------------------------------------------------------------- 探测与建任务

func (e *Engine) handlePrepare(m *doneMsg) {
	t := m.t
	now := time.Now()

	// 1) 以第一条成功通道报告的总长为基准。
	//    没有一条给出长度、但至少有一条是 chunked（-seq 下合法）→ 走流式。
	var ref int64
	chunked := false
	for _, pr := range m.probes {
		if pr.err != nil {
			continue
		}
		if pr.total > 0 {
			ref = pr.total
			break
		}
		if pr.chunked {
			chunked = true
		}
	}
	if ref <= 0 && chunked {
		ref = -1 // 总长未知
	}
	if ref == 0 {
		// 带上真实类别：全源不可达通常是 dns / 连接失败，别一律归成 other——
		// 上层进程要靠它选退出码。
		kind := ErrKindOther
		for _, pr := range m.probes {
			if pr.err != nil {
				kind = classifyErr(pr.err, 0)
				break
			}
		}
		e.failTaskKind(t, "all lane probes failed", kind)
		return
	}

	// 2) 长度不一致 / 探测失败的通道标记为摘除，但**保留在 lanes 里**：
	//    对外快照仍能看到完整矩阵，UI 才好显示「3/5 通道可用」。
	usable := 0
	anyRange := false
	var liars []*lane
	for _, pr := range m.probes {
		ln := pr.lane
		switch {
		case pr.err != nil:
			ln.trip(now, true)
			e.publish(Event{
				Kind: EvError, Task: t.id, Detail: ln.url + ": " + pr.err.Error(),
				ErrKind: classifyErr(pr.err, 0),
			})
		case pr.chunked && ref > 0:
			// 有多条源时，没长度的这条没法参与分片，摘掉。
			ln.trip(now, true)
			e.publish(Event{
				Kind: EvError, Task: t.id, Detail: ln.url + ": no Content-Length, cannot participate in chunking",
				ErrKind: ErrKindSize,
			})
		case pr.total > 0 && pr.total != ref:
			ln.trip(now, true)
			e.publish(Event{
				Kind: EvError, Task: t.id, Detail: ln.url + ": length differs from baseline, dropped",
				ErrKind: ErrKindSize,
			})
		case pr.lying:
			// 回 206、Content-Range 也对，但内容不随偏移变（或返回长度越界）：
			// 只能线性读。先记下来，等整轮看完再决定留不留——
			// 有诚实的源就把假的摘掉；全都是假的就留一条做单流下载。
			liars = append(liars, ln)
			e.publish(Event{
				Kind: EvError, Task: t.id,
				Detail: ln.url + ": range is not honoured, treated as a single-stream source",
				ErrKind: ErrKindRange,
			})
		default:
			usable++
			ln.state = LaneHealthy
			ln.speed = pr.speed
			ln.probeTTFB = pr.ttfb
			ln.cap = e.opts.MaxPerLane
			if pr.rangeOK {
				anyRange = true
			}
		}
	}

	// 流交接：本轮有通道回了 200、正文是整份文件 → 把这条连接留给顺序流，
	// 不再重新发请求（这是"小文件单请求"的关键）。
	if !anyRange {
		for i := range m.probes {
			if m.probes[i].handoff() {
				h := m.probes[i]
				t.handoff = &handoffStream{ln: h.lane, body: h.body, prefix: h.prefix, total: h.total, complete: h.complete}
				h.lane.state = LaneHealthy
				if h.lane.cap <= 0 {
					h.lane.cap = e.opts.Budget.MaxPerHost
				}
				for j := range m.probes {
					if j != i && m.probes[j].handoff() {
						m.probes[j].body.Close()
						m.probes[j].body = nil
					}
				}
				break
			}
		}
	}

	// 服务端在响应头里给了摘要：用户没指定摘要时用它兜底校验。
	// 写在 initTask 之前，因为校验目标在任务初始化时就定了。
	if strings.TrimSpace(t.spec.SHA256) == "" {
		for i := range m.probes {
			if m.probes[i].hasDigest {
				t.httpDigest, t.hasHTTPDigest = m.probes[i].digest, true
				break
			}
		}
	}

	// 探针一次就把整份文件读完了（文件比探测窗口还小）：数据已经在手上，
	// 直接落盘，一个额外请求都不用发。这与是否支持 Range 无关。
	for i := range m.probes {
		if !m.probes[i].complete {
			continue
		}
		h := m.probes[i]
		t.handoff = &handoffStream{ln: h.lane, prefix: h.prefix, total: h.total, complete: true}
		t.noRange = true
		t.pieceSize = h.total
		h.lane.state = LaneHealthy
		break
	}

	// 假分片源的处置：有诚实的源就全部摘掉；全是假的就留一条做线性下载。
	if len(liars) > 0 {
		if usable > 0 {
			for _, ln := range liars {
				ln.trip(now, true)
			}
		} else {
			keep := liars[0]
			keep.state = LaneHealthy
			keep.speed = 0
			keep.cap = e.opts.Budget.MaxPerHost
			for _, ln := range liars[1:] {
				ln.trip(now, true)
			}
			usable = 1
			t.noRange = true
		}
	}
	if usable == 0 {
		e.failTask(t, "no usable lanes")
		return
	}

	// 3) 一条 Range 都不支持 → 退化为单流下载，只留一条通道。
	//    -seq 则无条件走这条路：它本来就不发 Range。
	if e.opts.Budget.Seq {
		t.noRange = true
		anyRange = true // 顺序流不参与"是否可寻址"的判断
	}
	if e.opts.Budget.ForceAddr && !anyRange {
		e.failTask(t, ErrNotAddressable.Error()+": no source supports Range")
		return
	}
	t.noRange = t.noRange || !anyRange
	if t.noRange {
		chosen := false
		for _, ln := range t.lanes {
			if !ln.usable() {
				continue
			}
			if !chosen {
				chosen = true
				ln.cap = 1
				continue
			}
			ln.trip(now, true)
		}
	}

	e.initTask(t, ref)
}

// initTask 在总长确定后把任务推进到「可派发」状态。
//
// 批式探测（等全部通道）与快速启动（拿到第一个 206 就走）共用这一段，
// 两条路径的差别只在"什么时候知道总长"。
func (e *Engine) initTask(t *task, ref int64) {
	if ref < 0 {
		e.initStreaming(t)
		return
	}
	t.total = ref

	// 小文件直下：总长不超过阈值时不分片，一个请求读完。
	//
	// 分片的收益来自并行，代价是"探测 + 每片一个请求"的往返。文件小到
	// 一个请求就能在毫秒级读完时，多出来的往返反而更贵；而顺序流本来
	// 就是从 0 连续读，结果完全一样。
	if e.opts.SmallFile > 0 && !t.seq && t.total > 0 && t.total <= e.opts.SmallFile {
		t.noRange = true
		t.pieceSize = ref
	}
	if t.noRange {
		t.pieceSize = ref
	}
	if t.dynamic {
		t.promoteFastestHosts(e.opts.Budget.MaxHostsPerRes)
	}

	// 续传：路径与总长都匹配才接旧账本。-seq 明确拒绝续传，直接整份重下。
	resume := false
	if !t.seq {
		if st, ok := e.takeResume(t.finalPath); ok && st.Total == t.total {
			for _, s := range st.Done {
				if s[1] > s[0] {
					t.rs.Add(s[0], s[1])
				}
			}
			resume = true
		}
	}
	// -cpy：原文件是本地源。它不在、或尺寸与新文件总长不符，一律报错。
	if t.copyFrom != "" {
		fi, statErr := os.Stat(t.copyFrom)
		switch {
		case statErr != nil:
			e.failTaskKind(t, fmt.Sprintf("-cpy needs the original file as local source, but %s does not exist", t.copyFrom), ErrKindDisk)
			return
		case fi.Size() != t.total:
			e.failTaskKind(t, fmt.Sprintf("-cpy local source %s has size %d, which does not match remote total %d",
				t.copyFrom, fi.Size(), t.total), ErrKindSize)
			return
		}
	}

	// -rty：文件已经下完、但发现某个源是坏的，只修它写过的那些区间。
	//
	// 这时没有续传状态文件（完成的任务不写状态），所以账本要从索引重建：
	// 索引的 runs 覆盖了所有已落盘的区间。文件尺寸对不上就整份重下。
	if t.redoExcluded && len(t.exclude) > 0 && t.indexPath != "" {
		if idx, err := LoadIndex(t.indexPath); err == nil && idx.Matches(t.total, t.spec.SHA256) {
			if fi, err := os.Stat(t.finalPath); err == nil && fi.Size() == t.total {
				for _, r := range idx.Runs {
					t.rs.Add(r[0], r[1])
				}
				for _, sp := range idx.RangesOf(t.exclude) {
					t.rs.Remove(sp.Start, sp.End)
				}
				t.skipCopy = idx.RangesOf(t.exclude)
				// 就地修补：直接改最终文件，不再走 .part → rename。
				t.inPlace = true
				t.tempPath = t.finalPath
				resume = true
			}
		}
	}

	t.buildPieces()

	if err := t.openFile(resume); err != nil {
		e.failTask(t, "open file failed: "+err.Error())
		return
	}

	// -sf：提前占空间。失败不致命——不支持就退回按需分配。
	if e.opts.Preallocate {
		_ = preallocate(t.file, t.total)
	}

	// 选落盘路径：-bio 优先于 -mp；两者都没开就是直写。
	if w, werr := newWriter(t.file, t.total, e.opts); werr != nil {
		e.failTaskKind(t, "initializing the write path failed: "+werr.Error(), ErrKindDisk)
		return
	} else {
		t.w = w
	}

	// -cpy：先从本地源搬块，剩下的缺口才走网络。
	if t.copyFrom != "" {
		if err := t.copyLocalBlocks(t.skipCopy); err != nil {
			e.failTaskKind(t, "copying a block from the local source failed: "+err.Error(), ErrKindDisk)
			return
		}
		t.buildPieces()
	}

	// 探针已经把整份文件读下来了（文件比探测窗口还小）：直接落盘，
	// 一个额外请求都不用发。这是"小文件单请求"真正生效的地方。
	if h := t.handoff; h != nil && h.complete {
		t.handoff = nil
		if _, werr := t.w.WriteAt(h.prefix, 0); werr != nil {
			e.failTaskKind(t, "writing the probed prefix failed: "+werr.Error(), ErrKindDisk)
			return
		}
		t.rs.Add(0, int64(len(h.prefix)))
		t.buildPieces()
	}

	// 用户在探测阶段就按了暂停：总长和文件都备好，但不启动，等 Resume。
	if t.state == StatePaused {
		t.bump()
		e.publish(Event{Kind: EvMeta, Task: t.id, Frame: t.frame()})
		return
	}

	t.state = StateActive
	t.bump()
	e.publish(Event{Kind: EvMeta, Task: t.id, Frame: t.frame()})
	e.publish(Event{Kind: EvStarted, Task: t.id, Frame: t.frame()})

	// -dpw 预热：先在真实链路上用 1 条连接量出稳态速率，窗口过了再放量。
	// 必须在首次 replan 之前置位，否则第一拍就会按满额派发出去。
	if e.opts.Budget.Planner == PlannerDynamic && e.opts.WarmupWindow > 0 {
		t.warming = true
		t.warmUntil = time.Now().Add(e.opts.WarmupWindow)
		t.warmBase = t.rs.Total()
		e.probeDisk(filepath.Dir(t.tempPath))
	}

	// 立刻给这个任务排一次席次，别等到下一个 tick 才开跑。
	e.replan()
	t.distributeSlots()

	if t.rs.Total() >= t.total {
		e.finalize(t)
	}
}

// saveIndex 把「哪些区间是谁下的」与各源统计写进索引文件。
//
// 它服务于两件事：事后只重下坏源写过的区间、下次开局参考源质量。
// copySourceFor：-cpy 且原文件存在时，它就是本地源；否则返回空
// （这时 -cpy 等价于"只改输出位置"）。
// copySourceFor 返回 -cpy 的本地源路径。
//
// 这里**不做存在性判断**：-cpy 的语义是"原文件当本地源"，
// 源不存在或尺寸对不上必须直接报错，而不是悄悄退化成"只改输出位置"——
// 那会让人以为数据是从本地搬过去的，实际又走了一遍网络。
func copySourceFor(spec TaskSpec, finalPath string) string {
	if spec.CopyTo == "" {
		return ""
	}
	return origPathFor(spec)
}

func (e *Engine) saveIndex(t *task) {
	if t == nil || t.indexPath == "" || t.total <= 0 {
		return
	}
	var maxSpeed int64
	for _, ln := range t.lanes {
		if ln.speed > maxSpeed {
			maxSpeed = ln.speed
		}
	}
	idx := &Index{
		Ver:  indexVer,
		File: IndexFile{Path: t.finalPath, Total: t.total, SHA256: t.spec.SHA256},
	}
	for _, ln := range t.lanes {
		idx.Lanes = append(idx.Lanes, IndexLane{ID: ln.id, URL: ln.url, Proxy: ln.proxy})
		idx.Stats = append(idx.Stats, IndexStat{
			ID: ln.id, Bytes: ln.done, OK: ln.okPieces, Fail: ln.failPieces, Speed: ln.speed,
			Score: scoreOf(ln.okPieces, ln.failPieces, ln.speed, maxSpeed),
		})
	}
	idx.Runs = buildRuns(t.owner)
	_ = idx.Write(t.indexPath)
}

func (e *Engine) failTask(t *task, msg string) { e.failTaskKind(t, msg, ErrKindOther) }

func (e *Engine) failTaskKind(t *task, msg string, kind ErrorKind) {
	t.state = StateFailed
	t.errStr = msg
	t.speed = 0
	t.bump()
	e.removeState(t)
	e.publish(Event{Kind: EvFailed, Task: t.id, Frame: t.frame(), ErrKind: kind})
	e.publish(Event{Kind: EvError, Task: t.id, ErrKind: kind, Detail: msg})
	for j := range t.inflight {
		j.abort = abortRemove
		j.cancel()
	}
}

// ---------------------------------------------------------------- 抽样校验

// ownerRec 记录「这一片是谁写的」。
type ownerRec struct {
	start, end int64
	lane       int
}

// pickReference 选一条「不是它写的」通道来做比对，优先最快的健康通道。
// anchorLane 返回本任务的「基准通道」：抽样校验只拿它当参照，且不校验它自己写过的片。
//
// 它必须稳定——每次换参照等于每次换裁判，误判会互相抵消成噪声。
func (t *task) anchorLane() *lane {
	// 按通道顺序取第一条可用的：第一条 URL 是声明上的主源，
	// 和"总长以第一个响应为准"保持同一套优先级，结果才可复现。
	if t.anchor != nil && t.anchor.usable() {
		return t.anchor
	}
	for _, ln := range t.lanes {
		if ln.usable() {
			t.anchor = ln
			return ln
		}
	}
	return nil
}

// startVerify 向另一条通道取同一段字节，交给调度器去和磁盘比对。
//
// 抽样失败（网络抖动等）一律忽略：校验是旁路，不能因此让下载失败。
func (e *Engine) startVerify(t *task, p *piece, owner *lane) {
	ref := t.anchorLane()
	// 基准通道自己写的片没法自证，跳过；只有一个源时也跳过。
	if ref == nil || ref == owner {
		return
	}
	n := e.opts.VerifySampleSize
	if n <= 0 {
		n = 64 << 10
	}
	start := p.start
	end := start + n
	if end > p.end {
		end = p.end
	}
	t.verifyInflight++
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		// 必须带超时：校验是旁路，绝不能因为对端不响应就把任务钉在
		// 「等校验返回」上——那会让收尾条件永远不满足。
		vctx, cancel := context.WithTimeout(e.ctx, 15*time.Second)
		defer cancel()
		data, err := fetchPeek(vctx, ref, start, end, e.opts.UserAgent, e.opts.Headers)
		e.send(&doneMsg{kind: doneVerify, t: t, owner: owner, vstart: start, vend: end, vdata: data, err: err})
	}()
}

// handleVerify 比对磁盘与参考字节；不符就把这条通道写过的区间全部退回重下。
func (e *Engine) handleVerify(m *doneMsg) {
	t := m.t
	defer func() {
		if t.verifyInflight > 0 {
			t.verifyInflight--
		}
		// 校验全落定后，可能正好满足收尾条件。
		e.pumpTask(t)
	}()
	if m.err != nil || t.state != StateActive || t.file == nil || len(m.vdata) == 0 {
		return
	}
	got := make([]byte, len(m.vdata))
	if _, err := t.w.ReadAt(got, m.vstart); err != nil {
		return
	}
	if bytes.Equal(got, m.vdata) {
		return
	}
	e.repairFrom(t, m.owner, m.vstart)
}

// repairFrom 摘除坏通道，并把它写过的所有区间退回待下。
//
// 只修被抽到的这一片是不够的：既然它在某处吐过错误字节，它写过的每一片都不可信。
func (e *Engine) repairFrom(t *task, bad *lane, at int64) {
	if bad == nil {
		return
	}
	first := bad.usable()
	bad.trip(time.Now(), true)

	// 先掐掉它在飞的请求，并且**必须把这些片原样退回队列**：
	// 只取消不回队，这些区间就永远没人下，任务会静默卡死。
	for j := range t.inflight {
		if j.ln != bad {
			continue
		}
		j.abort = abortRepair
		j.cancel()
		p := newPiece(j.p.start, j.p.end)
		p.markFailed(bad.id, maxAttemptsPerLane)
		t.pieces = append(t.pieces, p)
	}

	var kept []ownerRec
	fixed := 0
	for _, rec := range t.owner {
		if rec.lane != bad.id {
			kept = append(kept, rec)
			continue
		}
		t.rs.Remove(rec.start, rec.end)
		p := newPiece(rec.start, rec.end)
		p.markFailed(bad.id, maxAttemptsPerLane)
		t.pieces = append(t.pieces, p)
		fixed++
	}
	t.owner = kept

	if fixed > 0 && first {
		e.publish(Event{
			Kind: EvError, Task: t.id, ErrKind: ErrKindHash,
			Detail: fmt.Sprintf("%s content mismatch at offset %d, dropped and re-fetching the %d ranges it wrote", bad.url, at, fixed),
		})
	}

	t.bump()
	e.replan()
	t.distributeSlots()
	e.pumpTask(t)
}

// startFromSeen 用攒下的探测结果定总长：以首选 URL（第一条通道）为准，
// 它没成则用序号最小的成功结果；然后逐条校验其余的。
func (e *Engine) startFromSeen(t *task) {
	if t.total != 0 || len(t.probeSeen) == 0 {
		return
	}
	// 选基准：优先 lane 0（第一条 URL），否则取最小 id。
	var ref probeResult
	var ok bool
	if pr, exists := t.probeSeen[0]; exists {
		ref, ok = pr, true
	} else {
		best := -1
		for id := range t.probeSeen {
			if best < 0 || id < best {
				best = id
			}
		}
		if best >= 0 {
			ref, ok = t.probeSeen[best], true
		}
	}
	if !ok {
		return
	}
	// 探针手上有一条现成连接（服务端无视 Range）：直接交出去，别再发一个请求。
	// 快速启动路径也要走这条，否则 200 源会变成"探测 + 再拉一次"两个请求。
	if ref.handoff() && !ref.complete && ref.total > 0 {
		t.handoff = &handoffStream{ln: ref.lane, body: ref.body, prefix: ref.prefix, total: ref.total}
		ref.lane.state = LaneHealthy
		t.noRange = true
	}
	if ref.chunked {
		// 没有 Content-Length：进入流式模式，总长收完才知道。
		for _, pr := range t.probeSeen {
			pr.lane.state = LaneHealthy
			pr.lane.cap = e.opts.Budget.MaxPerHost
		}
		t.probeSeen = nil
		e.initTask(t, -1)
		return
	}
	// 先校验：长度不符的通道在启用之前就被摘掉，绝不会被派发。
	for id, pr := range t.probeSeen {
		if id == ref.lane.id {
			continue
		}
		if pr.total > 0 && pr.total != ref.total {
			pr.lane.trip(time.Now(), true)
			e.publish(Event{
				Kind: EvError, Task: t.id, Detail: pr.lane.url + ": length differs from baseline, dropped",
				ErrKind: ErrKindSize,
			})
			continue
		}
		pr.lane.state = LaneHealthy
		pr.lane.speed = pr.speed
		pr.lane.probeTTFB = pr.ttfb
		pr.lane.cap = e.opts.Budget.MaxPerHost
	}
	if ref.lying {
		// 假分片：只能线性读，退化成单流。
		t.noRange = true
	}
	ref.lane.state = LaneHealthy
	ref.lane.speed = ref.speed
	ref.lane.probeTTFB = ref.ttfb
	ref.lane.cap = e.opts.Budget.MaxPerHost

	t.probeSeen = nil
	e.initTask(t, ref.total)
}

// probeAll 并行探测所有通道，每条约有 ProbeTimeout 的预算。
//
// 一旦某条通道判定"服务端不支持按区间取数"（回 200，或回 206 但内容是假的），
// 整个任务就只能线性下载了——其余通道的探测再准也没有意义，所以立刻取消它们，
// 省掉剩下的 RTT 和读流量。
func (t *task) probeAll(ctx context.Context, opts Options) []probeResult {
	out := make([]probeResult, len(t.lanes))
	var wg sync.WaitGroup
	allCtx, cancelAll := context.WithCancel(ctx)
	defer cancelAll()

	for i, ln := range t.lanes {
		wg.Add(1)
		go func(i int, ln *lane) {
			defer wg.Done()
			pctx, cancel := context.WithTimeout(allCtx, opts.ProbeTimeout)
			defer cancel()
			out[i] = probeLane(pctx, ln, opts.ProbeSize, opts.UserAgent, opts.Budget.Seq, opts.Headers, true)
			// 这条通道说了"不能按区间取"→ 其余探针没有存在价值了。
			if out[i].err == nil && !out[i].rangeOK && out[i].total > 0 {
				cancelAll()
			}
		}(i, ln)
	}
	wg.Wait()
	return out
}

// ---------------------------------------------------------------- 周期任务

func (e *Engine) onTick() {
	e.tickCount++
	dt := e.opts.TickInterval.Seconds()
	now := time.Now()

	// 先处理预热到期：本拍就要按新速率放量。
	for _, id := range e.order {
		t := e.tasks[id]
		if t == nil || !t.warming {
			continue
		}
		if !now.Before(t.warmUntil) {
			t.warming = false
			t.bump()
		}
	}
	// 快速启动的宽限到期：用已攒下的探测结果开跑。
	for _, id := range e.order {
		t := e.tasks[id]
		if t == nil || t.total != 0 || len(t.probeSeen) == 0 {
			continue
		}
		primarySettled := len(t.lanes) == 0 || t.lanes[0].state != LaneProbing
		if primarySettled || now.Sub(t.probeStart) > e.opts.FastStartGrace || t.probeLeft == 0 {
			e.startFromSeen(t)
		}
	}

	// 磁盘基线与主机权重的调整都只在预热期内做一次。
	if rate := e.diskRate.Load(); rate > 0 {
		e.applyDiskBaseline(rate)
		e.diskRate.Store(-1)
	}

	frames := make([]TaskFrame, 0, len(e.tasks))
	for _, id := range e.order {
		t := e.tasks[id]
		if t == nil || t.state != StateActive {
			continue
		}

		cur := t.rs.Total()
		if t.lastDone > 0 && cur >= t.lastDone {
			inst := int64(float64(cur-t.lastDone) / dt)
			// EWMA：面向显示的速度，不追求数学上的瞬时精确。
			t.speed = (t.speed*3 + inst*2) / 5
		}
		t.lastDone = cur

		for _, ln := range t.lanes {
			d := ln.done - ln.lastDone
			inst := int64(float64(d) / dt)
			ln.speed = (ln.speed*3 + inst*2) / 5
			ln.lastDone = ln.done
		}

		// 主机级吞吐汇总后，决定要不要收回/归还粘连权。
		for _, g := range t.hosts {
			var s int64
			for _, ln := range g.lanes {
				s += ln.speed
			}
			g.speed = s
		}
		t.updateSticky()

		e.checkBlocked(t, now)

		if t.state == StateActive {
			frames = append(frames, t.frame())
		}
	}

	// 先采样磁盘，再重算分配表，最后落到各任务的通道组。
	e.observeDisk()
	e.replan()
	for _, id := range e.order {
		if t := e.tasks[id]; t != nil && t.state == StateActive {
			t.distributeSlots()
		}
	}

	if len(frames) > 0 {
		e.publish(Event{Kind: EvTick, Frames: frames})
	}
	if e.tickCount%10 == 0 {
		e.saveState()
		for _, id := range e.order {
			if t := e.tasks[id]; t != nil && t.state == StateActive {
				e.saveIndex(t)
			}
		}
	}
}

// probeDisk 在后台测一次磁盘写入吞吐（16 MiB + fsync），只跑一次。
func (e *Engine) probeDisk(dir string) {
	if !e.diskRate.CompareAndSwap(0, diskProbeBusy) {
		return
	}
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		e.diskRate.Store(measureWriteRate(dir))
	}()
}

const (
	diskProbeBusy = -2
	diskProbeSize = 16 << 20
)

// measureWriteRate 往目标目录写一块临时数据，量出真实写入吞吐（bytes/s）。
//
// 之所以要主动测一次：页缓存会让运行时采样在开头一段时间「快到不像话」，
// 只有真正写满并 fsync，才量得到磁盘的稳态速度。
func measureWriteRate(dir string) int64 {
	f, err := os.CreateTemp(dir, ".gdl-diskprobe-*")
	if err != nil {
		return 0
	}
	name := f.Name()
	defer os.Remove(name)

	buf := make([]byte, 1<<20)
	for i := range buf {
		buf[i] = byte(i)
	}
	start := time.Now()
	var written int64
	for written < diskProbeSize {
		n, err := f.Write(buf)
		if err != nil {
			f.Close()
			return 0
		}
		written += int64(n)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return 0
	}
	el := time.Since(start)
	f.Close()
	if el <= 0 {
		return 0
	}
	return int64(float64(written) / el.Seconds())
}

// applyDiskBaseline 把磁盘吞吐折算成「能同时喂饱几条连接」。
//
// 预热期每个任务只有一条连接，所以此时的通道速率就是单连接速率；
// 磁盘能撑住的并发 ≈ 磁盘吞吐 / 单连接速率。
func (e *Engine) applyDiskBaseline(rate int64) {
	var sum int64
	var n int
	for _, id := range e.order {
		t := e.tasks[id]
		if t == nil || t.state != StateActive {
			continue
		}
		for _, ln := range t.lanes {
			if ln.speed > 0 {
				sum += ln.speed
				n++
			}
		}
	}
	if n == 0 {
		return
	}
	per := sum / int64(n)
	if per <= 0 {
		return
	}
	slots := rate / per
	if slots < 1 {
		slots = 1
	}
	if max := int64(e.opts.Budget.MaxConns); slots > max {
		slots = max
	}
	e.diskCap = int(slots)
}

// observeDisk 用本窗口的写入时延更新磁盘可容纳的席位数。
//
// 只降不升是刻意的：进入瓶颈要快（否则已经开始抖了还在加压），
// 退出瓶颈要慢（等确认真的恢复了再提，避免来回震荡）。
func (e *Engine) observeDisk() {
	if e.opts.Budget.Planner != PlannerDynamic {
		return // 固定模式不读运行中的信号
	}
	if e.wstat.sampleCount() == 0 {
		return
	}
	p := e.wstat.p95()
	e.wstat.reset()

	limit := e.opts.Budget.MaxConns
	switch {
	case p > 50*time.Millisecond:
		// 长尾明显：磁盘跟不上，席位砍到 3/4（至少留 1）。
		e.diskCap = e.diskCap * 3 / 4
		if e.diskCap < 1 {
			e.diskCap = 1
		}
	case p > 20*time.Millisecond:
		// 轻微压力：不再加，也不急着砍。
	case p < 8*time.Millisecond:
		e.diskCap += 2
	}
	if e.diskCap > limit {
		e.diskCap = limit
	}
	if e.diskCap < 1 {
		e.diskCap = 1
	}
}

// replan 重算全局分配表。派发层只读这张表，不关心模式。
func (e *Engine) replan() {
	b := e.opts.Budget
	capacity := b.MaxConns
	if b.Planner == PlannerDynamic && e.diskCap > 0 && e.diskCap < capacity {
		capacity = e.diskCap
	}

	var ds []slotDemand
	for _, id := range e.order {
		t := e.tasks[id]
		if t == nil || t.state != StateActive || t.total <= 0 {
			continue
		}
		remain := t.total - t.rs.Total()
		if remain <= 0 {
			continue
		}
		if t.finalizing {
			continue
		}
		absorb := t.absorbSlots()
		if t.warming {
			absorb = 1 // 预热期每个任务只放一条连接
		}
		ds = append(ds, slotDemand{ID: id, Remain: remain, Absorb: absorb})
	}
	if len(ds) == 0 {
		e.plan = make(map[TaskID]int)
		for _, id := range e.order {
			if t := e.tasks[id]; t != nil && t.state == StateActive {
				t.slots = 0
			}
		}
		return
	}

	weight := func(d slotDemand) float64 {
		if b.Planner == PlannerDynamic {
			return float64(d.Remain) // 按剩余量注水 → 等完工时间 → makespan 最优
		}
		return float64(d.Absorb) // 固定规则：只看能吸收多少，不看实测速率
	}

	// 静态模式的保底：先从池子里扣出来，剩下的才参与按需分配。
	floor := 0
	if b.Planner == PlannerFixed {
		floor = b.MinConns
	}
	plan := allocateWithFloor(capacity, ds, weight, floor, e.tickCount)
	e.plan = plan

	for _, id := range e.order {
		t := e.tasks[id]
		if t == nil || t.state != StateActive {
			continue
		}
		v, ok := plan[id]
		if !ok {
			t.slots = 0
			continue
		}
		// 阻尼：动态模式下小幅变化不动，避免在 3/4 之间来回跳。
		// 但「小幅」必须同时看绝对值与相对值——2→3 只差 1，
		// 对只有 2 个席位的任务却是 +50%，忽略它等于让容量空着。
		if b.Planner == PlannerDynamic && t.slots > 0 &&
			absInt(v-t.slots) < 2 && absInt(v-t.slots)*2 < t.slots {
			continue
		}
		t.slots = v
	}
}

// seqRestart 处理 -seq 模式的失败：丢掉已写部分，整份从头重来。
//
// 顺序流没有可续的断点（也不该有），所以这里同时把账本与文件都清空，
// 否则下一次写入会叠在错误的前缀上。
func (e *Engine) seqRestart(t *task, cause error) {
	t.seqRetry++
	if t.seqRetry > 3 {
		e.failTask(t, fmt.Sprintf("sequential download still failing after %d retries: %v", t.seqRetry, cause))
		return
	}
	t.rs = RangeSet{}
	if t.file != nil {
		if err := t.file.Truncate(0); err == nil {
			_ = t.file.Truncate(t.total)
		}
	}
	t.pieces = t.pieces[:0]
	if t.total > 0 {
		t.pieces = append(t.pieces, newPiece(0, t.total))
	}
	t.bump()
	e.publish(Event{Kind: EvStarted, Task: t.id, Frame: t.frame()})
}

func absInt(v int) int {
	if v < 0 {
		return -v
	}
	return v
}

// checkBlocked 处理「一条通道都用不了」的状态：
// 先进入静默等待（任务仍是 active，速度归零），超过 BlockTimeout 才判失败。
func (e *Engine) checkBlocked(t *task, now time.Time) {
	if t.finalizing {
		t.blockedAt = time.Time{}
		return
	}
	// 真的做完了：清计时。流式模式总长为 0，不能用账本判定。
	if !t.streaming && t.rs.Total() >= t.total {
		t.blockedAt = time.Time{}
		return
	}
	// 还有缺口、却没有片也没有在飞请求——这是「卡住」而不是「没事干」。
	// 以前这里会清计时，于是既不自愈也不报错，表现为永远停在 99%。
	if len(t.pieces) == 0 && len(t.inflight) == 0 {
		if t.blockedAt.IsZero() {
			t.blockedAt = now
			return
		}
		if now.Sub(t.blockedAt) > e.opts.BlockTimeout {
			e.failTaskKind(t, "internal stall: gaps remain but nothing is pending and it cannot self-heal", ErrKindOther)
		}
		return
	}
	// 片还在，但没有任何一条通道还能接它——每条通道在这个片上的尝试次数都用尽了。
	//
	// 这不是"有活可干"：和"没有可用通道"是同一种处境，必须计入阻塞并最终失败。
	// 之前漏了这一种，结果是任务永远停在那里：.part 停在某个大小、没有 tick、
	// 也没有 completed/failed，账本上留着几段永远补不上的缺口。
	if len(t.pieces) > 0 && len(t.inflight) == 0 && t.peekPiece(now) == nil {
		if t.blockedAt.IsZero() {
			t.blockedAt = now
			return
		}
		if now.Sub(t.blockedAt) > e.opts.BlockTimeout {
			e.failTaskKind(t, "no lane can take the remaining pieces: every lane exhausted its attempts on them",
				ErrKindOther)
		}
		return
	}

	usable := 0
	for _, ln := range t.lanes {
		if ln.available(now) {
			usable++
		}
	}
	if usable > 0 {
		t.blockedAt = time.Time{}
		return
	}
	if t.blockedAt.IsZero() {
		t.blockedAt = now
		return
	}
	if now.Sub(t.blockedAt) > e.opts.BlockTimeout {
		e.failTask(t, ErrAllLanesGone.Error())
	}
}

// ---------------------------------------------------------------- 命令

func (e *Engine) do(fn func(*Engine) error) error {
	c := &command{fn: fn, reply: make(chan error, 1)}
	select {
	case e.cmdCh <- c:
	case <-e.ctx.Done():
		return ErrClosed
	}
	select {
	case err := <-c.reply:
		return err
	case <-e.ctx.Done():
		return ErrClosed
	}
}

// AddTask 登记一个任务并立刻返回 id；探测在后台进行。
func (e *Engine) AddTask(spec TaskSpec) (TaskID, error) {
	var id TaskID
	err := e.do(func(eng *Engine) error {
		t, err := eng.createTask(spec)
		if err != nil {
			return err
		}
		id = t.id
		return nil
	})
	if err != nil {
		return 0, err
	}
	return id, nil
}

func (e *Engine) createTask(spec TaskSpec) (*task, error) {
	if len(spec.URLs) == 0 {
		return nil, fmt.Errorf("%w: urls must not be empty", ErrBadSpec)
	}
	for _, u := range spec.URLs {
		pu, err := url.Parse(u)
		if err != nil || (pu.Scheme != "http" && pu.Scheme != "https") {
			return nil, fmt.Errorf("%w: only http/https accepted: %s", ErrBadSpec, u)
		}
	}

	dir, out, finalPath, tempPath, err := resolvePaths(spec)
	if err != nil {
		return nil, err
	}

	conc := spec.Concurrency
	if conc <= 0 {
		conc = e.opts.MaxPerTask
	}
	if conc <= 0 {
		conc = e.opts.Budget.MaxConns
	}
	if conc < 1 {
		conc = 1
	}
	ps := spec.PieceSize
	if ps <= 0 {
		ps = e.opts.PieceSize
	}
	if ps < e.opts.MinPieceSize {
		ps = e.opts.MinPieceSize
	}

	// -vf：要求校验就必须给 hash，缺了直接拒，不猜。
	if e.opts.Budget.Verify && spec.SHA256 == "" {
		return nil, fmt.Errorf("%w: -vf is set but the task provides no hash", ErrBadSpec)
	}

	spec.Dir, spec.Out = dir, out

	e.nextID++
	t := &task{
		id:         TaskID(e.nextID),
		spec:       spec,
		state:      StatePending,
		conc:       conc,
		pieceSize:  ps,
		align:      e.opts.Align,
		finalPath:  finalPath,
		tempPath:   tempPath,
		inflight:   make(map[*job]struct{}),
		indexPath:  resolveIndexPath(spec.IndexPath, finalPath),
		copyFrom:   copySourceFor(spec, finalPath),
		verifyEnabled: e.opts.VerifySampleEvery > 0,
		exclude:    toStringSet(spec.ExcludeURLs),
		redoExcluded: spec.RedoExcluded,
		dynamic:    e.opts.Budget.Planner == PlannerDynamic,
		maxPerHost: e.opts.Budget.MaxPerHost,
		minPerHost: e.opts.Budget.MinPerHost,
		seq:        e.opts.Budget.Seq,
	}

	// 通道矩阵：每个 URL × 每个代理。
	proxies := spec.Proxies
	if len(proxies) == 0 {
		proxies = []string{""}
	}
	// -es：被排除的源既不再参与下载，也不在重下时被选中。
	urls := spec.URLs
	if len(t.exclude) > 0 {
		keep := make([]string, 0, len(urls))
		for _, u := range urls {
			if !t.exclude[u] {
				keep = append(keep, u)
			}
		}
		if len(keep) == 0 {
			return nil, fmt.Errorf("%w: all sources were excluded by -es", ErrBadSpec)
		}
		urls = keep
	}

	lid := 0
	for _, u := range urls {
		for _, px := range proxies {
			ln, err := newLane(lid, u, px, e.opts)
			if err != nil {
				return nil, err
			}
			t.lanes = append(t.lanes, ln)
			lid++
		}
	}
	t.hosts = buildHostGroups(t.lanes)
	t.selectPrimaryHosts(e.opts.Budget.MaxHostsPerRes)
	// -hpx 是「这台主机总共允许多少并发」，必须跨任务共享。
	t.hostFull = e.hostSaturated

	e.tasks[t.id] = t
	e.order = append(e.order, t.id)
	e.publish(Event{Kind: EvAdded, Task: t.id, Frame: t.frame()})

	if e.fastStartEligible(t) {
		// 快速启动：谁先回来谁先启用，拿到第一个 206 就切网格开跑。
		for _, ln := range t.lanes {
			ln.state = LaneProbing
		}
			t.probeLeft = len(t.lanes)
		t.probeStart = time.Now()
		for _, ln := range t.lanes {
			e.wg.Add(1)
			go func(ln *lane) {
				defer e.wg.Done()
				pctx, cancel := context.WithTimeout(e.ctx, e.opts.ProbeTimeout)
				defer cancel()
				pr := probeLane(pctx, ln, e.opts.ProbeSize, e.opts.UserAgent, false, e.opts.Headers, true)
				e.send(&doneMsg{kind: doneProbe, t: t, probe: pr})
			}(ln)
		}
	} else {
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			probes := t.probeAll(e.ctx, e.opts)
			e.send(&doneMsg{kind: donePrepare, t: t, probes: probes})
		}()
	}

	return t, nil
}

// fastStartEligible 判断这个任务能否走「首个通道就开跑」。
//
// 只有固定规则、非顺序流、且没有被 --faddr 要求"全源必须可寻址"时才成立——
// 那两种情况必须等全部探测结果才能下结论。
func (e *Engine) fastStartEligible(t *task) bool {
	b := e.opts.Budget
	if b.Planner != PlannerFixed || b.Seq || b.ForceAddr {
		return false
	}
	return len(t.lanes) > 1
}

// handleProbe 处理快速启动路径上单条通道的探测结果。
//
// 第一条成功的通道立刻把任务推进到可派发状态（其余通道此时还在探测，
// 它们的 state 是 LaneProbing，不会被派发）；后续通道回来时只做校验与接入。
func (e *Engine) handleProbe(m *doneMsg) {
	t := m.t
	pr := m.probe
	now := time.Now()
	if t.probeLeft > 0 {
		t.probeLeft--
	}

	// 还没确定总长：先攒着，等首选 URL 有结论或宽限到期再统一校验。
	if t.total == 0 {
		if t.probeSeen == nil {
			t.probeSeen = make(map[int]probeResult, len(t.lanes))
		}
		// chunked 的 total 是 0，但它是合法的「总长未知」，不是失败。
		if pr.err != nil || (pr.total <= 0 && !pr.chunked) {
			pr.lane.trip(now, true)
			e.publish(Event{
				Kind: EvError, Task: t.id, Detail: pr.lane.url + ": probe failed",
				ErrKind: classifyErr(pr.err, 0),
			})
		} else {
			t.probeSeen[pr.lane.id] = pr
		}
		primarySettled := len(t.lanes) == 0 || t.lanes[0].state != LaneProbing
		if primarySettled || now.Sub(t.probeStart) > e.opts.FastStartGrace || t.probeLeft == 0 {
			// 探针一次读完整份文件（比探测窗口还小）：把数据直接交给任务，
			// 后面不用再发请求。快速启动路径也要认这种情况，否则小文件
			// 依然会走"探测 + 再拉一次"。
			if pr.complete && pr.total > 0 && t.handoff == nil {
				t.handoff = &handoffStream{ln: pr.lane, prefix: pr.prefix, total: pr.total, complete: true}
				t.noRange = true
			}
			e.startFromSeen(t)
		}
		return
	}

	if t.state == StateFailed || t.state == StateRemoved {
		return
	}

	// 已有总长：只做一致性校验，通过就让它加入派发。
	switch {
	case pr.err != nil:
		pr.lane.trip(now, true)
		e.publish(Event{
			Kind: EvError, Task: t.id, Detail: pr.lane.url + ": " + pr.err.Error(),
			ErrKind: classifyErr(pr.err, 0),
		})
	case pr.total > 0 && pr.total != t.total:
		pr.lane.trip(now, true)
		e.publish(Event{
			Kind: EvError, Task: t.id, Detail: pr.lane.url + ": length differs from baseline, dropped",
			ErrKind: ErrKindSize,
		})
	default:
		pr.lane.state = LaneHealthy
		pr.lane.speed = pr.speed
		pr.lane.probeTTFB = pr.ttfb
		pr.lane.cap = e.opts.Budget.MaxPerHost
		// 新通道接入：重排一次席位，让它立刻能分到活。
		e.replan()
		t.distributeSlots()
		e.pumpTask(t)
	}

	if t.probeLeft == 0 {
		t.probed = true
		if t.dynamic {
			t.promoteFastestHosts(e.opts.Budget.MaxHostsPerRes)
		}
		e.replan()
		t.distributeSlots()
	}
}

// Pause 暂停任务：取消在飞请求，但把已写入的区间留在文件里。
func (e *Engine) Pause(id TaskID) error {
	return e.do(func(eng *Engine) error {
		t := eng.tasks[id]
		if t == nil {
			return fmt.Errorf("gdl: task %d not found", id)
		}
		if t.state != StateActive && t.state != StatePending {
			return nil
		}
		if t.finalizing {
			return nil
		}
		for j := range t.inflight {
			j.abort = abortPause
			j.cancel()
		}
		t.state = StatePaused
		t.speed = 0
		t.bump()
		eng.saveIndex(t)
		eng.publish(Event{Kind: EvPaused, Task: t.id, Frame: t.frame()})
		eng.saveState()
		return nil
	})
}

// Resume 从暂停恢复。待下片由「已落盘区间」重新算出来。
//
// 若还有暂停时的在飞请求没回来，先记下意图，等它们排干净再重建片列表——
// 否则重建出来的片会和那些回包重复入队。
func (e *Engine) Resume(id TaskID) error {
	return e.do(func(eng *Engine) error {
		t := eng.tasks[id]
		if t == nil {
			return fmt.Errorf("gdl: task %d not found", id)
		}
		if t.state != StatePaused {
			return nil
		}
		if len(t.inflight) > 0 {
			t.wantActive = true
			return nil
		}
		eng.activate(t)
		return nil
	})
}

// activate 把任务切到运行态并按缺口重建片列表。
func (e *Engine) activate(t *task) {
	t.state = StateActive
	t.wantActive = false
	t.blockedAt = time.Time{}
	t.buildPieces()
	t.bump()
	e.publish(Event{Kind: EvResumed, Task: t.id, Frame: t.frame()})
	e.replan()
	t.distributeSlots()
	e.pumpTask(t)
}

// Cancel 取消任务并清掉临时文件。
func (e *Engine) Cancel(id TaskID) error {
	return e.do(func(eng *Engine) error {
		t := eng.tasks[id]
		if t == nil {
			return fmt.Errorf("gdl: task %d not found", id)
		}
		for j := range t.inflight {
			j.abort = abortRemove
			j.cancel()
		}
		t.state = StateRemoved
		t.bump()
		// 先收写路径再删文件：Windows 上只要有活跃映射，DeleteFile 会返回
		// ERROR_USER_MAPPED_FILE，.part 就留在磁盘上了。
		if t.w != nil {
			_ = t.w.Close()
			t.w = nil
		}
		if t.file != nil {
			t.file.Close()
			t.file = nil
		}
		os.Remove(t.tempPath)
		eng.removeState(t)
		eng.publish(Event{Kind: EvRemoved, Task: t.id, Frame: t.frame()})
		return nil
	})
}

// Wait 等任务进入终态。只靠事件，不做轮询。
func (e *Engine) Wait(ctx context.Context, id TaskID) error {
	snap, ch, cancel, err := e.Attach()
	if err != nil {
		return err
	}
	defer cancel()

	for _, f := range snap.Tasks {
		if f.ID != id {
			continue
		}
		switch f.State {
		case StateComplete:
			return nil
		case StateFailed:
			return errors.New(f.Err)
		case StateRemoved:
			return errors.New("gdl: task cancelled")
		}
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-ch:
			if !ok {
				return ErrClosed
			}
			if ev.Task != id {
				continue
			}
			switch ev.Kind {
			case EvCompleted:
				return nil
			case EvFailed:
				return errors.New(ev.Frame.Err)
			case EvRemoved:
				return errors.New("gdl: task cancelled")
			}
		}
	}
}

// ---------------------------------------------------------------- 订阅

// Attach 是冷启动锚点：拿一次全量快照，之后一直收增量事件。
// 没有这一步，一个已经暂停、此后不再变化的任务永远不会出现在订阅方。
func (e *Engine) Attach() (Snapshot, <-chan Event, func(), error) {
	ch := make(chan Event, 128)
	var snap Snapshot
	err := e.do(func(eng *Engine) error {
		snap = eng.snapshot()
		eng.subs[&subscriber{ch: ch}] = struct{}{}
		return nil
	})
	if err != nil {
		return Snapshot{}, nil, nil, err
	}
	cancel := func() {
		_ = e.do(func(eng *Engine) error {
			for s := range eng.subs {
				if s.ch == ch {
					delete(eng.subs, s)
					close(ch)
					break
				}
			}
			return nil
		})
	}
	return snap, ch, cancel, nil
}

func (e *Engine) snapshot() Snapshot {
	s := Snapshot{Seq: e.seq}
	for _, id := range e.order {
		if t := e.tasks[id]; t != nil {
			s.Tasks = append(s.Tasks, t.frame())
		}
	}
	return s
}

// publish 广播事件。
//
// 状态帧允许丢（丢一帧由下一帧治愈）；生命周期事件不允许丢，
// 所以订阅者一旦跟不上就直接断开，让它重新 Attach 拉快照，
// 而不是让它带着一份错的本地状态继续跑。
func (e *Engine) publish(ev Event) {
	e.seq++
	ev.Seq = e.seq
	if ev.At.IsZero() {
		ev.At = time.Now()
	}
	if e.push != nil {
		e.push.enqueue(ev)
	}
	for s := range e.subs {
		select {
		case s.ch <- ev:
		default:
			if !ev.Kind.Loseable() {
				delete(e.subs, s)
				close(s.ch)
			}
		}
	}
}

// ---------------------------------------------------------------- 小工具

func narrow(p *piece, written int64) *piece {
	if written <= 0 {
		return p
	}
	np := newPiece(p.start+written, p.end)
	for k, v := range p.failed {
		np.markFailed(k, v)
	}
	return np
}

// requeueSplit 把二分后的两个半片排回队列；太小就整体重排，避免碎片。
//
// 分点必须落在 align 的整数倍上：-alg 的存在是因为**上游要求 Range 请求的起点对齐**，
// 二分会产生新的请求，所以它也得守这条。吸附后两半若不足最小片，就放弃拆分——
// 宁可整片下发，也不发一个违规请求或制造碎片。
func (e *Engine) requeueSplit(t *task, p *piece) {
	if p.size() < 2*e.opts.MinPieceSize {
		t.requeue(p)
		return
	}
	mid := p.start + p.size()/2
	if align := t.align; align > 1 {
		mid -= mid % align
	}
	if mid <= p.start || mid >= p.end ||
		mid-p.start < e.opts.MinPieceSize || p.end-mid < e.opts.MinPieceSize {
		t.requeue(p)
		return
	}
	a := newPiece(p.start, mid)
	b := newPiece(mid, p.end)
	for k, v := range p.failed {
		a.markFailed(k, v)
		b.markFailed(k, v)
	}
	t.requeue(a)
	t.requeue(b)
}

// hostSaturated 判断某个出口主机是否已经用满 -hpx。
//
// 只在调度 goroutine 里调用（pickLane / startJob / handlePiece 都在这里），
// 所以不需要加锁。
func (e *Engine) hostSaturated(key string) bool {
	if e.opts.Budget.MaxPerHost <= 0 {
		return false
	}
	return e.hostLoad[key] >= e.opts.Budget.MaxPerHost
}
// ---------------------------------------------------------------- 流式模式

// initStreaming 进入「总长未知」的顺序流模式（-seq 遇到 chunked 响应）。
//
// 与普通任务的区别：没有片、没有账本预填、不做续传（-seq 本来就不续传），
// 边收边写，EOF 时把实际字节数当作总长。
func (e *Engine) initStreaming(t *task) {
	t.streaming = true
	t.total = 0
	t.tempPath = t.finalPath + ".part"

	if err := t.openFile(false); err != nil {
		e.failTask(t, "open file failed: "+err.Error())
		return
	}
	// 总长未知就没法映射，也不能预分配（-sf/-mp/-bio 都不适用）。
	t.w = &directWriter{f: t.file}

	if t.state == StatePaused {
		t.bump()
		e.publish(Event{Kind: EvMeta, Task: t.id, Frame: t.frame()})
		return
	}
	t.state = StateActive
	t.bump()
	e.publish(Event{Kind: EvMeta, Task: t.id, Frame: t.frame()})
	e.publish(Event{Kind: EvStarted, Task: t.id, Frame: t.frame()})
	e.pumpTask(t)
}

// startStreamJob 派一条「从 0 读到 EOF」的顺序流。
func (e *Engine) startStreamJob(t *task, ln *lane) {
	jctx, cancel := context.WithCancel(e.ctx)
	j := &job{t: t, ln: ln, p: &piece{start: 0, end: 0}, ctx: jctx, cancel: cancel, start: time.Now(), stream: true}

	t.inflight[j] = struct{}{}
	ln.inflight++
	if ln.host != nil {
		ln.host.inflight++
		e.hostLoad[ln.host.key]++
	}
	e.inflightTotal++

	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		res := fetchStream(jctx, ln, t.w, e.opts.UserAgent, &e.wstat, e.opts.Headers, &j.written)
		cancel()
		e.send(&doneMsg{kind: donePiece, t: t, j: j, result: res})
	}()
}

// handleStream 处理一条顺序流的结果。
func (e *Engine) handleStream(t *task, j *job, res pieceResult) {
	if res.written > 0 {
		j.ln.done += res.written
	}

	if res.err == nil {
		// EOF 就是终点：收到的字节数就是总长。
		t.total = res.written
		t.rs = RangeSet{}
		if res.written > 0 {
			t.rs.Add(0, res.written)
		}
		t.bump()
		e.publish(Event{Kind: EvMeta, Task: t.id, Frame: t.frame()})
		e.finalize(t)
		return
	}

	// -seq 不续传：断了就从 0 重来，整份重下。
	t.seqRetry++
	if t.seqRetry > 3 {
		e.failTask(t, fmt.Sprintf("sequential download still failing after %d retries: %v", t.seqRetry, res.err))
		return
	}
	if t.file != nil {
		_ = t.file.Truncate(0)
	}
	if j.ln != nil {
		j.ln.recordFailure(time.Now(), res.fatal)
	}
	t.bump()
	e.publish(Event{Kind: EvStarted, Task: t.id, Frame: t.frame()})
	e.pumpTask(t)
}