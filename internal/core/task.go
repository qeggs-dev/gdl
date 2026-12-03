package core

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// maxAttemptsPerLane 是「同一片在同一条通道上」最多试几次。
// 超过之后该组合永久排除，片换通道重下。
const maxAttemptsPerLane = 3

// piece 是一个调度单位。它只是「现在要去下的一个区间」，
// 可以被随时丢掉或二分；真正记录进度的账本是 task.rs。
type piece struct {
	start, end int64
	failed     map[int]int // laneID -> 该通道在这个片上的失败次数
}

func newPiece(start, end int64) *piece {
	// failed 延迟分配：绝大多数片一次都不用重试，
	// 给每片都挂一个 map 在几十万片的文件上就是白扔几十 MB。
	return &piece{start: start, end: end}
}

// failedCount 返回某通道在这个片上的失败次数（未分配 map 时恒为 0）。
func (p *piece) failedCount(lane int) int {
	if p.failed == nil {
		return 0
	}
	return p.failed[lane]
}

// markFailed 记一次失败；首次失败才分配 map。
func (p *piece) markFailed(lane, n int) {
	if p.failed == nil {
		p.failed = make(map[int]int, 2)
	}
	p.failed[lane] = n
}

func (p *piece) size() int64 { return p.end - p.start }

// indexEnabled 表示这个任务要不要记录字节归属（抽样校验或索引任一开启）。
func (t *task) indexEnabled() bool {
	return t.indexPath != "" || t.verifyEnabled
}

// absorbSlots 返回这个任务当前最多能「吸收」几个席位。
//
// 两个约束取小：主机数 × 单主机上限，以及「剩余量还能切出几片」——
// 只剩 500 KiB 的任务给它 16 个席位也是浪费，它根本切不出 16 片。
func (t *task) absorbSlots() int {
	if t.noRange {
		return 1
	}
	remain := t.total - t.rs.Total()
	if remain <= 0 {
		return 0
	}
	n := len(t.hosts) * t.maxPerHost
	if n < 1 {
		n = 1
	}
	pieces := int((remain + t.pieceSize - 1) / t.pieceSize)
	if pieces < 1 {
		pieces = 1
	}
	if pieces < n {
		n = pieces
	}
	return n
}

// task 是单个下载任务的全部状态。
//
// 只有引擎的调度 goroutine 可以读写它；除此以外没有任何地方碰它，
// 所以它内部一个锁都不用。
type task struct {
	id   TaskID
	spec TaskSpec

	state TaskState
	rev   uint64

	total   int64
	lanes   []*lane
	pieces  []*piece
	inflight map[*job]struct{}

	rs RangeSet

	file      *os.File
	w         writer   // 落盘出口：直写 / mmap / 缓冲合并
	tempPath  string
	finalPath string

	speed    int64
	lastDone int64

	errStr string

	conc      int
	pieceSize int64

	// 资源分配（planner 的产出）
	slots      int          // 本任务当前拿到的席位数
	hosts      []*hostGroup // 按出口主机归并后的通道组
	primary    map[string]bool // -rpx 选中的主动主机，其余作备用
	dynamic    bool         // 该任务是否走动态规划
	maxPerHost int          // 单主机并发上限
	minPerHost int          // 单主机保底（粘连，仅 -hpm 生效）

	// -seq：单资源单流顺序写
	seq      bool
	// streaming 表示「总长未知」：-seq 遇到没有 Content-Length 的响应时进入，
	// 边收边写，收完 EOF 才知道多大。总长全程为 0，不能用 total 做任何判定。
	streaming bool
	seqRetry int

	// 快速启动（-fst）：探测是流式的，先到先用。
	completedPieces int // 已完成片计数，用于抽样校验的取模
		owner           []ownerRec // 每片是谁写的
		indexPath       string
	verifyEnabled   bool
	exclude         map[string]bool
	redoExcluded    bool
	hostFull        func(string) bool // 全局单主机是否已满（跨任务共享）
	copyFrom        string // -cpy 的本地源
	skipCopy        []Span // -cpy 搬运时要跳过的区间（-rty 排除的源写过的部分）（原文件），能搬的块直接从它拷
	inPlace         bool // -rty 就地修补：直接改最终文件，不做 .part → rename
	anchor          *lane // 抽样校验的参照通道
	verifyInflight  int   // 还在跑的抽样校验数：未清零前不能收尾（稳定，不校验它自己写的片），抽样校验发现坏源时据此定点重下
		probeLeft int
	align     int64 // 片边界对齐粒度（-alg），0/1 表示不对齐

	// httpDigest：服务端在响应头里给的摘要；用户没给摘要时用它校验。
	httpDigest    Digest
	hasHTTPDigest bool

	// handoff：探针留下的一条现成连接（服务端不支持 Range 时），
	// 顺序流直接续读它，省掉重新发请求的 RTT。
	handoff *handoffStream
	probeStart    time.Time // 快速启动的起点：用来给「首选 URL」留一段宽限
	pendingTotal  int64     // 非首选通道先报的总长，等首选通道或宽限期到期再用
	probeSeen    map[int]probeResult // 快速启动：已回报的探测结果，定总长时统一校验
	probed    bool

	// -dpw：预热窗口。窗口内只放 1 条连接，用来量稳态速率。
	warming   bool
	warmUntil time.Time
	warmBase  int64 // 窗口起点的已完成字节，用于估算预热带宽

	noRange    bool
	finalizing bool
	// wantActive 表示「用户已经点了恢复，但还有暂停时的在飞请求没排干净」。
	// 不等它们回来就重建片列表，会和它们的回包重复入队。
	wantActive bool

	blockedAt time.Time
}

func (t *task) bump() { t.rev++ }

// digest 返回本任务的校验目标（算法 + 值）。解析失败时返回空 Digest，
// 具体错误在 initTask 里已经报过，这里不再重复。
func (t *task) digest() Digest {
	// 用户没给摘要就用服务端给的（响应头里的），显式指定的永远优先。
	if strings.TrimSpace(t.spec.SHA256) == "" && t.hasHTTPDigest {
		return t.httpDigest
	}
	d, err := digestOf(t.spec.SHA256, t.spec.Algo)
	if err != nil {
		return Digest{}
	}
	return d
}

// completed 返回已完成的字节数。
//
// 流式模式下总长未知、账本要等收完才结算，进度只能沿用在飞请求的写入计数。
func (t *task) completed() int64 {
	n := t.rs.Total()
	if t.streaming {
		for j := range t.inflight {
			if j.stream && j.written.Load() > n {
				n = j.written.Load()
			}
		}
	}
	return n
}

// frame 生成对外快照。只放「不能廉价重算」的字段。
func (t *task) frame() TaskFrame {
	f := TaskFrame{
		ID:        t.id,
		Rev:       t.rev,
		State:     t.state,
		Total:     t.total,
		Completed: t.completed(),
		Speed:     t.speed,
		Inflight:  len(t.inflight),
		Path:      t.finalPath,
		Pending:   len(t.pieces),
		Err:       t.errStr,
	}
	if len(t.lanes) > 0 {
		f.Lanes = make([]LaneFrame, 0, len(t.lanes))
		for _, ln := range t.lanes {
			f.Lanes = append(f.Lanes, LaneFrame{
				ID:       ln.id,
				URL:      ln.url,
				Proxy:    ln.proxy,
				State:    ln.state,
				Speed:    ln.speed,
				Inflight: ln.inflight,
				Cap:      ln.cap,
				Done:     ln.done,
			})
		}
	}
	return f
}

// buildPieces 按「已落盘区间」和总长重建待下片列表。
// 续传就是靠这一步把断点接上的，不需要额外的片索引文件。
//
// 片边界会对齐到 align 的整数倍（-alg）：片的**起点**取 align 的倍数，
// 片长随之为 align 的整数倍。文件末尾那片除外——文件本身长度就不是整数倍，
// 往里补零会把文件变大，所以末尾片保持实际长度。
func (t *task) buildPieces() {
	t.pieces = t.pieces[:0]
	align := t.align
	if align <= 0 {
		align = 1
	}
	// 片长本身也要是整数倍，否则第二片起点就不是对齐点了。
	size := t.pieceSize
	if rem := size % align; rem != 0 {
		size += align - rem
	}
	for _, gap := range t.rs.Gaps(t.total) {
		s := gap.Start
		// 起点**向下**取整到对齐点：宁可重下缺口开头那几十字节，也不能发一个
		// 起点不对齐的 Range（上游会直接拒）。重复写相同字节是幂等的。
		if rem := s % align; rem != 0 {
			s -= rem
		}
		for s < gap.End {
			e := s + size
			if e > gap.End {
				e = gap.End
			}
			t.pieces = append(t.pieces, newPiece(s, e))
			s = e
		}
	}
}

// peekPiece 返回第一个「还有通道能下」的片，不摘除。
func (t *task) peekPiece(now time.Time) *piece {
	for _, p := range t.pieces {
		for _, ln := range t.lanes {
			if !ln.usable() {
				continue
			}
			if p.failedCount(ln.id) >= maxAttemptsPerLane {
				continue
			}
			if ln.available(now) {
				return p
			}
		}
	}
	return nil
}

// pickLane 为某一片挑一条通道。
//
// 三轮，优先级从高到低：
//  1. 主动主机 + 仍在粘连额度内（-hpm）——先把手头这台用完再去开新主机；
//  2. 主动主机（-rpx 选中的那几台）；
//  3. 备用主机——只有前面都没得用才启用，用于故障切换。
func (t *task) pickLane(p *piece, now time.Time) *lane {
	if ln := t.pickLanePass(p, now, true, true); ln != nil {
		return ln
	}
	if ln := t.pickLanePass(p, now, true, false); ln != nil {
		return ln
	}
	return t.pickLanePass(p, now, false, false)
}

func (t *task) pickLanePass(p *piece, now time.Time, primaryOnly, stickyOnly bool) *lane {
	var best *lane
	bestScore := -1.0
	for _, ln := range t.lanes {
		if !ln.usable() || !ln.available(now) {
			continue
		}
		if p != nil && p.failedCount(ln.id) >= maxAttemptsPerLane {
			continue
		}
		if primaryOnly && len(t.primary) > 0 && ln.host != nil && !t.primary[ln.host.key] {
			continue
		}
		if stickyOnly && (ln.host == nil || ln.host.inflight >= t.minPerHost || ln.host.stickyOff) {
			continue
		}
		if ln.host != nil && ln.host.inflight >= ln.host.cap {
			continue
		}
		// 单主机上限是全局的：别的任务也在打这个主机时，这里一并算上。
		// 没有这一条，N 个任务打同一台主机就会开到 N×-hpx。
		if ln.host != nil && t.hostFull != nil && t.hostFull(ln.host.key) {
			continue
		}
		limit := ln.cap
		if limit < 1 {
			continue
		}
		if ln.state == LaneHalfOpen && limit > 1 {
			limit = 1 // 半开只放一个探测请求
		}
		if ln.inflight >= limit {
			continue
		}
		// +64KiB 的底噪，避免开局速度全为 0 时总是挑同一条。
		score := (float64(ln.speed) + 64*1024) / float64(ln.inflight+1)
		if score > bestScore {
			bestScore, best = score, ln
		}
	}
	return best
}

func (t *task) removePiece(p *piece) {
	for i, q := range t.pieces {
		if q == p {
			t.pieces = append(t.pieces[:i], t.pieces[i+1:]...)
			return
		}
	}
}

// requeue 把一个片放回待下队列（可能已经收窄过区间）。
func (t *task) requeue(p *piece) {
	if p.end <= p.start {
		return
	}
	// 片起点统一吸附到对齐点：-alg 的存在是为了满足上游"Range 起点必须对齐"，
	// 而 requeue 是回归队列的唯一入口——二分出来的半片、下载中断留下的剩余段
	// （narrow 会从"已写到的位置"起算）都可能落在不对齐的位置。
	//
	// 向下吸附意味着重下开头几十字节；重复写相同字节是幂等的，代价远小于
	// 发一个被上游拒绝的请求。
	if align := t.align; align > 1 {
		if rem := p.start % align; rem != 0 {
			p.start -= rem
			if p.start < 0 {
				p.start = 0
			}
		}
	}
	if p.end <= p.start {
		return
	}
	t.pieces = append(t.pieces, p)
}

// splitCandidate 在「没有待下片、但还有在飞请求」时，
// 挑一个最大的在飞片准备二分，把空闲通道喂给剩下的那一半。
func (t *task) splitCandidate(minPiece int64) *job {
	if len(t.pieces) > 0 {
		return nil
	}
	var best *job
	var bestSize int64
	for j := range t.inflight {
		if j.abort != abortNone || j.split {
			continue
		}
		if j.p.size() < minPiece*2 {
			continue
		}
		if j.p.size() > bestSize {
			bestSize = j.p.size()
			best = j
		}
	}
	return best
}

// resolvePaths 由 spec 推导出最终路径与临时路径。
func resolvePaths(spec TaskSpec) (dir, out, finalPath, tempPath string, err error) {
	dir = spec.Dir
	if dir == "" {
		dir = "."
	}
	out = spec.Out
	if out == "" {
		out = deriveName(spec.URLs[0])
	}
	out = sanitizeRel(out)
	if out == "" {
		return "", "", "", "", fmt.Errorf("%w: cannot derive a file name", ErrBadSpec)
	}

	// -cpy：输出直接换到新文件。相对路径按下载目录解析，
	// 状态文件与索引都跟着新路径走，避免"改了下到哪儿却没改续传位置"。
	if spec.CopyTo != "" {
		// 结尾带分隔符说明给的是目录：Clean 会把它吃掉，所以先判。
		if strings.HasSuffix(spec.CopyTo, "/") || strings.HasSuffix(spec.CopyTo, "\\") {
			return "", "", "", "", fmt.Errorf("%w: -cpy got a directory, not a file: %q", ErrBadSpec, spec.CopyTo)
		}
		p := spec.CopyTo
		if !filepath.IsAbs(p) {
			p = filepath.Join(dir, p)
		}
		finalPath = filepath.Clean(p)
		return dir, out, finalPath, finalPath + ".part", nil
	}

	finalPath = filepath.Join(dir, out)
	return dir, out, finalPath, finalPath + ".part", nil
}

// origPathFor 返回「不加 -cpy 时会写到哪」——也就是 -cpy 模式下的本地源。
func origPathFor(spec TaskSpec) string {
	dir := spec.Dir
	if dir == "" {
		dir = "."
	}
	out := spec.Out
	if out == "" {
		out = deriveName(spec.URLs[0])
	}
	return filepath.Join(dir, sanitizeRel(out))
}
// deriveName 从 URL 末段推导文件名。
func deriveName(raw string) string {
	if u, err := url.Parse(raw); err == nil {
		p := u.Path
		if p == "" || strings.HasSuffix(p, "/") {
			return "download.bin"
		}
		base := p[strings.LastIndexByte(p, '/')+1:]
		if un, err := url.PathUnescape(base); err == nil {
			base = un
		}
		if base != "" {
			return base
		}
	}
	return "download.bin"
}

// sanitizeRel 清洗相对路径，去掉 Windows 非法字符，禁止跳出根目录。
func sanitizeRel(p string) string {
	p = strings.ReplaceAll(p, "\\", "/")
	parts := strings.Split(p, "/")
	var keep []string
	for _, part := range parts {
		part = strings.TrimSpace(strings.Map(func(r rune) rune {
			switch r {
			case '<', '>', ':', '"', '|', '?', '*', 0:
				return '_'
			}
			if r < 0x20 {
				return '_'
			}
			return r
		}, part))
		if part == "" || part == "." || part == ".." {
			continue
		}
		keep = append(keep, part)
	}
	return strings.Join(keep, "/")
}

// openFile 打开（必要时创建）临时文件并预分配到总长。
// resume 为 false 时先把内容清空，避免沿用不匹配的旧残片。
func (t *task) openFile(resume bool) error {
	if err := os.MkdirAll(filepath.Dir(t.tempPath), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(t.tempPath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	if !resume {
		if err := f.Truncate(0); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Truncate(t.total); err != nil {
		f.Close()
		return err
	}
	t.file = f
	return nil
}

// finish 收尾：刷盘、校验、改名。这段在独立 goroutine 里跑，不占调度。
func (t *task) finish() error {
	// 先让写路径把缓冲/映射刷干净，再关文件。
	if t.w != nil {
		if err := t.w.Sync(); err != nil {
			return err
		}
		if err := t.w.Close(); err != nil {
			return err
		}
		t.w = nil
	}
	if t.file != nil {
		err := t.file.Sync()
		cerr := t.file.Close()
		t.file = nil
		if err != nil {
			return err
		}
		if cerr != nil {
			return cerr
		}
	}
	// 硬检查：磁盘上的长度必须正好等于总长。
	//
	// 账本说"全覆盖"不等于文件没问题——写入路径出错、外部截断、或
	// 预分配后没写满，都会留下长度不符的 .part。改名之前直接看磁盘，
	// 宁可报错也不产出一个"大小对、内容错"的文件。
	if t.total > 0 {
		fi, err := os.Stat(t.tempPath)
		if err != nil {
			return err
		}
		if fi.Size() != t.total {
			return fmt.Errorf("%w: %s is %d bytes, expected %d",
				ErrSizeChanged, t.tempPath, fi.Size(), t.total)
		}
	}

	// 校验目标可能是用户给的摘要，也可能是服务端在响应头里给的——
	// t.digest() 已经把两者合并成一个 Digest，这里只判断"有没有"。
	if d := t.digest(); !d.IsZero() {
		if err := VerifyFile(t.tempPath, d); err != nil {
			return err
		}
	}
	if t.inPlace || t.tempPath == t.finalPath {
		return nil // 就地修补：文件本来就在最终位置
	}
	return os.Rename(t.tempPath, t.finalPath)
}

func verifySHA256(path, want string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	got := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(got, want) {
		return fmt.Errorf("%w: want %s, got %s", ErrHashMismatch, want, got)
	}
	return nil
}

// copyLocalBlocks 把本地源里「不该重下」的区间直接搬到输出文件。
//
// 这是 -cpy 的主体：能走硬盘的就不走网络。skip 是要跳过的区间
// （-rty 排除的源写过的部分），它们留给下载。
func (t *task) copyLocalBlocks(skip []Span) error {
	if t.copyFrom == "" || t.file == nil {
		return nil
	}
	src, err := os.Open(t.copyFrom)
	if err != nil {
		return err
	}
	defer src.Close()

	buf := make([]byte, 1<<20)
	for off := int64(0); off < t.total; {
		n := int64(len(buf))
		if off+n > t.total {
			n = t.total - off
		}
		if covered(skip, off, off+n) {
			off += n
			continue
		}
		// 与跳过区间部分重叠时按区间切开，只搬非跳过的那几段。
		cur := off
		end := off + n
		for _, sp := range skip {
			if sp.End <= cur || sp.Start >= end {
				continue
			}
			if sp.Start > cur {
				if err := t.copySpan(src, buf, cur, sp.Start); err != nil {
					return err
				}
			}
			if sp.End > cur {
				cur = sp.End
			}
			if cur >= end {
				break
			}
		}
		if cur < end {
			if err := t.copySpan(src, buf, cur, end); err != nil {
				return err
			}
		}
		off = end
	}
	return nil
}

func (t *task) copySpan(src *os.File, buf []byte, start, end int64) error {
	for off := start; off < end; {
		n := int64(len(buf))
		if off+n > end {
			n = end - off
		}
		if _, err := src.ReadAt(buf[:n], off); err != nil {
			return err
		}
		if _, err := t.w.WriteAt(buf[:n], off); err != nil {
			return err
		}
		t.rs.Add(off, off+n)
		off += n
	}
	return nil
}

func covered(spans []Span, start, end int64) bool {
	for _, sp := range spans {
		if sp.Start <= start && sp.End >= end {
			return true
		}
	}
	return false
}