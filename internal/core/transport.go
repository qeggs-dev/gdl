package core

import (
	"bytes"
	"context"
	"math/rand"
	"sync/atomic"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// probeResult 是一次探测的结论。
//
// 探测不用 HEAD：很多 CDN / 对象存储会拒绝 HEAD 或干脆不返回 Content-Length，
// 而 GET + Range 走的正是之后真正要走的路径，顺带把「是否支持 Range」也验了。
type probeResult struct {
	lane    *lane
	total   int64
	rangeOK bool
	// lying 表示对端回 206 也给了 Content-Range，但内容不随偏移变
	// （两段不同偏移取到的字节完全相同）。这种源只能线性读。
	lying bool
	// chunked 表示对端没有给长度（Transfer-Encoding: chunked）。
	// -seq 模式下这是合法的：边收边写，收完才知道多大。
	chunked bool
	speed   int64 // 探测窗口内的估算吞吐，用作初始权重
	ttfb    time.Duration
	err     error
	fatal   bool

	// 流交接用：判定"不能按片取"时把这条连接留着，交给调度器当顺序流用，
	// 省掉重新发请求的那一个 RTT。只有 wantHandoff=true 的调用方会拿到它。
	body   io.ReadCloser
	prefix []byte // 探针已经读掉的开头字节，交给 job 先写进文件
	// digest/hasDigest：服务端在响应头里给出的摘要（Content-Digest /
	// Repr-Digest / Digest）。用户没给摘要时用它兜底校验。
	digest    Digest
	hasDigest bool
	// complete 表示探针这一次就把整份文件读完了（文件比探测窗口还小），
	// 连续读都不用，直接落盘即可。
	complete bool
}

// handoff 表示这条探测结果带来了现成数据：要么一条可续读的连接，
// 要么整份文件本身（complete）。
func (r probeResult) handoff() bool { return r.body != nil || r.complete }

// probeLane 读一小段前缀来测速并解析总长，读到的字节丢弃（不落盘）。
//
// noRange=true（-seq）时只发裸 GET、读完响应头就关掉：顺序流不需要
// 测速也不需要 Range，探测的价值只剩「拿一个 Content-Length」，
// 那就用最便宜的 1 个 RTT 拿到。
func probeLane(ctx context.Context, ln *lane, size int64, ua string, noRange bool, hdr http.Header, wantHandoff bool) probeResult {
	res := probeResult{lane: ln}

	// 交接出去的那条连接**不能**挂在探测的超时 context 上：探测一结束
	// 调用方就会 cancel，body 随即失效，交接等于白做（表现为"又发了一次请求"）。
	// 所以要交接时用 WithoutCancel，终止靠 body.Close() 与引擎关闭。
	reqCtx := ctx
	if wantHandoff {
		reqCtx = context.WithoutCancel(ctx)
	}
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, ln.url, nil)
	if err != nil {
		res.err = err
		res.fatal = true
		return res
	}
	if !noRange {
		req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", size-1))
	}
	req.Header.Set("Accept-Encoding", "identity")
	if ua != "" {
		req.Header.Set("User-Agent", ua)
	}
	applyHeaders(req, hdr)

	start := time.Now()
	resp, err := ln.cli.Do(req)
	if err != nil {
		res.err = err
		res.fatal = transportFatal(err)
		return res
	}
	keepBody := false
	// 只有 200 的正文是"整份文件"，才能交接给顺序流；
	// 206 的正文只有请求的那一小段，续读没有意义。
	wholeBody := false
	defer func() {
		if !keepBody {
			resp.Body.Close()
		}
	}()
	res.ttfb = time.Since(start)
	if d, ok := digestFromHeader(resp.Header); ok {
		res.digest, res.hasDigest = d, true
	}

	switch resp.StatusCode {
	case http.StatusPartialContent:
		cs, ce, total, ok := parseContentRange(resp.Header.Get("Content-Range"))
		if !ok {
			res.err = ErrBadRange
			res.fatal = true
			return res
		}
		res.rangeOK = true
		res.total = total
		// 区间越界：要的是文件内的一段，返回的却越过了总长（或长度比区间还多）。
		// 这种源同样不能按片并行——在比较内容之前就判掉。
		if ce < cs || (total > 0 && ce >= total) ||
			(resp.ContentLength > 0 && resp.ContentLength > ce-cs+1) {
			res.rangeOK = false
			res.lying = true
			return res
		}
	case http.StatusOK:
		// 服务端忽略了 Range。仍可用，但只能整条流下载，不参与切片。
		res.rangeOK = false
		res.total = resp.ContentLength
		// 有些源在 200 上照样带 Content-Range：总长以它为准（Content-Length
		// 可能被压缩或分块改写）。这同样是"能不能按片取"的判定依据。
		if _, _, crTotal, ok := parseContentRange(resp.Header.Get("Content-Range")); ok && crTotal > 0 {
			res.total = crTotal
		}
		wholeBody = true
	default:
		res.err = fmt.Errorf("HTTP %d", resp.StatusCode)
		res.fatal = fatalStatus(resp.StatusCode)
		return res
	}

	// -seq：拿到长度就够，不再读正文（关掉连接即可）。
	if noRange {
		if res.total <= 0 {
			// 没有 Content-Length：不是错误。-seq 本来就是顺序流，
			// 边收边写、收完才知道多大，交给流式模式处理。
			res.chunked = true
			res.total = 0
		}
		return res
	}

	// 尽力读一小段来估算吞吐；顺便把这几万字节留着做"假分片"检测。
	var got int64
	buf := make([]byte, 32<<10)
	deadline := time.Now().Add(2 * time.Second)
	first := true
	var firstAt time.Duration
	sample := make([]byte, 0, size)
	for got < size && time.Now().Before(deadline) {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if first {
				firstAt = time.Since(start)
				first = false
			}
			got += int64(n)
			// 必须把**读到的全部**字节收进样本：Read 可能一次多读几十 KB，
			// 只留到 size 为止的话，多出来的那部分既没进样本也没进文件，
			// 交接后整段就少了一截（表现为 unexpected EOF）。
			sample = append(sample, buf[:n]...)
		}
		if rerr != nil {
			break
		}
	}
	if got > 0 {
		elapsed := time.Since(start) - firstAt
		if elapsed <= 0 {
			elapsed = time.Millisecond
		}
		res.speed = int64(float64(got) / elapsed.Seconds())
	}
	if res.total <= 0 && resp.ContentLength > 0 {
		res.total = resp.ContentLength
	}

	// 假分片检测：换一个偏移再要一次同样多的字节，比对内容。
	//
	// 只看状态码是不够的——有些镜像会老老实实回 206、Content-Range 也照抄请求的区间，
	// 但**内容永远是文件开头那一截**。这种源按片并行下会拼出一个错文件，
	// 而且直到最后的 SHA256 才暴露。两段内容完全相同 → 判定它没有真正按区间给数据，
	// 退化成单流线性下载（线性读从 0 连续读，仍然是正确的）。
	//
	// 代价是每次探测多一个 RTT；误判风险是"文件里恰好有两段完全相同的字节"，
	// 那种情况下退化成线性只是慢了，结果仍然正确。
	if res.rangeOK && res.total > size*2 && len(sample) == int(size) {
		// 第二条探针取**随机位置**：固定取中点会被"只对中点特判"的源骗过，
		// 也让"文件里恰好有两段相同字节"的巧合更难命中。
		// 区间留出首尾各一个 size，保证落在文件内。
		off := size
		if span := res.total - 2*size; span > 0 {
			off = size + rand.Int63n(span)
		}
		pr, err := fetchPeek(ctx, ln, off, off+size, ua, hdr)
		switch {
		case err != nil:
			// 第一个请求通了、第二个没通：说明它只能从 0 老实吐数据，
			// 按片取不可靠，同样退化成线性下载。
			res.rangeOK = false
			res.lying = true
		case int64(len(pr)) == size && bytes.Equal(sample, pr):
			res.rangeOK = false
			res.lying = true
		}
	}
	// 文件比探测窗口还小：样本本身就是整份文件，一个请求都不用再发。
	if res.rangeOK && res.total > 0 && int64(len(sample)) >= res.total {
		res.complete = true
		res.prefix = sample[:res.total]
	}
	if wantHandoff && wholeBody && res.total > 0 && len(sample) > 0 {
		res.body = resp.Body
		// 把这条连接连同已读的开头字节交出去：调用方接着读到 EOF 即可，
		// 不用再发一个请求。

		res.prefix = sample
		keepBody = true
	}
	return res
}

// pieceResult 是一次片传输的结论。
type pieceResult struct {
	written int64 // 实际写进文件的字节（可能小于请求长度）
	err     error
	fatal   bool
	total   int64 // 服务端声明的总长，用于发现文件变长/变短
	status  int   // HTTP 状态码（0 表示没拿到响应）
}

// fetchPiece 下载 [start,end) 并直接 WriteAt 到文件对应偏移。
//
// 关键点：
//   - 每个 206 都要校验 Content-Range 的起点，服务端静默返回错位区间时立刻判死；
//   - 写入按实际成功字节计，中途被打断也不会污染账本（调用方只把 written 计入已完成）；
//   - 长度变化（total 与 expectTotal 不符）按致命错误处理，避免拼出半个新版本。
func fetchPiece(ctx context.Context, ln *lane, w writer, start, end, expectTotal int64, noRange bool, ua string, obs *writeStats, hdr http.Header) pieceResult {
	var res pieceResult
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ln.url, nil)
	if err != nil {
		res.err, res.fatal = err, true
		return res
	}
	size := end - start
	if !noRange {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end-1))
	}
	req.Header.Set("Accept-Encoding", "identity")
	if ua != "" {
		req.Header.Set("User-Agent", ua)
	}
	applyHeaders(req, hdr)

	resp, err := ln.cli.Do(req)
	if err != nil {
		res.err, res.fatal = err, transportFatal(err)
		return res
	}
	defer resp.Body.Close()
	res.status = resp.StatusCode

	switch resp.StatusCode {
	case http.StatusPartialContent:
		cs, _, total, ok := parseContentRange(resp.Header.Get("Content-Range"))
		if !ok {
			res.err, res.fatal = ErrBadRange, true
			return res
		}
		if cs != start {
			res.err = fmt.Errorf("%w: requested offset %d, got offset %d", ErrBadRange, start, cs)
			res.fatal = true
			return res
		}
		res.total = total
		if expectTotal > 0 && total > 0 && total != expectTotal {
			res.err, res.fatal = ErrSizeChanged, true
			return res
		}
	case http.StatusOK:
		if !noRange {
			// 服务端忽略了 Range：这条通道不能参与切片。
			res.err, res.fatal = ErrNoRange, true
			return res
		}
		res.total = resp.ContentLength
		if expectTotal > 0 && res.total > 0 && res.total != expectTotal {
			res.err, res.fatal = ErrSizeChanged, true
			return res
		}
	default:
		res.err = fmt.Errorf("HTTP %d", resp.StatusCode)
		res.fatal = fatalStatus(resp.StatusCode)
		return res
	}

	aw := &atWriter{w: w, off: start, obs: obs}
	buf := make([]byte, 256<<10) // 大块顺序写：磁盘瓶颈时比小碎块友好得多
	n, cerr := io.CopyBuffer(aw, io.LimitReader(resp.Body, size), buf)
	res.written = n
	if cerr != nil {
		res.err = cerr
		res.fatal = transportFatal(cerr)
		return res
	}
	if n < size {
		res.err = io.ErrUnexpectedEOF
	}
	return res
}

// writeStats 记录写入时延分布，用来判断磁盘是否成为瓶颈。
//
// 页缓存会让前一段写入快到不像话，直到脏页逼近水位才开始抖动，
// 所以看的是「长窗口的 p95 + 是否出现长尾」，不是瞬时值。
type writeStats struct {
	mu      sync.Mutex
	buckets [24]uint64 // 按 2^k 微秒分桶
	n       uint64
	bytes   int64
}

func (s *writeStats) observe(d time.Duration, n int) {
	if s == nil {
		return
	}
	us := d.Microseconds()
	if us < 0 {
		us = 0
	}
	b := 0
	for us > 1 && b < len(s.buckets)-1 {
		us >>= 1
		b++
	}
	s.mu.Lock()
	s.buckets[b]++
	s.n++
	s.bytes += int64(n)
	s.mu.Unlock()
}

// p95 返回本窗口写入时延的 95 分位。
func (s *writeStats) p95() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.n == 0 {
		return 0
	}
	target := s.n * 95 / 100
	if target == 0 {
		target = 1
	}
	var cum uint64
	for b, c := range s.buckets {
		cum += c
		if cum >= target {
			return time.Duration(uint64(1)<<uint(b)) * time.Microsecond
		}
	}
	return 0
}

func (s *writeStats) sampleCount() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.n
}

func (s *writeStats) reset() {
	s.mu.Lock()
	s.buckets = [24]uint64{}
	s.n = 0
	s.bytes = 0
	s.mu.Unlock()
}

// atWriter 把顺序读到的字节写到文件的指定偏移，配合 io.CopyBuffer 使用。
type atWriter struct {
	w   writer
	off int64
	obs *writeStats
	// cnt 非空时累加已写字节：流式模式下总长未知，进度只能靠它。
	cnt *atomic.Int64
}

func (w *atWriter) Write(p []byte) (int, error) {
	start := time.Now()
	n, err := w.w.WriteAt(p, w.off)
	w.off += int64(n)
	w.obs.observe(time.Since(start), n)
	if w.cnt != nil && n > 0 {
		w.cnt.Add(int64(n))
	}
	return n, err
}

// fetchPeek 只取一段字节到内存，不落盘。抽样校验用。
func fetchPeek(ctx context.Context, ln *lane, start, end int64, ua string, hdr http.Header) ([]byte, error) {
	if end <= start {
		return nil, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ln.url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end-1))
	req.Header.Set("Accept-Encoding", "identity")
	if ua != "" {
		req.Header.Set("User-Agent", ua)
	}
	applyHeaders(req, hdr)

	resp, err := ln.cli.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		return nil, fmt.Errorf("gdl: sample verification got HTTP %d", resp.StatusCode)
	}
	cs, _, total, ok := parseContentRange(resp.Header.Get("Content-Range"))
	if !ok || cs != start {
		return nil, ErrBadRange
	}
	_ = total
	buf := make([]byte, end-start)
	if _, err := io.ReadFull(resp.Body, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// parseContentRange 解析 "bytes 0-1023/123456"。total 为 "/*" 时返回 0。
func parseContentRange(s string) (start, end, total int64, ok bool) {
	s = strings.TrimSpace(s)
	if !strings.HasPrefix(s, "bytes") {
		return 0, 0, 0, false
	}
	s = strings.TrimSpace(strings.TrimPrefix(s, "bytes"))
	dash := strings.IndexByte(s, '-')
	if dash <= 0 {
		return 0, 0, 0, false
	}
	v, err := strconv.ParseInt(strings.TrimSpace(s[:dash]), 10, 64)
	if err != nil {
		return 0, 0, 0, false
	}
	start = v

	rest := s[dash+1:]
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 {
		return 0, 0, 0, false
	}
	v, err = strconv.ParseInt(strings.TrimSpace(rest[:slash]), 10, 64)
	if err != nil {
		return 0, 0, 0, false
	}
	end = v

	t := strings.TrimSpace(rest[slash+1:])
	if t != "*" {
		v, err = strconv.ParseInt(t, 10, 64)
		if err != nil {
			return 0, 0, 0, false
		}
		total = v
	}
	return start, end, total, true
}

// fetchStream 是「长度未知」的顺序流：不带 Range，从 0 一路读到 EOF。
//
// 与 fetchPiece 的区别是它不预设终点：收到多少写多少，最后由调用方把
// 实际字节数当作总长。写入仍是顺序的，所以 atWriter 的 off 会自然推进。
func fetchStream(ctx context.Context, ln *lane, w writer, ua string, obs *writeStats, hdr http.Header, cnt *atomic.Int64) pieceResult {
	res := pieceResult{}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ln.url, nil)
	if err != nil {
		res.err, res.fatal = err, true
		return res
	}
	req.Header.Set("Accept-Encoding", "identity")
	if ua != "" {
		req.Header.Set("User-Agent", ua)
	}
	applyHeaders(req, hdr)

	resp, err := ln.cli.Do(req)
	if err != nil {
		res.err, res.fatal = err, transportFatal(err)
		return res
	}
	defer resp.Body.Close()
	res.status = resp.StatusCode

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		res.err = fmt.Errorf("HTTP %d", resp.StatusCode)
		res.fatal = fatalStatus(resp.StatusCode)
		return res
	}

	aw := &atWriter{w: w, obs: obs, cnt: cnt}
	buf := make([]byte, 256<<10)
	n, cerr := io.CopyBuffer(aw, resp.Body, buf)
	res.written = n
	if cerr != nil {
		// 断流：已写的字节已经落盘，调用方决定是重来还是失败。
		res.err = cerr
		res.fatal = transportFatal(cerr)
	}
	return res
}