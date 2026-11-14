package core

import (
	"context"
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
	// chunked 表示对端没有给长度（Transfer-Encoding: chunked）。
	// -seq 模式下这是合法的：边收边写，收完才知道多大。
	chunked bool
	speed   int64 // 探测窗口内的估算吞吐，用作初始权重
	ttfb    time.Duration
	err     error
	fatal   bool
}

// probeLane 读一小段前缀来测速并解析总长，读到的字节丢弃（不落盘）。
//
// noRange=true（-seq）时只发裸 GET、读完响应头就关掉：顺序流不需要
// 测速也不需要 Range，探测的价值只剩「拿一个 Content-Length」，
// 那就用最便宜的 1 个 RTT 拿到。
func probeLane(ctx context.Context, ln *lane, size int64, ua string, noRange bool, hdr http.Header) probeResult {
	res := probeResult{lane: ln}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ln.url, nil)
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
	defer resp.Body.Close()
	res.ttfb = time.Since(start)

	switch resp.StatusCode {
	case http.StatusPartialContent:
		_, _, total, ok := parseContentRange(resp.Header.Get("Content-Range"))
		if !ok {
			res.err = ErrBadRange
			res.fatal = true
			return res
		}
		res.rangeOK = true
		res.total = total
	case http.StatusOK:
		// 服务端忽略了 Range。仍可用，但只能整条流下载，不参与切片。
		res.rangeOK = false
		res.total = resp.ContentLength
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

	// 尽力读一小段来估算吞吐，读不到也不影响结论。
	var got int64
	buf := make([]byte, 32<<10)
	deadline := time.Now().Add(2 * time.Second)
	first := true
	var firstAt time.Duration
	for got < size && time.Now().Before(deadline) {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if first {
				firstAt = time.Since(start)
				first = false
			}
			got += int64(n)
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