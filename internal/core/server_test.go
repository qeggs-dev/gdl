package core

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// testFile 是一个可控的下载源：支持 Range、可注入各种故障。
type testFile struct {
	data []byte

	noRange       bool          // 忽略 Range，永远返回 200 整文件
	failStatus    int           // 非 0 时所有请求都返回该状态码
	failAfter     int64         // 单次响应写出这么多字节后断开
	failAfterTotal int64        // 累计服务这么多字节之后开始返回 500
	truncateFirst int64         // 仅第一次响应：写出这么多字节后断开
	corruptStart  int64         // 把 [corruptStart, corruptEnd) 内的字节翻转，模拟坏镜像
	corruptEnd    int64
	chunk         int           // 每次写多少字节
	chunkDelay    time.Duration // 每次写之间等多久

	mu             sync.Mutex
	reqs           int
	rangeReqs      int   // 带 Range 头的请求数
	served         int64
	firstTruncated bool
	cur            int // 当前在飞的大块请求
	maxCur         int // 峰值
}

func (f *testFile) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.reqs++
	served := f.served
	rg := r.Header.Get("Range")
	if rg != "" {
		f.rangeReqs++
	}
	truncateNow := int64(0)
	if f.truncateFirst > 0 && !f.firstTruncated {
		f.firstTruncated = true
		truncateNow = f.truncateFirst
	}
	f.mu.Unlock()

	// 只有「块足够大」的请求才计入并发峰值，避开探测期的小请求。
	big := false
	if rg != "" {
		if s, e, ok := parseTestRange(rg, int64(len(f.data))); ok && e-s > 64<<10 {
			big = true
		}
	}
	if big {
		f.mu.Lock()
		f.cur++
		if f.cur > f.maxCur {
			f.maxCur = f.cur
		}
		f.mu.Unlock()
		defer func() {
			f.mu.Lock()
			f.cur--
			f.mu.Unlock()
		}()
	}

	if f.failStatus != 0 {
		w.WriteHeader(f.failStatus)
		return
	}
	if f.failAfterTotal > 0 && served >= f.failAfterTotal {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	total := int64(len(f.data))
	start, end := int64(0), total
	partial := false
	if rg := r.Header.Get("Range"); rg != "" && !f.noRange {
		s, e, ok := parseTestRange(rg, total)
		if !ok {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		start, end, partial = s, e, true
	}

	n := end - start
	h := w.Header()
	h.Set("Content-Length", strconv.FormatInt(n, 10))
	h.Set("Accept-Ranges", "bytes")
	if partial {
		h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end-1, total))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.WriteHeader(http.StatusOK)
	}

	body := f.data[start:end]
	chunk := f.chunk
	if chunk <= 0 {
		chunk = 32 << 10
	}
	limit := f.failAfter
	if truncateNow > 0 && (limit == 0 || truncateNow < limit) {
		limit = truncateNow
	}
	var written int64
	for written < int64(len(body)) {
		m := int64(chunk)
		if m > int64(len(body))-written {
			m = int64(len(body)) - written
		}
		// 单次响应写到一半断流
		if limit > 0 && written+m > limit {
			rem := limit - written
			if rem > 0 {
				_, _ = w.Write(body[written : written+rem])
			}
			return // 少写 Content-Length 声明的字节，Go 会直接断开连接
		}
		outb := body[written : written+m]
		if f.corruptEnd > f.corruptStart {
			abs := start + written
			if abs < f.corruptEnd && abs+int64(m) > f.corruptStart {
				tmp := make([]byte, m)
				copy(tmp, outb)
				for i := range tmp {
					if a := abs + int64(i); a >= f.corruptStart && a < f.corruptEnd {
						tmp[i] ^= 0xFF
					}
				}
				outb = tmp
			}
		}
		if _, err := w.Write(outb); err != nil {
			return
		}
		written += m
		f.mu.Lock()
		f.served += m
		f.mu.Unlock()
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		if f.chunkDelay > 0 {
			time.Sleep(f.chunkDelay)
		}
	}
}

func (f *testFile) requestCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reqs
}

func (f *testFile) servedBytes() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.served
}

func (f *testFile) rangeRequestCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rangeReqs
}

func (f *testFile) maxConcurrentBig() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxCur
}

// parseTestRange 解析 "bytes=start-end"。
func parseTestRange(s string, total int64) (int64, int64, bool) {
	s = strings.TrimSpace(s)
	if !strings.HasPrefix(s, "bytes=") {
		return 0, 0, false
	}
	s = strings.TrimPrefix(s, "bytes=")
	dash := strings.IndexByte(s, '-')
	if dash < 0 {
		return 0, 0, false
	}
	start, err := strconv.ParseInt(strings.TrimSpace(s[:dash]), 10, 64)
	if err != nil || start < 0 || start >= total {
		return 0, 0, false
	}
	end := total - 1
	if rest := strings.TrimSpace(s[dash+1:]); rest != "" {
		v, err := strconv.ParseInt(rest, 10, 64)
		if err != nil || v < start {
			return 0, 0, false
		}
		end = v
	}
	if end >= total {
		end = total - 1
	}
	return start, end + 1, true // 返回左闭右开
}
