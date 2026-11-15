package core

import (
	"context"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

// 一个"假分片"源：回 206、Content-Range 也回请求的区间，
// 但内容永远是文件开头那一截。按片并行下会拼出错文件。
func lyingServer(data []byte) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start, end, ok := parseRangeHeader(r.Header.Get("Range"), int64(len(data)))
		if !ok {
			// 没有 Range：正常整份发
			w.Header().Set("Content-Length", itoa(len(data)))
			_, _ = w.Write(data)
			return
		}
		n := end - start + 1
		// 内容取自文件开头，却声称自己是 [start,end]
		body := data[:n]
		w.Header().Set("Content-Range", "bytes "+itoa(int(start))+"-"+itoa(int(end))+
			"/"+itoa(len(data)))
		w.Header().Set("Content-Length", itoa(int(n)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(body)
	})
}

// 另一个坏法：返回的长度越过总长。
func overlongServer(data []byte) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start, end, ok := parseRangeHeader(r.Header.Get("Range"), int64(len(data)))
		if !ok {
			_, _ = w.Write(data)
			return
		}
		n := end - start + 1
		// 声称的区间合法，但 Content-Length 比区间还大
		w.Header().Set("Content-Range", "bytes "+itoa(int(start))+"-"+itoa(int(end))+
			"/"+itoa(len(data)))
		w.Header().Set("Content-Length", itoa(int(n)+512))
		w.WriteHeader(http.StatusPartialContent)
		body := make([]byte, n+512)
		if int(start) < len(data) {
			copy(body, data[start:])
		}
		_, _ = w.Write(body)
	})
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

// parseRangeHeader 解析 "bytes=a-b"，返回闭区间。
func parseRangeHeader(h string, total int64) (start, end int64, ok bool) {
	if len(h) < 6 || h[:6] != "bytes=" {
		return 0, 0, false
	}
	var a, b int64 = -1, -1
	_, err := fmtSscan(h[6:], &a, &b)
	if err != nil || a < 0 {
		return 0, 0, false
	}
	if b < 0 || b >= total {
		b = total - 1
	}
	return a, b, true
}

func fmtSscan(s string, a, b *int64) (int, error) {
	// 简易 "a-b" 解析，避免引 fmt 的副作用
	i := 0
	for i < len(s) && s[i] != '-' {
		i++
	}
	if i == 0 || i >= len(s) {
		return 0, errBad
	}
	*a = atoi64(s[:i])
	*b = atoi64(s[i+1:])
	return 2, nil
}

var errBad = errorString("bad range")

type errorString string

func (e errorString) Error() string { return string(e) }

func atoi64(s string) int64 {
	var n int64
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return -1
		}
		n = n*10 + int64(s[i]-'0')
	}
	return n
}

// 关键断言：假分片源必须被识别出来并退化成线性下载，
// 最终文件要与真实内容逐字节一致。
func TestLyingRangeFallsBackToLinear(t *testing.T) {
	data := makeData(1<<20, 601)
	binary.LittleEndian.Uint32(data) // 保证 data 有内容

	for _, tc := range []struct {
		name string
		h    http.Handler
	}{
		{"内容不随偏移变", lyingServer(data)},
		{"返回长度越界", overlongServer(data)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(tc.h)
			defer srv.Close()

			dir := workDir(t)
			e := New(Options{
				TickInterval: 20 * time.Millisecond,
				PieceSize:    256 << 10,
				MinPieceSize: 64 << 10,
				ProbeSize:    16 << 10,
				ProbeTimeout: 3 * time.Second,
				BlockTimeout: 20 * time.Second,
				Budget:       DefaultBudget(),
			})
			e.Start(context.Background())
			defer e.Close()

			id, err := e.AddTask(TaskSpec{
				URLs: []string{srv.URL + "/a"}, Dir: dir, Out: "a.bin",
				SHA256: sha256hex(data),
			})
			if err != nil {
				t.Fatalf("AddTask: %v", err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			if err := e.Wait(ctx, id); err != nil {
				t.Fatalf("任务应靠线性下载完成，实际失败: %v", err)
			}
			assertFile(t, filepath.Join(dir, "a.bin"), data)
		})
	}
}
