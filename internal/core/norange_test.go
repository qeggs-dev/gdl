package core

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// 服务端无视 Range（回 200 整份正文）：探针那条连接应当直接续读，
// 全程只有一个请求。
func TestNoRangeServerSingleRequest(t *testing.T) {
	data := makeData(2<<20, 21) // 2 MiB，远大于探测窗口
	// 显式给 Content-Length 的 200：这才是"支持长度但不支持 Range"的常见形态。
	// 不带长度会走 chunked，那是另一条流式路径。
	var reqs int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&reqs, 1)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	}))
	defer srv.Close()

	dir := workDir(t)
	opts := DefaultOptions()
	opts.TickInterval = 20 * time.Millisecond

	e := New(opts)
	e.Start(context.Background())
	defer e.Close()

	id, err := e.AddTask(TaskSpec{URLs: []string{srv.URL + "/n"}, Dir: dir, Out: "n.bin"})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := e.Wait(ctx, id); err != nil {
		t.Fatalf("下载失败: %v", err)
	}
	assertFile(t, dir+"/n.bin", data)

	if n := atomic.LoadInt64(&reqs); n != 1 {
		t.Errorf("无视 Range 的服务端应当只用一个请求，实际 %d 个", n)
	}
}
