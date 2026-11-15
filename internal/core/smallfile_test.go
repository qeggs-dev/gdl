package core

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"
)

// 小文件走 -sft 时，到底发几个请求？
//
// 这个用例目前是**测量**而不是断言理想值：它把真实请求数打出来，
// 用来判断"单请求直下"离目标还差多少。流交接做完之后，这里应当
// 收紧成 count == 1。
func TestSmallFileRequestCount(t *testing.T) {
	data := makeData(64<<10, 77)

	for _, tc := range []struct {
		name  string
		small int64
	}{
		{"sft=256K（小文件直下）", 256 << 10},
		{"sft=0（关闭，走常规路径）", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tf := &testFile{data: data, chunk: 32 << 10}
			srv := httptest.NewServer(tf)
			defer srv.Close()

			dir := workDir(t)
			opts := DefaultOptions()
			opts.TickInterval = 20 * time.Millisecond
			opts.SmallFile = tc.small

			e := New(opts)
			e.Start(context.Background())
			defer e.Close()

			id, err := e.AddTask(TaskSpec{URLs: []string{srv.URL + "/s"}, Dir: dir, Out: "s.bin"})
			if err != nil {
				t.Fatalf("AddTask: %v", err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := e.Wait(ctx, id); err != nil {
				t.Fatalf("下载失败: %v", err)
			}
			assertFile(t, dir+"/s.bin", data)

			tf.mu.Lock()
			reqs, rangeReqs := tf.reqs, tf.rangeReqs
			tf.mu.Unlock()
			t.Logf("请求数=%d（其中带 Range 的 %d 个）", reqs, rangeReqs)
			// 文件比探测窗口小 → 探针一次就读完，不该再有第二个请求。
			if reqs != 1 {
				t.Errorf("应当只有一个请求（探针即下载），实际 %d 个", reqs)
			}
		})
	}
}
