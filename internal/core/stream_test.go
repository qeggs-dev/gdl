package core

import (
	"context"
	"sync/atomic"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// chunkedServer 不设 Content-Length，靠 Flush 逼出 chunked 编码。
// 这正是 -seq 以前直接报错「需要已知总长」的那种响应。
func atomicAdd(p *int32) { atomic.AddInt32(p, 1) }

func atomicLoad(p *int32) int32 { return atomic.LoadInt32(p) }

func chunkedServer(data []byte, ranges *int32) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" && ranges != nil {
			atomicAdd(ranges)
		}
		fl, _ := w.(http.Flusher)
		const chunk = 32 << 10
		for i := 0; i < len(data); i += chunk {
			end := i + chunk
			if end > len(data) {
				end = len(data)
			}
			if _, err := w.Write(data[i:end]); err != nil {
				return
			}
			if fl != nil {
				fl.Flush()
			}
		}
	})
}

// -seq 遇到没有 Content-Length 的响应：边收边写，收完把实际字节数当总长。
func TestSeqStreamsChunkedResponse(t *testing.T) {
	data := makeData(1<<20, 301)

	srv := httptest.NewServer(chunkedServer(data, nil))
	defer srv.Close()

	dir := workDir(t)
	b := DefaultBudget()
	b.Seq = true

	e := New(Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    256 << 10,
		MinPieceSize: 64 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 3 * time.Second,
		BlockTimeout: 20 * time.Second,
		Budget:       b,
	})
	e.Start(context.Background())
	defer e.Close()

	id, err := e.AddTask(TaskSpec{
		URLs: []string{srv.URL + "/c"}, Dir: dir, Out: "c.bin", SHA256: sha256hex(data),
	})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := e.Wait(ctx, id); err != nil {
		t.Fatalf("wait failed: %v", err)
	}

	// 文件内容必须逐字节一致。
	assertFile(t, filepath.Join(dir, "c.bin"), data)

	// 收完之后总长必须等于实际字节数（之前一直是 0，表示未知）。
	fr, ok := e.frameOf(id)
	if !ok {
		t.Fatal("could not get a snapshot")
	}
	if fr.Total != int64(len(data)) {
		t.Fatalf("total after completion should be %d, got %d", len(data), fr.Total)
	}
	if fr.State != StateComplete {
		t.Fatalf("state should be complete, got %v", fr.State)
	}
}

// -seq 不该发 Range 请求——即使响应是 chunked。
func TestSeqChunkedSendsNoRange(t *testing.T) {
	data := makeData(256<<10, 302)
	var ranges int32

	srv := httptest.NewServer(chunkedServer(data, &ranges))
	defer srv.Close()

	dir := workDir(t)
	b := DefaultBudget()
	b.Seq = true
	e := New(Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    256 << 10,
		MinPieceSize: 64 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 3 * time.Second,
		BlockTimeout: 20 * time.Second,
		Budget:       b,
		StateDir:     "",
	})
	e.Start(context.Background())
	defer e.Close()

	id, err := e.AddTask(TaskSpec{URLs: []string{srv.URL + "/c"}, Dir: dir, Out: "d.bin", SHA256: sha256hex(data)})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := e.Wait(ctx, id); err != nil {
		t.Fatalf("wait failed: %v", err)
	}
	if n := atomicLoad(&ranges); n != 0 {
		t.Fatalf("-seq must not send Range requests, sent %d", n)
	}
	// -seq 也不该写续传状态。
	entries, _ := os.ReadDir(dir)
	for _, en := range entries {
		if filepath.Ext(en.Name()) == ".json" {
			t.Fatalf("-seq must not write resume state, found %s", en.Name())
		}
	}
}
