package aria2

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gdl/internal/core"
)

// serveBytes 用 ServeContent 提供服务：它自带 Range 支持，
// 正好满足内核发分片请求的需要。
func serveBytes(data []byte) http.Handler {
	mod := time.Now()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "", mod, bytes.NewReader(data))
	})
}

// slowReader 按字节速率拖延，读得越快拖得越久。
// 不加这个，本地回环会在暂停生效前就把任务跑完。
type slowReader struct {
	r    *bytes.Reader
	rate int64
}

func (s *slowReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if n > 0 && s.rate > 0 {
		time.Sleep(time.Duration(int64(n) * int64(time.Second) / s.rate))
	}
	return n, err
}

func (s *slowReader) Seek(off int64, whence int) (int64, error) { return s.r.Seek(off, whence) }

// serveSlow 是同上的限速版本。
func serveSlow(data []byte, rate int64) http.Handler {
	mod := time.Now()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "", mod, &slowReader{r: bytes.NewReader(data), rate: rate})
	})
}

func workDir(t *testing.T) string {
	t.Helper()
	base := filepath.Join("..", "..", ".testtmp")
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatalf("creating test dir failed: %v", err)
	}
	d, err := os.MkdirTemp(base, "aria2")
	if err != nil {
		t.Fatalf("creating test dir failed: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(d) })
	return d
}

// 端到端：通过 aria2 协议加任务、看进度、等完成。
func TestEndToEndWithCore(t *testing.T) {
	data := make([]byte, 1<<20)
	for i := range data {
		data[i] = byte(i * 31)
	}
	srv := httptest.NewServer(serveBytes(data))
	defer srv.Close()

	dir := workDir(t)

	eng := core.New(core.Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    256 << 10,
		MinPieceSize: 64 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 3 * time.Second,
		BlockTimeout: 20 * time.Second,
		Budget:       core.DefaultBudget(),
	})
	eng.Start(context.Background())
	defer eng.Close()

	api := NewServer(NewCoreBackend(eng), "")

	// addUri
	res, errMsg := call(t, api, "aria2.addUri",
		[]string{srv.URL + "/a"}, map[string]string{"dir": dir, "out": "a.bin", "split": "4"})
	if errMsg != "" {
		t.Fatalf("addUri: %s", errMsg)
	}
	var gid string
	if err := json.Unmarshal(res, &gid); err != nil {
		t.Fatalf("could not get gid: %s", res)
	}

	// 轮询 tellStatus 直到 complete
	deadline := time.Now().Add(60 * time.Second)
	var lastState string
	for {
		res, errMsg := call(t, api, "aria2.tellStatus", gid)
		if errMsg != "" {
			t.Fatalf("tellStatus: %s", errMsg)
		}
		var st map[string]any
		if err := json.Unmarshal(res, &st); err != nil {
			t.Fatal(err)
		}
		lastState, _ = st["status"].(string)
		if lastState == "complete" {
			break
		}
		if lastState == "error" {
			t.Fatalf("task failed: %v", st["errorMessage"])
		}
		if time.Now().After(deadline) {
			t.Fatalf("not finished within 60s, last state %q", lastState)
		}
		time.Sleep(50 * time.Millisecond)
	}

	got, err := os.ReadFile(filepath.Join(dir, "a.bin"))
	if err != nil {
		t.Fatalf("reading the file failed: %v", err)
	}
	if len(got) != len(data) {
		t.Fatalf("file length %d, want %d", len(got), len(data))
	}
	for i := range data {
		if got[i] != data[i] {
			t.Fatalf("byte %d differs", i)
		}
	}
}

// 暂停 / 继续 / 删除要能真的作用到内核。
func TestControlThroughRPC(t *testing.T) {
	data := make([]byte, 4<<20)
	for i := range data {
		data[i] = byte(i * 17)
	}
	srv := httptest.NewServer(serveSlow(data, 2<<20)) // 2 MiB/s：给暂停留出窗口
	defer srv.Close()

	dir := workDir(t)
	eng := core.New(core.Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    256 << 10,
		MinPieceSize: 64 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 3 * time.Second,
		BlockTimeout: 20 * time.Second,
		Budget:       core.DefaultBudget(),
	})
	eng.Start(context.Background())
	defer eng.Close()
	api := NewServer(NewCoreBackend(eng), "")

	res, _ := call(t, api, "aria2.addUri", []string{srv.URL + "/b"}, map[string]string{"dir": dir, "out": "b.bin"})
	var gid string
	_ = json.Unmarshal(res, &gid)

	// 让它先跑起来
	time.Sleep(150 * time.Millisecond)
	if _, e := call(t, api, "aria2.pause", gid); e != "" {
		t.Fatalf("pause: %s", e)
	}
	time.Sleep(150 * time.Millisecond)

	res, _ = call(t, api, "aria2.tellStatus", gid)
	var st map[string]any
	_ = json.Unmarshal(res, &st)
	if st["status"] != "paused" {
		t.Fatalf("state after pause should be paused, got %v", st["status"])
	}

	if _, e := call(t, api, "aria2.unpause", gid); e != "" {
		t.Fatalf("unpause: %s", e)
	}
	if _, e := call(t, api, "aria2.remove", gid); e != "" {
		t.Fatalf("remove: %s", e)
	}
}
