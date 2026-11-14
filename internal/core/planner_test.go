package core

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func newBudgetHarness(t *testing.T, b Budget) *harness {
	t.Helper()
	dir := workDir(t)
	opts := Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    256 << 10,
		MinPieceSize: 64 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 3 * time.Second,
		BlockTimeout: 5 * time.Second,
		StateDir:     dir,
		Budget:       b,
	}
	e := New(opts)
	e.Start(context.Background())
	t.Cleanup(e.Close)
	return &harness{t: t, eng: e, dir: dir}
}

// -seq：不发 Range、不写续传状态。
func TestSeqNoRangeNoResume(t *testing.T) {
	data := makeData(2<<20, 51)
	tf := &testFile{data: data}
	srv := httptest.NewServer(tf)
	defer srv.Close()

	b := DefaultBudget()
	b.MaxConns = 8
	b.Seq = true
	h := newBudgetHarness(t, b)

	id := h.add(TaskSpec{
		URLs:   []string{srv.URL + "/s.bin"},
		Dir:    h.dir,
		Out:    "s.bin",
		SHA256: sha256hex(data),
	})
	mustWait(t, h, id)
	assertFile(t, filepath.Join(h.dir, "s.bin"), data)

	if n := tf.rangeRequestCount(); n != 0 {
		t.Fatalf("-seq must not send Range requests, sent %d", n)
	}
	if raw, err := os.ReadFile(filepath.Join(h.dir, stateFileName)); err == nil {
		if strings.Contains(string(raw), "\"total\"") {
			t.Fatalf("-seq must not write resume state, file content: %s", raw)
		}
	}
}

// -seq 出错时整份重下，而不是接着断点写。
func TestSeqRestartsFromZero(t *testing.T) {
	data := makeData(2<<20, 52)
	tf := &testFile{data: data, truncateFirst: 512 << 10} // 首个响应只给 512KiB 就断
	srv := httptest.NewServer(tf)
	defer srv.Close()

	b := DefaultBudget()
	b.MaxConns = 8
	b.Seq = true
	h := newBudgetHarness(t, b)

	id := h.add(TaskSpec{
		URLs:   []string{srv.URL + "/r.bin"},
		Dir:    h.dir,
		Out:    "r.bin",
		SHA256: sha256hex(data),
	})
	mustWait(t, h, id)
	assertFile(t, filepath.Join(h.dir, "r.bin"), data)

	if n := tf.requestCount(); n < 2 {
		t.Fatalf("it should refetch after the stream broke, only %d requests were sent", n)
	}
}

// --faddr：没有源支持 Range 时必须失败，而不是退化成单流。
func TestForceAddrRejects(t *testing.T) {
	data := makeData(1<<20, 53)
	tf := &testFile{data: data, noRange: true}
	srv := httptest.NewServer(tf)
	defer srv.Close()

	b := DefaultBudget()
	b.MaxConns = 4
	b.ForceAddr = true
	h := newBudgetHarness(t, b)

	id := h.add(TaskSpec{
		URLs: []string{srv.URL + "/n.bin"},
		Dir:  h.dir,
		Out:  "n.bin",
	})
	err := h.wait(id)
	if err == nil || !strings.Contains(err.Error(), "addressable") {
		t.Fatalf("want the addressability check to fail, got %v", err)
	}
}

// -hpx：同一主机上的在飞请求数不得超过上限。
func TestHostCapEnforced(t *testing.T) {
	data := makeData(8<<20, 54)
	tf := &testFile{data: data, chunk: 64 << 10, chunkDelay: time.Millisecond}
	srv := httptest.NewServer(tf)
	defer srv.Close()

	b := DefaultBudget()
	b.MaxConns = 8
	b.MaxPerHost = 2
	b.MultiHost = true
	b.MaxHostsPerRes = 4
	h := newBudgetHarness(t, b)

	// 四条 URL 指向同一个 host，它们只是同一条出口主机上的不同路径。
	id := h.add(TaskSpec{
		URLs: []string{
			srv.URL + "/a", srv.URL + "/b", srv.URL + "/c", srv.URL + "/d",
		},
		Dir:    h.dir,
		Out:    "h.bin",
		SHA256: sha256hex(data),
	})

	// 采样引擎自己的账：每条通道的在飞数之和就是这台主机的真实并发。
	stop := make(chan struct{})
	maxSeen := make(chan int, 1)
	go func() {
		peak := 0
		for {
			select {
			case <-stop:
				maxSeen <- peak
				return
			default:
			}
			if fr, ok := h.eng.frameOf(id); ok {
				n := 0
				for _, lf := range fr.Lanes {
					n += lf.Inflight
				}
				if n > peak {
					peak = n
				}
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()

	mustWait(t, h, id)
	close(stop)
	peak := <-maxSeen
	assertFile(t, filepath.Join(h.dir, "h.bin"), data)

	if peak > 2 {
		t.Fatalf("per-host in-flight peak %d, exceeds -hpx=2", peak)
	}

	// 服务端的计数只作旁证：请求被取消后 handler 返回前仍算"在飞"，
	// 它会比引擎多看到一两个，所以这里只记录、不做断言。
	t.Logf("server concurrency peak %d (engine-side peak %d, limit 2)", tf.maxConcurrentBig(), peak)
}

// -vf：没给 hash 必须拒绝入队。
func TestVerifyRequiresHash(t *testing.T) {
	b := DefaultBudget()
	b.Verify = true
	h := newBudgetHarness(t, b)

	_, err := h.eng.AddTask(TaskSpec{
		URLs: []string{"http://127.0.0.1:1/x"},
		Dir:  h.dir,
		Out:  "x.bin",
	})
	if err == nil || !strings.Contains(err.Error(), "-vf") {
		t.Fatalf("want -vf to fail, got %v", err)
	}
}

// 动态模式：多任务同时下载能正常收尾（含磁盘采样与分配表重算）。
func TestDynamicPlannerCompletes(t *testing.T) {	dataA := makeData(3<<20, 55)
	dataB := makeData(1<<20, 56)
	tfA := &testFile{data: dataA, chunk: 64 << 10, chunkDelay: time.Millisecond}
	tfB := &testFile{data: dataB, chunk: 64 << 10, chunkDelay: time.Millisecond}
	srvA := httptest.NewServer(tfA)
	defer srvA.Close()
	srvB := httptest.NewServer(tfB)
	defer srvB.Close()

	b := DefaultBudget()
	b.MaxConns = 4
	b.MaxPerHost = 2
	b.MultiHost = true
	b.MaxHostsPerRes = 2
	b.Planner = PlannerDynamic
	h := newBudgetHarness(t, b)

	big := h.add(TaskSpec{
		URLs: []string{srvA.URL + "/a"}, Dir: h.dir, Out: "a.bin", SHA256: sha256hex(dataA),
	})
	small := h.add(TaskSpec{
		URLs: []string{srvB.URL + "/b"}, Dir: h.dir, Out: "b.bin", SHA256: sha256hex(dataB),
	})
	mustWait(t, h, big)
	mustWait(t, h, small)

	assertFile(t, filepath.Join(h.dir, "a.bin"), dataA)
	assertFile(t, filepath.Join(h.dir, "b.bin"), dataB)
}
