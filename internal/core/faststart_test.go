package core

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

// slowProbeServer 正常提供文件，但故意晚一点再回响应头——
// 用来模拟「一台慢镜像拖住启动」。
func slowProbeServer(t *testing.T, tf *testFile, delay time.Duration) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(delay)
		tf.ServeHTTP(w, r)
	}))
}

// -fst 快速启动：慢镜像不该拖住整个任务的开跑。
func TestFastStartSkipsSlowProbe(t *testing.T) {
	data := makeData(4<<20, 91)
	fast := &testFile{data: data, chunk: 64 << 10, chunkDelay: 2 * time.Millisecond}
	slow := &testFile{data: data, chunk: 64 << 10, chunkDelay: 2 * time.Millisecond}

	srvFast := httptest.NewServer(fast)
	defer srvFast.Close()
	srvSlow := slowProbeServer(t, slow, 900*time.Millisecond)
	defer srvSlow.Close()

	dir := workDir(t)
	b := DefaultBudget()
	b.MaxConns = 6
	b.MaxPerHost = 4
	b.MultiHost = true
	b.MaxHostsPerRes = 2
	b.Planner = PlannerFixed

	opts := Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    256 << 10,
		MinPieceSize: 64 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 5 * time.Second,
		BlockTimeout: 20 * time.Second,
		Budget:       b,
	}
	e := New(opts)
	e.Start(context.Background())
	defer e.Close()

	snap, ch, cancel, err := e.Attach()
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer cancel()
	_ = snap

	start := time.Now()
	id, err := e.AddTask(TaskSpec{
		URLs:   []string{srvFast.URL + "/a", srvSlow.URL + "/a"},
		Dir:    dir,
		Out:    "fs.bin",
		SHA256: sha256hex(data),
	})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}

	// 等 EvStarted：必须在慢镜像探测完成（900ms）之前到达。
	var startedAt time.Duration
	deadline := time.After(3 * time.Second)
	for startedAt == 0 {
		select {
		case <-deadline:
			t.Fatal("no started event")
		case ev, ok := <-ch:
			if !ok {
				t.Fatal("event channel closed")
			}
			if ev.Kind == EvStarted && ev.Task == id {
				startedAt = time.Since(start)
			}
		}
	}
	t.Logf("fast start: began at %v (the slow mirror answers the probe after 900ms)", startedAt.Round(time.Millisecond))
	if startedAt > 600*time.Millisecond {
		t.Fatalf("started too late: %v, meaning it was still waiting for the slow mirror probe", startedAt)
	}

	ctx, cancel2 := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel2()
	if err := e.Wait(ctx, id); err != nil {
		t.Fatalf("waiting for completion failed: %v", err)
	}
	assertFile(t, filepath.Join(dir, "fs.bin"), data)
}

// 慢镜像回来时长度不一致：它必须被摘除，且不能污染已经下好的数据。
func TestFastStartLateMismatchDropped(t *testing.T) {
	data := makeData(2<<20, 92)
	other := makeData(1<<20, 93) // 长度不同，模拟"同一路径的不同版本"

	fast := &testFile{data: data, chunk: 64 << 10, chunkDelay: 12 * time.Millisecond}
	bad := &testFile{data: other, chunk: 64 << 10, chunkDelay: 12 * time.Millisecond}

	srvFast := httptest.NewServer(fast)
	defer srvFast.Close()
	srvBad := slowProbeServer(t, bad, 100*time.Millisecond) // 探针现在要做两次 GET，窗口相应放宽
	defer srvBad.Close()

	dir := workDir(t)
	b := DefaultBudget()
	b.MaxConns = 4
	b.MaxPerHost = 2
	b.MultiHost = true
	b.MaxHostsPerRes = 2

	opts := Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    256 << 10,
		MinPieceSize: 64 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 5 * time.Second,
		BlockTimeout: 20 * time.Second,
		Budget:       b,
	}
	e := New(opts)
	e.Start(context.Background())
	defer e.Close()

	id, err := e.AddTask(TaskSpec{
		URLs:   []string{srvFast.URL + "/m", srvBad.URL + "/m"},
		Dir:    dir,
		Out:    "m.bin",
		SHA256: sha256hex(data),
	})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := e.Wait(ctx, id); err != nil {
		t.Fatalf("waiting for completion failed: %v", err)
	}
	assertFile(t, filepath.Join(dir, "m.bin"), data)

	fr, ok := e.frameOf(id)
	if !ok {
		t.Fatal("could not get a task snapshot")
	}
	dead := 0
	for _, lf := range fr.Lanes {
		if lf.State == LaneDead {
			dead++
		}
	}
	if dead == 0 {
		t.Fatalf("a lane with a mismatched length should be dropped, got %+v", fr.Lanes)
	}
}

// 全部通道都慢：不能让任务永远不开始。
func TestFastStartAllSlowStillStarts(t *testing.T) {
	data := makeData(1<<20, 94)
	f := &testFile{data: data, chunk: 64 << 10, chunkDelay: 2 * time.Millisecond}
	srv := slowProbeServer(t, f, 200*time.Millisecond)
	defer srv.Close()

	dir := workDir(t)
	b := DefaultBudget()
	b.MaxConns = 2
	b.MaxPerHost = 2

	opts := Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    256 << 10,
		MinPieceSize: 64 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 5 * time.Second,
		BlockTimeout: 20 * time.Second,
		Budget:       b,
	}
	e := New(opts)
	e.Start(context.Background())
	defer e.Close()

	id, err := e.AddTask(TaskSpec{
		URLs:   []string{srv.URL + "/s", srv.URL + "/t"},
		Dir:    dir,
		Out:    "s.bin",
		SHA256: sha256hex(data),
	})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := e.Wait(ctx, id); err != nil {
		t.Fatalf("waiting for completion failed: %v", err)
	}
	assertFile(t, filepath.Join(dir, "s.bin"), data)
}
