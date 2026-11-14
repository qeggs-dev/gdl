package core

import (
	"context"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

// 预热期内每个任务只该有 1 条在飞连接，窗口结束后才放量。
func TestWarmupHoldsOneSlot(t *testing.T) {
	data := makeData(8<<20, 81)
	tf := &testFile{data: data, chunk: 64 << 10, chunkDelay: 8 * time.Millisecond}
	srv := httptest.NewServer(tf)
	defer srv.Close()

	dir := workDir(t)
	b := DefaultBudget()
	b.MaxConns = 6
	b.MaxPerHost = 4
	b.MultiHost = true
	b.MaxHostsPerRes = 2
	b.Planner = PlannerDynamic

	opts := Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    256 << 10,
		MinPieceSize: 64 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 3 * time.Second,
		BlockTimeout: 20 * time.Second,
		StateDir:     "",
		Budget:       b,
		WarmupWindow: 400 * time.Millisecond,
	}
	e := New(opts)
	e.Start(context.Background())
	defer e.Close()

	id, err := e.AddTask(TaskSpec{
		URLs:       []string{srv.URL + "/w"},
		Dir:        dir,
		Out:        "w.bin",
		SHA256:     sha256hex(data),
		Concurrency: 8,
	})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}

	// 预热窗口内采样：在飞数不该超过 1。
	var maxWarm int
	deadline := time.Now().Add(400 * time.Millisecond)
	for time.Now().Before(deadline) {
		if fr, ok := e.frameOf(id); ok {
			if fr.Inflight > maxWarm {
				maxWarm = fr.Inflight
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if maxWarm > 1 {
		t.Fatalf("in-flight connections reached %d during warmup, should stay at 1", maxWarm)
	}

	// 窗口结束后应当放量（超过 1）。
	var maxAfter int
	deadline = time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if fr, ok := e.frameOf(id); ok {
			if fr.Inflight > maxAfter {
				maxAfter = fr.Inflight
			}
			if fr.State == StateComplete {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if maxAfter <= 1 {
		t.Fatalf("concurrency should open up after warmup, peak stayed at %d", maxAfter)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := e.Wait(ctx, id); err != nil {
		t.Fatalf("waiting for completion failed: %v", err)
	}
	assertFile(t, filepath.Join(dir, "w.bin"), data)
}

// frameOf 读一次某任务当前快照（测试用；内部走一次命令，不阻塞调度）。
func (e *Engine) frameOf(id TaskID) (TaskFrame, bool) {
	var out TaskFrame
	var ok bool
	_ = e.do(func(eng *Engine) error {
		if t := eng.tasks[id]; t != nil {
			out, ok = t.frame(), true
		}
		return nil
	})
	return out, ok
}

// 磁盘基线：能测出正数吞吐。
func TestMeasureWriteRate(t *testing.T) {
	dir := workDir(t)
	rate := measureWriteRate(dir)
	if rate <= 0 {
		t.Fatalf("could not measure write throughput: %d", rate)
	}
	t.Logf("local disk write throughput approx %.1f MiB/s", float64(rate)/(1<<20))
}

// 预热的收益：同一批任务开/关预热，比较 makespan。
//
// 这条只记录数字、不做方向性断言——work-conserving 调度的特点是
// 「分配好坏不影响总时间」，所以预热在这类负载上很可能只是白花窗口时间。
// 把它量出来，才好决定默认开不开。
func TestWarmupAB(t *testing.T) {
	const taskSize = 4 << 20
	mk := func(seed uint64) (*testFile, []byte) {
		data := makeData(taskSize, seed)
		return &testFile{data: data, chunk: 64 << 10, chunkDelay: 16 * time.Millisecond}, data
	}

	run := func(warm time.Duration) time.Duration {
		var servers [3]*httptest.Server
		datas := make([][]byte, 3)
		for i := 0; i < 3; i++ {
			f, d := mk(uint64(90 + i))
			datas[i] = d
			servers[i] = httptest.NewServer(f)
			defer servers[i].Close()
		}

		dir := workDir(t)
		b := DefaultBudget()
		b.MaxConns = 6
		b.MaxPerHost = 4
		b.MultiHost = true
		b.MaxHostsPerRes = 3
		b.Planner = PlannerDynamic

		opts := Options{
			TickInterval: 20 * time.Millisecond,
			PieceSize:    256 << 10,
			MinPieceSize: 64 << 10,
			ProbeSize:    16 << 10,
			ProbeTimeout: 3 * time.Second,
			BlockTimeout: 30 * time.Second,
			Budget:       b,
			WarmupWindow: warm,
		}
		e := New(opts)
		e.Start(context.Background())
		defer e.Close()

		start := time.Now()
		var ids []TaskID
		for i := 0; i < 3; i++ {
			id, err := e.AddTask(TaskSpec{
				URLs:   []string{servers[i].URL + "/f"},
				Dir:    dir,
				Out:    fmt.Sprintf("ab%d.bin", i),
				SHA256: sha256hex(datas[i]),
			})
			if err != nil {
				t.Fatalf("AddTask: %v", err)
			}
			ids = append(ids, id)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		for _, id := range ids {
			if err := e.Wait(ctx, id); err != nil {
				t.Fatalf("wait failed: %v", err)
			}
		}
		return time.Since(start)
	}

	off := run(0)
	on := run(400 * time.Millisecond)
	t.Logf("warmup off %v / warmup on (400ms) %v", off.Round(time.Millisecond), on.Round(time.Millisecond))

	if on > off+4*400*time.Millisecond {
		t.Fatalf("warmup overhead abnormal: %v vs %v", on, off)
	}
}

// 预热的代价：窗口越长，短任务越亏。这条把代价量出来（不设上限断言，
// 只保证不出现数量级异常——预热窗口就是要花掉那么多时间）。
func TestWarmupCost(t *testing.T) {
	data := makeData(2<<20, 82)

	run := func(warm time.Duration) time.Duration {
		tf := &testFile{data: data, chunk: 64 << 10, chunkDelay: 8 * time.Millisecond}
		srv := httptest.NewServer(tf)
		defer srv.Close()

		dir := workDir(t)
		b := DefaultBudget()
		b.MaxConns = 4
		b.MaxPerHost = 2
		b.MultiHost = true
		b.MaxHostsPerRes = 2
		b.Planner = PlannerDynamic
		opts := Options{
			TickInterval: 20 * time.Millisecond,
			PieceSize:    256 << 10,
			MinPieceSize: 64 << 10,
			ProbeSize:    16 << 10,
			ProbeTimeout: 3 * time.Second,
			BlockTimeout: 20 * time.Second,
			Budget:       b,
			WarmupWindow: warm,
		}
		e := New(opts)
		e.Start(context.Background())
		defer e.Close()

		start := time.Now()
		id, err := e.AddTask(TaskSpec{URLs: []string{srv.URL + "/c"}, Dir: dir, Out: "c.bin", SHA256: sha256hex(data)})
		if err != nil {
			t.Fatalf("AddTask: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := e.Wait(ctx, id); err != nil {
			t.Fatalf("wait failed: %v", err)
		}
		return time.Since(start)
	}

	noWarm := run(0)
	warm := run(300 * time.Millisecond)
	t.Logf("no warmup %v / 300ms warmup %v (diff %v)",
		noWarm.Round(time.Millisecond), warm.Round(time.Millisecond),
		(warm - noWarm).Round(time.Millisecond))

	// 预热窗口是实打实花掉的，但不该远超窗口本身。
	if warm > noWarm+3*300*time.Millisecond {
		t.Fatalf("warmup overhead abnormal: %v vs %v", warm, noWarm)
	}
}
