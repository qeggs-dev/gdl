package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// ---------------------------------------------------------------- 工具

type harness struct {
	t   *testing.T
	eng *Engine
	dir string
}

func workDir(t *testing.T) string {
	t.Helper()
	base := filepath.Join("..", "..", ".testtmp")
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatalf("creating test dir failed: %v", err)
	}
	d, err := os.MkdirTemp(base, "t")
	if err != nil {
		t.Fatalf("creating test dir failed: %v", err)
	}
	// 沙箱可能不允许删除，清理失败不算测试失败。
	t.Cleanup(func() { _ = os.RemoveAll(d) })
	return d
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	dir := workDir(t)
	opts := Options{
		TickInterval:        20 * time.Millisecond,
		MaxTotalConcurrency: 16,
		MaxPerTask:          8,
		MaxPerLane:          4,
		PieceSize:           256 << 10,
		MinPieceSize:        64 << 10,
		ProbeSize:           16 << 10,
		ProbeTimeout:        3 * time.Second,
		BlockTimeout:        5 * time.Second,
		StateDir:            dir,
	}
	e := New(opts)
	e.Start(context.Background())
	t.Cleanup(e.Close)
	return &harness{t: t, eng: e, dir: dir}
}

func (h *harness) add(spec TaskSpec) TaskID {
	h.t.Helper()
	id, err := h.eng.AddTask(spec)
	if err != nil {
		h.t.Fatalf("AddTask: %v", err)
	}
	return id
}

func (h *harness) wait(id TaskID) error {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	return h.eng.Wait(ctx, id)
}

func mustWait(t *testing.T, h *harness, id TaskID) {
	t.Helper()
	if err := h.wait(id); err != nil {
		t.Fatalf("waiting for the task failed: %v", err)
	}
}

func makeData(n int, seed uint64) []byte {
	b := make([]byte, n)
	x := seed
	for i := range b {
		x = x*6364136223846793005 + 1442695040888963407
		b[i] = byte(x >> 33)
	}
	return b
}

func sha256hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func assertFile(t *testing.T, path string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the file failed: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("file length mismatch: got %d want %d", len(got), len(want))
	}
	if sha256hex(got) != sha256hex(want) {
		t.Fatalf("file content mismatch")
	}
}

// waitFrame 等某个任务满足条件。
func waitFrame(t *testing.T, e *Engine, id TaskID, pred func(TaskFrame) bool, timeout time.Duration) TaskFrame {
	t.Helper()
	snap, ch, cancel, err := e.Attach()
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer cancel()

	var last TaskFrame
	merge := func(f TaskFrame) bool {
		if f.ID != id {
			return false
		}
		last = f
		return pred(f)
	}
	for _, f := range snap.Tasks {
		if merge(f) {
			return last
		}
	}
	deadline := time.After(timeout)
	for {
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for the condition, last state %+v", last)
			return last
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("event channel was closed")
				return last
			}
			if ev.Kind == EvTick {
				for _, f := range ev.Frames {
					if merge(f) {
						return last
					}
				}
				continue
			}
			if merge(ev.Frame) {
				return last
			}
		}
	}
}

// ---------------------------------------------------------------- 用例

func TestRangeSet(t *testing.T) {
	var rs RangeSet
	rs.Add(0, 10)
	if rs.Total() != 10 {
		t.Fatalf("total=%d", rs.Total())
	}
	rs.Add(5, 15) // 重叠一半
	if rs.Total() != 15 {
		t.Fatalf("total=%d want 15", rs.Total())
	}
	rs.Add(20, 30) // 不相邻
	if rs.Total() != 25 {
		t.Fatalf("total=%d want 25", rs.Total())
	}
	rs.Add(15, 20) // 把两段接起来
	if rs.Total() != 30 {
		t.Fatalf("total=%d want 30", rs.Total())
	}
	if len(rs.Spans()) != 1 {
		t.Fatalf("should merge into one range, got %v", rs.Spans())
	}
	gaps := rs.Gaps(40)
	if len(gaps) != 1 || gaps[0].Start != 30 || gaps[0].End != 40 {
		t.Fatalf("gaps=%v", gaps)
	}
	if !rs.Covers(0, 30) || rs.Covers(0, 31) {
		t.Fatalf("Covers verdict wrong")
	}
}

func TestDownloadSingleLane(t *testing.T) {
	data := makeData(2<<20, 7)
	tf := &testFile{data: data}
	srv := httptest.NewServer(tf)
	defer srv.Close()

	h := newHarness(t)
	id := h.add(TaskSpec{
		URLs:   []string{srv.URL + "/a.bin"},
		Dir:    h.dir,
		Out:    "a.bin",
		SHA256: sha256hex(data),
	})
	mustWait(t, h, id)
	assertFile(t, filepath.Join(h.dir, "a.bin"), data)
}

func TestDownloadMultiLane(t *testing.T) {
	data := makeData(8<<20, 11)
	tf := &testFile{data: data}
	srv := httptest.NewServer(tf)
	defer srv.Close()

	h := newHarness(t)
	id := h.add(TaskSpec{
		URLs:        []string{srv.URL + "/a", srv.URL + "/b", srv.URL + "/c"},
		Dir:         h.dir,
		Out:         "m.bin",
		Concurrency: 8,
		SHA256:      sha256hex(data),
	})
	mustWait(t, h, id)
	assertFile(t, filepath.Join(h.dir, "m.bin"), data)

	if tf.requestCount() < 3 {
		t.Fatalf("all three lanes should be probed, request count %d", tf.requestCount())
	}
}

// 一条通道在运行中开始 500：应当自动摘除并靠另一条下完。
func TestRuntimeFailover(t *testing.T) {
	data := makeData(6<<20, 3)
	good := &testFile{data: data}
	bad := &testFile{data: data, failAfterTotal: 1 << 20}
	srvA := httptest.NewServer(good)
	defer srvA.Close()
	srvB := httptest.NewServer(bad)
	defer srvB.Close()

	h := newHarness(t)
	id := h.add(TaskSpec{
		URLs:        []string{srvA.URL + "/f", srvB.URL + "/f"},
		Dir:         h.dir,
		Out:         "f.bin",
		Concurrency: 6,
		SHA256:      sha256hex(data),
	})
	mustWait(t, h, id)
	assertFile(t, filepath.Join(h.dir, "f.bin"), data)
}

func TestPauseResume(t *testing.T) {
	data := makeData(16<<20, 5)
	tf := &testFile{data: data, chunk: 16 << 10, chunkDelay: 3 * time.Millisecond}
	srv := httptest.NewServer(tf)
	defer srv.Close()

	h := newHarness(t)
	id := h.add(TaskSpec{
		URLs:        []string{srv.URL + "/p"},
		Dir:         h.dir,
		Out:         "p.bin",
		Concurrency: 2,
		SHA256:      sha256hex(data),
	})

	target := int64(len(data)) / 4
	waitFrame(t, h.eng, id, func(f TaskFrame) bool {
		return f.Completed >= target
	}, 30*time.Second)

	if err := h.eng.Pause(id); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	pf := waitFrame(t, h.eng, id, func(f TaskFrame) bool {
		return f.State == StatePaused
	}, 10*time.Second)
	if pf.Completed <= 0 || pf.Completed >= pf.Total {
		t.Fatalf("unreasonable progress on pause: %d/%d", pf.Completed, pf.Total)
	}
	atPause := pf.Completed

	if err := h.eng.Resume(id); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	final := waitFrame(t, h.eng, id, func(f TaskFrame) bool {
		return f.State == StateComplete || f.State == StateFailed
	}, 40*time.Second)
	if final.State != StateComplete {
		t.Fatalf("task not finished: state=%v err=%q pending=%d inflight=%d completed=%d/%d",
			final.State, final.Err, final.Pending, final.Inflight, final.Completed, final.Total)
	}
	assertFile(t, filepath.Join(h.dir, "p.bin"), data)

	// 续传只该重下被打断的那一小段，不该从头再来。
	if served := tf.servedBytes(); served > int64(len(data))*3/2 {
		t.Fatalf("resume looks like it restarted: server sent %d bytes, file has %d (pause point %d)",
			served, len(data), atPause)
	}
}

func TestHashMismatch(t *testing.T) {
	data := makeData(1<<20, 9)
	tf := &testFile{data: data}
	srv := httptest.NewServer(tf)
	defer srv.Close()

	h := newHarness(t)
	id := h.add(TaskSpec{
		URLs:   []string{srv.URL + "/h"},
		Dir:    h.dir,
		Out:    "h.bin",
		SHA256: strings.Repeat("0", 64),
	})
	err := h.wait(id)
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("want verification to fail, got %v", err)
	}
}

// 服务端不支持 Range 时应退化成单流下载，而不是直接失败。
func TestNoRangeFallback(t *testing.T) {
	data := makeData(1<<20, 13)
	tf := &testFile{data: data, noRange: true}
	srv := httptest.NewServer(tf)
	defer srv.Close()

	h := newHarness(t)
	id := h.add(TaskSpec{
		URLs:   []string{srv.URL + "/n"},
		Dir:    h.dir,
		Out:    "n.bin",
		SHA256: sha256hex(data),
	})
	mustWait(t, h, id)
	assertFile(t, filepath.Join(h.dir, "n.bin"), data)
}

// 长度不一致的镜像不是同一份文件，应被摘除。
func TestSizeMismatchDropsLane(t *testing.T) {
	a := makeData(2<<20, 21)
	b := makeData(1<<20, 22)
	tfA := &testFile{data: a}
	tfB := &testFile{data: b}
	srvA := httptest.NewServer(tfA)
	defer srvA.Close()
	srvB := httptest.NewServer(tfB)
	defer srvB.Close()

	h := newHarness(t)
	id := h.add(TaskSpec{
		URLs:   []string{srvA.URL + "/x", srvB.URL + "/x"},
		Dir:    h.dir,
		Out:    "x.bin",
		SHA256: sha256hex(a),
	})
	mustWait(t, h, id)
	assertFile(t, filepath.Join(h.dir, "x.bin"), a)

	f := waitFrame(t, h.eng, id, func(f TaskFrame) bool { return true }, time.Second)
	if len(f.Lanes) != 2 {
		t.Fatalf("there should be two lane records, got %d", len(f.Lanes))
	}
	if f.Lanes[1].State != LaneDead {
		t.Fatalf("a lane with a mismatched length should be dropped, got %v", f.Lanes[1].State)
	}
}

// 致命状态码（404）在探测阶段就该被摘除。
func TestFatalProbeDropsLane(t *testing.T) {
	data := makeData(1<<20, 31)
	ok := &testFile{data: data}
	gone := &testFile{data: data, failStatus: 404}
	srvOK := httptest.NewServer(ok)
	defer srvOK.Close()
	srvGone := httptest.NewServer(gone)
	defer srvGone.Close()

	h := newHarness(t)
	id := h.add(TaskSpec{
		URLs:   []string{srvGone.URL + "/d", srvOK.URL + "/d"},
		Dir:    h.dir,
		Out:    "d.bin",
		SHA256: sha256hex(data),
	})
	mustWait(t, h, id)
	assertFile(t, filepath.Join(h.dir, "d.bin"), data)
}

// 关掉引擎再重开，必须能从状态文件接上断点。
func TestResumeAcrossRestart(t *testing.T) {
	data := makeData(16<<20, 41)
	tf := &testFile{data: data, chunk: 16 << 10, chunkDelay: 3 * time.Millisecond}
	srv := httptest.NewServer(tf)
	defer srv.Close()

	dir := workDir(t)
	stateDir := filepath.Join(dir, ".gdl")
	spec := TaskSpec{
		URLs:        []string{srv.URL + "/r"},
		Dir:         dir,
		Out:         "r.bin",
		Concurrency: 2,
		SHA256:      sha256hex(data),
	}
	mkOpts := func() Options {
		o := DefaultOptions()
		o.StateDir = stateDir
		o.TickInterval = 20 * time.Millisecond
		o.PieceSize = 256 << 10
		o.MinPieceSize = 64 << 10
		o.MaxPerTask = 4
		o.MaxPerLane = 4
		o.ProbeSize = 16 << 10
		return o
	}

	e1 := New(mkOpts())
	e1.Start(context.Background())
	id, err := e1.AddTask(spec)
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	waitFrame(t, e1, id, func(f TaskFrame) bool {
		// Total 为 0 时是还没探测完，不能算「已到 25%」。
		return f.Total > 0 && f.Completed >= f.Total/4
	}, 30*time.Second)
	if err := e1.Pause(id); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	pf := waitFrame(t, e1, id, func(f TaskFrame) bool {
		return f.State == StatePaused
	}, 10*time.Second)
	if pf.Completed <= 0 {
		t.Fatalf("no progress was persisted on pause")
	}
	e1.Close()

	// 新引擎：状态文件里应当有断点，同参数重下即续传。
	e2 := New(mkOpts())
	e2.Start(context.Background())
	defer e2.Close()
	id2, err := e2.AddTask(spec)
	if err != nil {
		t.Fatalf("AddTask(2): %v", err)
	}
	final := waitFrame(t, e2, id2, func(f TaskFrame) bool {
		return f.State == StateComplete || f.State == StateFailed
	}, 40*time.Second)
	if final.State != StateComplete {
		t.Fatalf("resume failed: %v %q", final.State, final.Err)
	}
	assertFile(t, filepath.Join(dir, "r.bin"), data)

	if served := tf.servedBytes(); served > int64(len(data))*3/2 {
		t.Fatalf("resume after restart looks like it restarted: server sent %d bytes / file %d", served, len(data))
	}
}
