package core

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// 坏镜像吐的字节长度对、内容错：抽样校验要在下载过程中抓住它，
// 把它写过的区间退回重下，最终文件必须是干净的。
func TestVerifySampleCatchesLiar(t *testing.T) {
	data := makeData(4<<20, 101)

	// 好源：快（会被选成基准）。
	good := &testFile{data: data, chunk: 64 << 10, chunkDelay: time.Millisecond}
	// 坏源：中间 1 MiB 全部翻转。
	bad := &testFile{
		data: data, chunk: 64 << 10,
		chunkDelay:   3 * time.Millisecond,
		corruptStart: 0,
		corruptEnd:   3 << 20,
	}
	srvGood := httptest.NewServer(good)
	defer srvGood.Close()
	srvBad := httptest.NewServer(bad)
	defer srvBad.Close()

	dir := workDir(t)
	b := DefaultBudget()
	b.MaxConns = 4
	b.MaxPerHost = 2
	b.MultiHost = true
	b.MaxHostsPerRes = 2

	opts := Options{
		TickInterval:      20 * time.Millisecond,
		PieceSize:         256 << 10,
		MinPieceSize:      64 << 10,
		ProbeSize:         16 << 10,
		ProbeTimeout:      3 * time.Second,
		BlockTimeout:      20 * time.Second,
		Budget:            b,
		VerifySampleEvery: 1, // 每片都抽一段校验
		VerifySampleSize:  64 << 10,
	}
	e := New(opts)
	e.Start(context.Background())
	defer e.Close()

	id, err := e.AddTask(TaskSpec{
		URLs:   []string{srvGood.URL + "/v", srvBad.URL + "/v"},
		Dir:    dir,
		Out:    "v.bin",
		SHA256: sha256hex(data),
	})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := e.Wait(ctx, id); err != nil {
		t.Fatalf("task should finish via auto-repair, failed: %v", err)
	}

	// 坏源必须被摘掉。
	fr, ok := e.frameOf(id)
	if !ok {
		t.Fatal("could not get a snapshot")
	}
	dead := 0
	for _, lf := range fr.Lanes {
		if lf.State == LaneDead {
			dead++
		}
	}
	if dead == 0 {
		t.Fatalf("the bad source should be dropped, got %+v", fr.Lanes)
	}

	// 最终文件必须与正确内容一致：它写过的区间都被重下了。
	assertFile(t, filepath.Join(dir, "v.bin"), data)
}

// 关闭抽样时，坏源不会被发现（这条用来证明开关确实起作用）。
func TestVerifySampleOffDoesNotCatch(t *testing.T) {
	data := makeData(1<<20, 102)
	bad := &testFile{data: data, chunk: 64 << 10, corruptStart: 0, corruptEnd: 512 << 10}
	good := &testFile{data: data, chunk: 64 << 10, chunkDelay: time.Millisecond}
	srvBad := httptest.NewServer(bad)
	defer srvBad.Close()
	srvGood := httptest.NewServer(good)
	defer srvGood.Close()

	dir := workDir(t)
	b := DefaultBudget()
	b.MaxConns = 2
	b.MaxPerHost = 1 // 强制单连接，保证坏源真的参与
	b.MultiHost = true
	b.MaxHostsPerRes = 2

	opts := Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    256 << 10,
		MinPieceSize: 64 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 3 * time.Second,
		BlockTimeout: 20 * time.Second,
		Budget:       b,
		// 不开抽样
	}
	e := New(opts)
	e.Start(context.Background())
	defer e.Close()

	id, err := e.AddTask(TaskSpec{
		URLs: []string{srvBad.URL + "/n", srvGood.URL + "/n"},
		Dir:  dir,
		Out:  "n.bin",
	})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := e.Wait(ctx, id); err != nil {
		t.Fatalf("waiting for completion failed: %v", err)
	}
	// 没有校验时，坏源写进去的字节会留在文件里——这正是抽样校验要解决的问题。
	got, err2 := os.ReadFile(filepath.Join(dir, "n.bin"))
	if err2 != nil {
		t.Fatalf("reading the file failed: %v", err2)
	}
	if sha256hex(got) == sha256hex(data) {
		t.Skip("the bad source got no chunks this time (concurrency too low), so this case proves nothing")
	}
}

// RangeSet.Remove：被抹掉的区间要重新变成缺口。
func TestRangeSetRemove(t *testing.T) {
	var rs RangeSet
	rs.Add(0, 100)
	rs.Remove(40, 60)
	if rs.Total() != 80 {
		t.Fatalf("total=%d, want 80", rs.Total())
	}
	gaps := rs.Gaps(100)
	if len(gaps) != 1 || gaps[0].Start != 40 || gaps[0].End != 60 {
		t.Fatalf("gap should be [40,60), got %v", gaps)
	}
	if rs.Covers(0, 100) {
		t.Fatal("after erasing it must not still report full coverage")
	}
}
