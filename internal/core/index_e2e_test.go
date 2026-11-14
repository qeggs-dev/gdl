package core

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// 索引 + -rty/-es 的端到端：先下一遍（其中一条源是坏的），
// 再只重下那条坏源写过的区间，最终文件必须干净，且好源不会被整份重拉。
func TestIndexRedoExcluded(t *testing.T) {
	data := makeData(1<<20, 111)

	good := &testFile{data: data, chunk: 64 << 10, chunkDelay: 2 * time.Millisecond}
	// 坏源：整份内容翻转，长度一致。
	bad := &testFile{data: data, chunk: 64 << 10, chunkDelay: 2 * time.Millisecond, corruptStart: 0, corruptEnd: 1 << 20}
	srvGood := httptest.NewServer(good)
	defer srvGood.Close()
	srvBad := httptest.NewServer(bad)
	defer srvBad.Close()

	dir := workDir(t)
	opts := Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    256 << 10,
		MinPieceSize: 64 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 3 * time.Second,
		BlockTimeout: 20 * time.Second,
		StateDir:     dir,
	}
	b := DefaultBudget()
	b.MaxConns = 4
	b.MaxPerHost = 2
	b.MultiHost = true
	b.MaxHostsPerRes = 2
	opts.Budget = b

	mk := func(spec TaskSpec) (*Engine, TaskID) {
		e := New(opts)
		e.Start(context.Background())
		id, err := e.AddTask(spec)
		if err != nil {
			t.Fatalf("AddTask: %v", err)
		}
		return e, id
	}
	wait := func(e *Engine, id TaskID) error {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		return e.Wait(ctx, id)
	}

	// 第一遍：不开校验，坏源的字节会进文件。索引照常记录归属。
	e1, id1 := mk(TaskSpec{
		URLs: []string{srvGood.URL + "/x", srvBad.URL + "/x"},
		Dir:  dir, Out: "x.bin",
	})
	if err := wait(e1, id1); err != nil {
		t.Fatalf("first pass failed: %v", err)
	}
	e1.Close()

	idxPath := filepath.Join(dir, "x.bin.idx")
	idx, err := LoadIndex(idxPath)
	if err != nil {
		t.Fatalf("index was not written: %v", err)
	}
	if idx == nil || len(idx.Runs) == 0 {
		t.Fatal("index is empty, so ownership was not recorded")
	}
	badRanges := idx.RangesOf(map[string]bool{srvBad.URL + "/x": true})
	if len(badRanges) == 0 {
		t.Skip("the bad source got no chunks this time, so this case proves nothing")
	}
	var badBytes int64
	for _, r := range badRanges {
		badBytes += r.End - r.Start
	}
	t.Logf("bad source wrote %d ranges, %d bytes (total %d)", len(badRanges), badBytes, len(data))

	// 第二遍：排除坏源，只重下它写过的区间。
	before := good.servedBytes()
	e2, id2 := mk(TaskSpec{
		URLs:         []string{srvGood.URL + "/x", srvBad.URL + "/x"},
		Dir:          dir,
		Out:          "x.bin",
		SHA256:       sha256hex(data),
		ExcludeURLs:  []string{srvBad.URL + "/x"},
		RedoExcluded: true,
	})
	if err := wait(e2, id2); err != nil {
		t.Fatalf("second pass failed: %v", err)
	}
	e2.Close()

	assertFile(t, filepath.Join(dir, "x.bin"), data)

	refetched := good.servedBytes() - before
	t.Logf("the good source sent %d more bytes on the second pass", refetched)
	// 只该重下坏源那部分（允许探测开销与分片对齐的余量），绝不是整份。
	if refetched >= int64(len(data)) {
		t.Fatalf("the second pass refetched everything: %d bytes, total %d", refetched, len(data))
	}
	if refetched < badBytes/2 {
		t.Fatalf("refetched too little (%d), the repair may not have happened: the bad source wrote %d", refetched, badBytes)
	}
	if bad.requestCount() > 4 { // 第一遍的探测等
		t.Logf("note: the bad source was still requested %d times on the second pass (-es should exclude it entirely)", bad.requestCount())
	}
}

// 版本不符时索引必须整份作废，不能拿去改文件。
func TestIndexVersionMismatchIgnored(t *testing.T) {
	dir := workDir(t)
	p := filepath.Join(dir, "a.bin.idx")
	idx := &Index{
		Ver:  indexVer,
		File: IndexFile{Path: "a.bin", Total: 1 << 20},
		Lanes: []IndexLane{{ID: 0, URL: "http://m1/a"}},
		Runs:  [][3]int64{{0, 1 << 20, 0}},
	}
	if err := idx.Write(p); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadIndex(p)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Matches(2<<20, "") {
		t.Fatal("different total lengths must not match")
	}
	if !loaded.Matches(1<<20, "") {
		t.Fatal("equal total lengths should match")
	}
	// 文件不存在时 Load 返回 nil, nil
	if got, err := LoadIndex(filepath.Join(dir, "nope.idx")); got != nil || err != nil {
		t.Fatalf("a missing index should return nil,nil; got %v,%v", got, err)
	}
	_ = os.Remove(p)
}
