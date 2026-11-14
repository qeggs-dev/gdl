package core

import (
	"bytes"
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gdl/internal/platform"
)

// 缓冲写：乱序到达的块先攒着，超限时把最大连续段连同邻块一次写下去。
func TestBufferedWriterFlushesLargestRun(t *testing.T) {
	dir := workDir(t)
	p := filepath.Join(dir, "bw.bin")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	const total = 1 << 20
	if err := f.Truncate(total); err != nil {
		t.Fatal(err)
	}

	const chunk = 32 << 10
	w := newBufferedWriter(f, total, 64<<10)

	// 乱序写入 4 块；每块用序号填充，方便校验落位对不对。
	for _, i := range []int64{0, 3, 1, 2} {
		buf := bytes.Repeat([]byte{byte(i)}, chunk)
		if _, err := w.WriteAt(buf, i*chunk); err != nil {
			t.Fatalf("write failed: %v", err)
		}
	}
	if err := w.Sync(); err != nil {
		t.Fatalf("flush failed: %v", err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}

	got, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != total {
		t.Fatalf("file length %d, want %d", len(got), total)
	}
	for i := int64(0); i < 4; i++ {
		off := i * chunk
		if got[off] != byte(i) || got[off+chunk-1] != byte(i) {
			t.Fatalf("chunk %d content wrong (first byte %d, want %d)", i, got[off], byte(i))
		}
	}
}

// 读之前必须把覆盖该区间的缓冲刷下去，否则会读到旧数据。
func TestBufferedWriterReadThrough(t *testing.T) {
	dir := workDir(t)
	p := filepath.Join(dir, "rt.bin")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	const total = 64 << 10
	if err := f.Truncate(total); err != nil {
		t.Fatal(err)
	}
	w := newBufferedWriter(f, total, 1<<20) // 上限很大，数据一定还在缓冲里

	buf := bytes.Repeat([]byte{0xAB}, 1024)
	if _, err := w.WriteAt(buf, 4096); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 1024)
	if _, err := w.ReadAt(got, 4096); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	if !bytes.Equal(got, buf) {
		t.Fatal("read back data that was not just written to the buffer")
	}
}

func downloadWith(t *testing.T, opts Options) []byte {
	t.Helper()
	data := makeData(2<<20, 131)
	tf := &testFile{data: data, chunk: 64 << 10, chunkDelay: time.Millisecond}
	srv := httptest.NewServer(tf)
	defer srv.Close()

	dir := workDir(t)
	opts.TickInterval = 20 * time.Millisecond
	opts.PieceSize = 256 << 10
	opts.MinPieceSize = 64 << 10
	opts.ProbeSize = 16 << 10
	opts.ProbeTimeout = 3 * time.Second
	opts.BlockTimeout = 20 * time.Second
	opts.Budget = DefaultBudget()

	e := New(opts)
	e.Start(context.Background())
	defer e.Close()

	id, err := e.AddTask(TaskSpec{
		URLs: []string{srv.URL + "/w"}, Dir: dir, Out: "w.bin", SHA256: sha256hex(data),
	})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := e.Wait(ctx, id); err != nil {
		t.Fatalf("wait failed: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "w.bin"))
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// -bio：整条链路跑通，内容正确。
func TestDownloadBufferedIO(t *testing.T) {
	got := downloadWith(t, Options{BufferedIO: 512 << 10})
	want := makeData(2<<20, 131)
	if sha256hex(got) != sha256hex(want) {
		t.Fatal("content mismatch on the buffered write path")
	}
}

// -sf：Windows 走 SetFileInformationByHandle，其它平台可能不支持；两种都该能完成下载。
func TestDownloadPreallocate(t *testing.T) {
	got := downloadWith(t, Options{Preallocate: true})
	want := makeData(2<<20, 131)
	if sha256hex(got) != sha256hex(want) {
		t.Fatalf("content mismatch (length %d)", len(got))
	}
}

// -mp：支持的平台走映射（Windows + cgo 现在也算支持），不支持的自动降级为直写；
// 两条路的结果必须一样。
//
// 只比对哈希是不够的：降级成直写时哈希照样对，所以还要断言"映射路径真的被启用"。
func TestDownloadMMap(t *testing.T) {
	before := mmapWriters.Load()
	got := downloadWith(t, Options{MMap: true})
	want := makeData(2<<20, 131)
	if sha256hex(got) != sha256hex(want) {
		t.Fatalf("content mismatch (length %d)", len(got))
	}
	if platform.MMapSupported() {
		if mmapWriters.Load() == before {
			t.Fatal("the platform reports mmap support, but the download did not set up a mapped write path (it fell back to direct writes)")
		}
	}
}
