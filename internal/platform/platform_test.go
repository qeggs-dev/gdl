package platform

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// testDir 在仓库的 .testtmp 下开一个临时目录（与 internal/core 的测试保持一致，
// 避免依赖系统 temp 的权限）。
func testDir(t *testing.T) string {
	t.Helper()
	base := filepath.Join("..", "..", ".testtmp")
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatalf("creating test dir failed: %v", err)
	}
	d, err := os.MkdirTemp(base, "p")
	if err != nil {
		t.Fatalf("creating test dir failed: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(d) })
	return d
}

func pattern(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = seed + byte(i%251)
	}
	return b
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	return fi.Size()
}

// 基本闭环：写进去、读回来、独立句柄看到的字节一致；能映射的构建还要走一遍映射。
func TestWriteReadRoundTrip(t *testing.T) {
	p := filepath.Join(testDir(t), "rw.bin")
	const total = 256 << 10

	f, err := Open(p, total)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	head := pattern(4096, 1)
	if _, err := f.WriteAt(head, 0); err != nil {
		t.Fatalf("WriteAt(unmapped): %v", err)
	}

	if MMapSupported() {
		if err := f.Map(); err != nil {
			t.Fatalf("Map: %v", err)
		}
		if !f.IsMapped() {
			t.Fatal("IsMapped must be true after Map")
		}
	} else {
		if err := f.Map(); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("Map should return ErrUnsupported in a build without mapping support, got %v", err)
		}
	}

	body := pattern(4096, 2)
	if _, err := f.WriteAt(body, 128<<10); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	got := make([]byte, 4096)
	if _, err := f.ReadAt(got, 128<<10); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	if !bytes.Equal(got, body) {
		t.Fatal("ReadAt returned content that differs from what was written")
	}

	// 独立句柄核对：映射/缓冲都必须已经落到文件里。
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if int64(len(raw)) != total {
		t.Fatalf("file length %d, want %d", len(raw), total)
	}
	if !bytes.Equal(raw[:len(head)], head) {
		t.Fatal("file header content mismatch")
	}
	if !bytes.Equal(raw[128<<10:128<<10+len(body)], body) {
		t.Fatal("file middle content mismatch")
	}
}

// 跨页写入：偏移落到页尾、长度跨过页边界，映射路径必须一次拷贝就对。
func TestMapCrossPageWrites(t *testing.T) {
	if !MMapSupported() {
		t.Skip("this build does not support mmap")
	}
	const page = 4096
	const total = 4 * page
	p := filepath.Join(testDir(t), "page.bin")

	f, err := Open(p, total)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := f.Map(); err != nil {
		t.Fatalf("Map: %v", err)
	}

	first := pattern(page-31, 7) // 从页中间跨到下一页
	last := pattern(64, 9)       // 贴着映射尾部
	if _, err := f.WriteAt(first, page-31); err != nil {
		t.Fatalf("cross-page WriteAt: %v", err)
	}
	if _, err := f.WriteAt(last, total-64); err != nil {
		t.Fatalf("tail WriteAt: %v", err)
	}
	// 再读一遍内存映射里的内容。
	back := make([]byte, len(first))
	if _, err := f.ReadAt(back, page-31); err != nil {
		t.Fatalf("cross-page ReadAt: %v", err)
	}
	if !bytes.Equal(back, first) {
		t.Fatal("cross-page read-back mismatch")
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if int64(len(raw)) != total {
		t.Fatalf("file length %d, want %d", len(raw), total)
	}
	if !bytes.Equal(raw[page-31:page-31+len(first)], first) {
		t.Fatal("cross-page write did not fully land in the file")
	}
	if !bytes.Equal(raw[total-64:], last) {
		t.Fatal("tail write did not fully land in the file")
	}
	// 没写过的页必须是 0，不能被映射路径顺手写脏。
	for i := 0; i < page-32; i++ {
		if raw[i] != 0 {
			t.Fatalf("unwritten region byte %d was dirtied: %d", i, raw[i])
		}
	}
}

// 非页对齐长度：CreateFileMappingW / mmap 的视图长度就是文件长度，
// 尾部不足一页的部分也必须能写、且不能越过 total。
func TestMapNotPageAligned(t *testing.T) {
	if !MMapSupported() {
		t.Skip("this build does not support mmap")
	}
	const (
		page  = 4096
		total = 3*page + 123 // 故意不对齐
	)
	p := filepath.Join(testDir(t), "tail.bin")

	f, err := Open(p, total)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := f.Map(); err != nil {
		t.Fatalf("Map: %v", err)
	}
	body := pattern(200, 11)
	if _, err := f.WriteAt(body, total-200); err != nil {
		t.Fatalf("tail WriteAt: %v", err)
	}
	back := make([]byte, len(body))
	if _, err := f.ReadAt(back, total-200); err != nil {
		t.Fatalf("tail ReadAt: %v", err)
	}
	if !bytes.Equal(back, body) {
		t.Fatal("tail read-back mismatch")
	}
	// 越过 total 一个字节就必须报错，不能悄悄写到映射之外。
	if _, err := f.WriteAt([]byte{1}, total); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("going past the tail should report ErrOutOfRange, got %v", err)
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if int64(len(raw)) != total {
		t.Fatalf("file length %d, want %d", len(raw), total)
	}
	if !bytes.Equal(raw[total-200:], body) {
		t.Fatal("the non-page-aligned tail did not fully land")
	}
}

// 预分配只占空间，不改文件长度，也不动已有内容。
func TestPreallocateKeepsLength(t *testing.T) {
	if !PreallocateSupported() {
		t.Skip("this build does not support real preallocation")
	}
	p := filepath.Join(testDir(t), "pre.bin")
	const total = 8192

	f, err := Open(p, total)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	head := pattern(32, 3)
	if _, err := f.WriteAt(head, 0); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := f.Preallocate(4 << 20); err != nil {
		t.Fatalf("Preallocate: %v", err)
	}
	if got := fileSize(t, p); got != total {
		t.Fatalf("preallocation changed the file length: %d, want %d", got, total)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if !bytes.Equal(raw[:len(head)], head) {
		t.Fatal("preallocation destroyed existing content")
	}
}

// 无 cgo 构建里 Preallocate 必须明确报告不支持，而不是悄悄改长度。
func TestPreallocateUnsupported(t *testing.T) {
	if PreallocateSupported() {
		t.Skip("this build supports preallocation")
	}
	p := filepath.Join(testDir(t), "pre.bin")
	f, err := Open(p, 4096)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()
	if err := f.Preallocate(1 << 20); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("want ErrUnsupported, got %v", err)
	}
	if got := fileSize(t, p); got != 4096 {
		t.Fatalf("file length was changed: %d", got)
	}
}

// 越界读写一律报错；映射与否语义一致。
func TestOutOfRange(t *testing.T) {
	p := filepath.Join(testDir(t), "oob.bin")
	const total = 1024

	f, err := Open(p, total)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	check := func(t *testing.T) {
		t.Helper()
		if n, err := f.WriteAt(make([]byte, 1), total); !errors.Is(err, ErrOutOfRange) {
			t.Fatalf("writing at total should be out of range, got n=%d err=%v", n, err)
		}
		if n, err := f.WriteAt(make([]byte, 64), total-32); !errors.Is(err, ErrOutOfRange) {
			t.Fatalf("writing past the tail should be out of range, got n=%d err=%v", n, err)
		}
		if n, err := f.WriteAt(make([]byte, 1), -1); !errors.Is(err, ErrOutOfRange) {
			t.Fatalf("a negative offset should be out of range, got n=%d err=%v", n, err)
		}
		if n, err := f.ReadAt(make([]byte, 1), total); !errors.Is(err, ErrOutOfRange) {
			t.Fatalf("reading at total should be out of range, got n=%d err=%v", n, err)
		}
		if _, err := f.WriteAt(make([]byte, total), 0); err != nil {
			t.Fatalf("whole-file write should succeed: %v", err)
		}
	}
	check(t)

	if MMapSupported() {
		if err := f.Map(); err != nil {
			t.Fatalf("Map: %v", err)
		}
		check(t)
	}
}

// 重复 Close 安全；关闭后再用会报 os.ErrClosed。
func TestDoubleClose(t *testing.T) {
	p := filepath.Join(testDir(t), "close.bin")
	f, err := Open(p, 4096)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if MMapSupported() {
		if err := f.Map(); err != nil {
			t.Fatalf("Map: %v", err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("a repeated Close should return nil, got %v", err)
	}
	if _, err := f.WriteAt([]byte{1}, 0); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("write after Close should report os.ErrClosed, got %v", err)
	}
	if err := f.Map(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Map after Close should report os.ErrClosed, got %v", err)
	}
	if err := f.Sync(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Sync after Close should report os.ErrClosed, got %v", err)
	}
}

// 并发写不同偏移：-race 下必须干净（对应 core 里多个分片同时落盘）。
func TestConcurrentWrites(t *testing.T) {
	const (
		workers   = 16
		chunkSize = 4096
	)
	p := filepath.Join(testDir(t), "conc.bin")
	total := int64(workers * chunkSize)

	f, err := Open(p, total)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if MMapSupported() {
		if err := f.Map(); err != nil {
			t.Fatalf("Map: %v", err)
		}
	}

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			buf := bytes.Repeat([]byte{byte(i + 1)}, chunkSize)
			if _, err := f.WriteAt(buf, int64(i*chunkSize)); err != nil {
				errs <- err
				return
			}
			got := make([]byte, chunkSize)
			if _, err := f.ReadAt(got, int64(i*chunkSize)); err != nil {
				errs <- err
				return
			}
			if !bytes.Equal(got, buf) {
				errs <- errors.New("concurrent read-back mismatch")
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent read/write failed: %v", err)
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if int64(len(raw)) != total {
		t.Fatalf("file length %d, want %d", len(raw), total)
	}
	for i := 0; i < workers; i++ {
		want := bytes.Repeat([]byte{byte(i + 1)}, chunkSize)
		if !bytes.Equal(raw[i*chunkSize:(i+1)*chunkSize], want) {
			t.Fatalf("chunk %d content wrong", i)
		}
	}
}

// Open 的定长语义：正数定长、0 清空、负数保持。
func TestOpenSizesFile(t *testing.T) {
	p := filepath.Join(testDir(t), "size.bin")
	f, err := Open(p, 12345)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got := fileSize(t, p); got != 12345 {
		t.Fatalf("truncate failed: %d", got)
	}
	f.Close()

	f, err = Open(p, 100)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got := fileSize(t, p); got != 100 {
		t.Fatalf("truncate-down failed: %d", got)
	}
	if _, err := f.WriteAt(make([]byte, 200), 0); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("it should be out of range with the new length, got %v", err)
	}
	f.Close()

	f, err = Open(p, -1)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got := fileSize(t, p); got != 100 {
		t.Fatalf("total<0 must not change length: %d", got)
	}
	if _, err := f.WriteAt(make([]byte, 4096), 0); err != nil {
		t.Fatalf("no bounds check should happen without a length: %v", err)
	}
	f.Close()
}

// 短读语义：读到文件尾之后返回 io.EOF（只覆盖未映射的 pwrite/pread 分支）。
func TestReadAtShortRead(t *testing.T) {
	p := filepath.Join(testDir(t), "short.bin")
	if err := os.WriteFile(p, pattern(100, 5), 0o644); err != nil {
		t.Fatal(err)
	}
	// total<0 关闭 Go 侧边界检查，才能读到真实文件尾之外。
	f, err := Open(p, -1)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	buf := make([]byte, 512)
	n, err := f.ReadAt(buf, 0)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("want io.EOF, got %v", err)
	}
	if n != 100 {
		t.Fatalf("short read returned %d bytes, want 100", n)
	}
}
