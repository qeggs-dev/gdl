package core

import (
	"os"
	"path/filepath"
	"testing"

	"gdl/internal/platform"
)

// 三条写路径的吞吐对比。
//
// 只打印数字，不做断言：吞吐跟文件系统、杀毒软件、页面缓存都有关系，
// 写成断言必然在某台机器上翻车。运行方式：
//
//	go test ./internal/core -run '^$' -bench 'BenchmarkWrite' -benchtime 5x
//
// 每个迭代都完整写一份 8 MiB：建文件 → 乱序写 64 KiB 块 → Sync → Close。
// b.SetBytes 让 go test 直接按 MB/s 报数，三条路径的数字可以直接比。
func benchWritePath(b *testing.B, opts Options) {
	b.Helper()
	const (
		total = 8 << 20
		chunk = 64 << 10
	)
	n := total / chunk
	buf := make([]byte, chunk)
	for i := range buf {
		buf[i] = byte(i)
	}

	base := filepath.Join("..", "..", ".testtmp")
	if err := os.MkdirAll(base, 0o755); err != nil {
		b.Fatalf("creating benchmark dir failed: %v", err)
	}
	dir, err := os.MkdirTemp(base, "bench")
	if err != nil {
		b.Fatalf("creating benchmark dir failed: %v", err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "bench.bin")

	b.SetBytes(total)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			b.Fatalf("OpenFile: %v", err)
		}
		if err := f.Truncate(total); err != nil {
			b.Fatalf("Truncate: %v", err)
		}
		w, err := newWriter(f, total, opts)
		if err != nil {
			b.Fatalf("newWriter: %v", err)
		}
		// 乱序写，模拟分片乱序到达；乘法散列保证每块都写到、顺序确定。
		for k := 0; k < n; k++ {
			idx := (k * 7) % n
			if _, err := w.WriteAt(buf, int64(idx*chunk)); err != nil {
				b.Fatalf("WriteAt: %v", err)
			}
		}
		if err := w.Sync(); err != nil {
			b.Fatalf("Sync: %v", err)
		}
		if err := w.Close(); err != nil {
			b.Fatalf("Close: %v", err)
		}
		if err := f.Close(); err != nil {
			b.Fatalf("f.Close: %v", err)
		}
	}
}

func BenchmarkWriteDirect(b *testing.B) { benchWritePath(b, Options{}) }

func BenchmarkWriteMmap(b *testing.B) { benchWritePath(b, Options{MMap: true}) }

func BenchmarkWriteBuffered(b *testing.B) { benchWritePath(b, Options{BufferedIO: 1 << 20}) }

// 把"这台机器上到底走没走映射"一起打出来，避免基准名字骗人。
func TestMmapCapability(t *testing.T) {
	t.Logf("platform.MMapSupported=%v platform.PreallocateSupported=%v",
		platform.MMapSupported(), platform.PreallocateSupported())
}
