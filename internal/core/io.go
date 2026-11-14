package core

import (
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"sync/atomic"

	"gdl/internal/platform"
)

// writer 是落盘的唯一出口。三条路径（直写 / mmap / 缓冲合并）都实现它，
// 上层（分片传输、校验、收尾）只认这个接口。
type writer interface {
	WriteAt(p []byte, off int64) (int, error)
	ReadAt(p []byte, off int64) (int, error)
	Sync() error
	Close() error
}

// directWriter 是默认路径：直接 WriteAt 到文件。
type directWriter struct{ f *os.File }

func (w *directWriter) WriteAt(p []byte, off int64) (int, error) { return w.f.WriteAt(p, off) }
func (w *directWriter) ReadAt(p []byte, off int64) (int, error)  { return w.f.ReadAt(p, off) }
func (w *directWriter) Sync() error                              { return w.f.Sync() }
func (w *directWriter) Close() error                             { return nil }

// newWriter 按选项造一条写路径。
//
// mmap 与 buffered 互斥：前者直接改映射，后者攒够了再写，混在一起没有意义。
func newWriter(f *os.File, total int64, o Options) (writer, error) {
	if o.BufferedIO > 0 {
		return newBufferedWriter(f, total, o.BufferedIO), nil
	}
	if o.MMap {
		if mw, err := newMmapWriter(f, total); err == nil {
			mmapWriters.Add(1)
			return mw, nil
		} else {
			// mmap 失败就退回直写，不让"可选优化"变成失败原因。
			return &directWriter{f: f}, nil
		}
	}
	return &directWriter{f: f}, nil
}

// mmapWriters 统计本次进程里成功建立的映射写路径数。
//
// 它只服务于测试与诊断：Windows 过去把 -mp 降级成直写，而结果哈希仍然正确，
// 单看产物根本发现不了"映射没生效"。TestDownloadMMap 用这个计数做断言。
var mmapWriters atomic.Int64

// preallocate 提前向系统申请空间。各平台实现见 io_*.go；
// 不支持的平台返回 ErrPreallocUnsupported，由调用方降级为普通 truncate。
func preallocate(f *os.File, size int64) error {
	if size <= 0 {
		return nil
	}
	return preallocFile(f, size)
}

// ErrPreallocUnsupported 表示当前平台没有可用的预分配原语。
var ErrPreallocUnsupported = fmt.Errorf("gdl: preallocation not supported on this platform")

// ---------------------------------------------------------------- 平台层桥接
//
// internal/platform 是唯一一套平台 API：有 cgo 时调 C 库（Windows 的
// CreateFileMappingW / SetFileInformationByHandle、Unix 的 mmap / posix_fallocate），
// 无 cgo 时退回 os.File。core 只在平台层报告"支持"时走它，否则退回
// io_*.go 里各平台的原生实现——两条路语义一致，CGO_ENABLED=0 不会丢功能。

// platformPrealloc 让平台层对 f 指向的同一个文件做预分配（不改变长度）。
func platformPrealloc(f *os.File, size int64) error {
	pf, err := platform.Open(f.Name(), -1) // -1：不动文件长度
	if err != nil {
		return err
	}
	defer pf.Close()
	return pf.Preallocate(size)
}

// platformMappedWriter 通过平台层建立整文件映射写路径。
func platformMappedWriter(f *os.File, total int64) (writer, error) {
	if total <= 0 || !platform.MMapSupported() {
		return nil, ErrPreallocUnsupported
	}
	pf, err := platform.Open(f.Name(), total)
	if err != nil {
		return nil, err
	}
	if err := pf.Map(); err != nil {
		pf.Close()
		return nil, err
	}
	return &mappedWriter{pf: pf}, nil
}

// mappedWriter 把读写交给平台层：已映射时是 C 侧 memcpy（不再进一次系统调用），
// 未映射时是 pwrite/pread。
type mappedWriter struct{ pf *platform.File }

func (w *mappedWriter) WriteAt(p []byte, off int64) (int, error) {
	n, err := w.pf.WriteAt(p, off)
	if err != nil {
		return n, err
	}
	if n != len(p) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

func (w *mappedWriter) ReadAt(p []byte, off int64) (int, error) {
	n, err := w.pf.ReadAt(p, off)
	if err != nil {
		return n, err
	}
	if n != len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (w *mappedWriter) Sync() error  { return w.pf.Sync() }
func (w *mappedWriter) Close() error { return w.pf.Close() }

// ---------------------------------------------------------------- 缓冲合并

// bufferedWriter 先把块攒在内存里，攒到上限时把**最大的连续段**连同
// 与它相邻的已完成块一次性写下去——把碎写合并成大顺序写。
type bufferedWriter struct {
	mu     sync.Mutex
	f      *os.File
	total  int64
	limit  int64
	pend   map[int64][]byte // 起始偏移 → 数据
	pendSz int64
}

func newBufferedWriter(f *os.File, total, limit int64) *bufferedWriter {
	return &bufferedWriter{f: f, total: total, limit: limit, pend: make(map[int64][]byte)}
}

func (w *bufferedWriter) WriteAt(p []byte, off int64) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	buf := make([]byte, len(p))
	copy(buf, p)
	w.pend[off] = buf
	w.pendSz += int64(len(buf))

	// 超限：挑最大连续段刷下去（连同相邻块一起），直到回到限内。
	for w.pendSz > w.limit {
		start, end := w.largestRunLocked()
		if start < 0 {
			break
		}
		if err := w.flushRunLocked(start, end); err != nil {
			return 0, err
		}
	}
	return len(p), nil
}

// largestRunLocked 找最大连续段 [start,end)。
func (w *bufferedWriter) largestRunLocked() (int64, int64) {
	offs := make([]int64, 0, len(w.pend))
	for o := range w.pend {
		offs = append(offs, o)
	}
	if len(offs) == 0 {
		return -1, -1
	}
	sort.Slice(offs, func(i, j int) bool { return offs[i] < offs[j] })

	bestS, bestE := offs[0], offs[0]+int64(len(w.pend[offs[0]]))
	cs, ce := bestS, bestE
	for _, o := range offs[1:] {
		e := o + int64(len(w.pend[o]))
		if o <= ce { // 相邻或重叠，并入当前段
			if e > ce {
				ce = e
			}
			continue
		}
		if ce-cs > bestE-bestS {
			bestS, bestE = cs, ce
		}
		cs, ce = o, e
	}
	if ce-cs > bestE-bestS {
		bestS, bestE = cs, ce
	}
	return bestS, bestE
}

func (w *bufferedWriter) flushRunLocked(start, end int64) error {
	// 把落在该段内的块按偏移顺序写下去。
	offs := make([]int64, 0, len(w.pend))
	for o := range w.pend {
		if o >= start && o < end {
			offs = append(offs, o)
		}
	}
	sort.Slice(offs, func(i, j int) bool { return offs[i] < offs[j] })
	for _, o := range offs {
		b := w.pend[o]
		if _, err := w.f.WriteAt(b, o); err != nil {
			return err
		}
		delete(w.pend, o)
		w.pendSz -= int64(len(b))
	}
	return nil
}

func (w *bufferedWriter) ReadAt(p []byte, off int64) (int, error) {
	w.mu.Lock()
	// 读之前先把可能覆盖该区间的缓冲刷下去，否则会读到旧数据。
	end := off + int64(len(p))
	for o, b := range w.pend {
		if o < end && o+int64(len(b)) > off {
			if _, err := w.f.WriteAt(b, o); err != nil {
				w.mu.Unlock()
				return 0, err
			}
			delete(w.pend, o)
			w.pendSz -= int64(len(b))
		}
	}
	w.mu.Unlock()
	return w.f.ReadAt(p, off)
}

func (w *bufferedWriter) Sync() error {
	w.mu.Lock()
	offs := make([]int64, 0, len(w.pend))
	for o := range w.pend {
		offs = append(offs, o)
	}
	sort.Slice(offs, func(i, j int) bool { return offs[i] < offs[j] })
	for _, o := range offs {
		b := w.pend[o]
		if _, err := w.f.WriteAt(b, o); err != nil {
			w.mu.Unlock()
			return err
		}
		delete(w.pend, o)
		w.pendSz -= int64(len(b))
	}
	w.mu.Unlock()
	return w.f.Sync()
}

func (w *bufferedWriter) Close() error { return w.Sync() }
