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

func copyHarness(t *testing.T, dir string) (*Engine, *testFile, *httptest.Server) {
	t.Helper()
	data := makeData(2<<20, 121)
	tf := &testFile{data: data, chunk: 64 << 10, chunkDelay: time.Millisecond}
	srv := httptest.NewServer(tf)

	opts := Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    256 << 10,
		MinPieceSize: 64 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 3 * time.Second,
		BlockTimeout: 20 * time.Second,
		StateDir:     dir,
		Budget:       DefaultBudget(),
	}
	e := New(opts)
	e.Start(context.Background())
	t.Cleanup(e.Close)
	return e, tf, srv
}

func runCopyCase(t *testing.T, e *Engine, spec TaskSpec) error {
	t.Helper()
	id, err := e.AddTask(spec)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return e.Wait(ctx, id)
}

// -cpy：原文件当本地源，块从硬盘搬，不走网络。
func TestCopyFromLocal(t *testing.T) {
	dir := workDir(t)
	data := makeData(2<<20, 121)
	orig := filepath.Join(dir, "orig.bin")
	if err := os.WriteFile(orig, data, 0o644); err != nil {
		t.Fatal(err)
	}

	e, tf, srv := copyHarness(t, dir)
	defer srv.Close()

	if err := runCopyCase(t, e, TaskSpec{
		URLs:   []string{srv.URL + "/c"},
		Dir:    dir,
		Out:    "orig.bin",
		CopyTo: "copy.bin",
		SHA256: sha256hex(data),
	}); err != nil {
		t.Fatalf("copy task failed: %v", err)
	}

	assertFile(t, filepath.Join(dir, "copy.bin"), data)
	// 探测量之外几乎不该有网络流量。
	if got := tf.servedBytes(); got > 512<<10 {
		t.Fatalf("blocks should come from the local source, but %d bytes were downloaded", got)
	}
}

// -cpy 但原文件不在：必须报错，不能悄悄改成"只改输出位置"。
func TestCopyMissingSourceFails(t *testing.T) {
	dir := workDir(t)
	e, _, srv := copyHarness(t, dir)
	defer srv.Close()

	err := runCopyCase(t, e, TaskSpec{
		URLs:   []string{srv.URL + "/c"},
		Dir:    dir,
		Out:    "absent.bin",
		CopyTo: "copy.bin",
	})
	if err == nil {
		t.Fatal("must fail when the original file is missing")
	}
	if !strings.Contains(err.Error(), "local source") {
		t.Fatalf("the error should mention the local source, got: %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "copy.bin")); statErr == nil {
		t.Fatal("no output file should be left behind on error")
	}
}

// -cpy 但原文件尺寸不符：同样报错。
func TestCopySizeMismatchFails(t *testing.T) {
	dir := workDir(t)
	if err := os.WriteFile(filepath.Join(dir, "orig.bin"), makeData(1<<20, 1), 0o644); err != nil {
		t.Fatal(err)
	}

	e, _, srv := copyHarness(t, dir)
	defer srv.Close()

	err := runCopyCase(t, e, TaskSpec{
		URLs:   []string{srv.URL + "/c"},
		Dir:    dir,
		Out:    "orig.bin",
		CopyTo: "copy.bin",
	})
	if err == nil {
		t.Fatal("a size mismatch must fail")
	}
	if !strings.Contains(err.Error(), "size") {
		t.Fatalf("the error should mention the size, got: %v", err)
	}
}

