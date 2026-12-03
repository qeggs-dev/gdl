package core

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// 收尾的硬检查：磁盘长度与总长不符时，必须报错而不是改名。
//
// 这条防线针对的是「账本说全覆盖、文件却不对」的情形——例如预分配后被
// 外部截断、写入路径丢字节、或者用户手工改过 .part。改名会产出一个
// 「大小对、内容错」的文件，比直接报错糟糕得多。
func TestFinishRejectsWrongSize(t *testing.T) {
	dir := workDir(t)
	tempPath := filepath.Join(dir, "x.part")
	finalPath := filepath.Join(dir, "x.bin")

	// 文件只有 10 字节，但任务总长是 20
	if err := os.WriteFile(tempPath, make([]byte, 10), 0o644); err != nil {
		t.Fatal(err)
	}
	tk := &task{tempPath: tempPath, finalPath: finalPath, total: 20}

	err := tk.finish()
	if err == nil {
		t.Fatal("长度不符时 finish 应当报错")
	}
	if !errors.Is(err, ErrSizeChanged) {
		t.Fatalf("错误应当是 ErrSizeChanged，实际: %v", err)
	}
	if _, statErr := os.Stat(finalPath); statErr == nil {
		t.Fatal("长度不符时不应该产出最终文件")
	}
}

// 长度正确时照常改名。
func TestFinishRenamesWhenSizeMatches(t *testing.T) {
	dir := workDir(t)
	tempPath := filepath.Join(dir, "y.part")
	finalPath := filepath.Join(dir, "y.bin")
	if err := os.WriteFile(tempPath, make([]byte, 20), 0o644); err != nil {
		t.Fatal(err)
	}
	tk := &task{tempPath: tempPath, finalPath: finalPath, total: 20}
	if err := tk.finish(); err != nil {
		t.Fatalf("长度一致时应当成功: %v", err)
	}
	if _, err := os.Stat(finalPath); err != nil {
		t.Fatalf("应当已经改名为最终文件: %v", err)
	}
}
