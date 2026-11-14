package core

import (
	"path/filepath"
	"strings"
	"testing"
)

// -cpy：输出换到新文件，状态与索引都跟着新路径走。
func TestResolvePathsCopyTo(t *testing.T) {
	base := TaskSpec{URLs: []string{"http://x/a.bin"}, Dir: "/d", Out: "orig.bin"}

	_, _, fin, tmp, err := resolvePaths(base)
	if err != nil {
		t.Fatal(err)
	}
	if fin != filepath.Join("/d", "orig.bin") || tmp != fin+".part" {
		t.Fatalf("default path wrong: %s / %s", fin, tmp)
	}

	// 相对路径按下载目录解析
	s := base
	s.CopyTo = "sub/copy.bin"
	_, out, fin, tmp, err := resolvePaths(s)
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join("/d", "sub", "copy.bin")
	if fin != want || tmp != want+".part" {
		t.Fatalf("-cpy relative path wrong: %s / %s", fin, tmp)
	}
	// 逻辑名（out）保持原目标名：-cpy 要拿它当本地源去找原文件。
	if out != "orig.bin" {
		t.Fatalf("the logical name should keep the original target name: %s", out)
	}

	// 绝对路径原样使用
	absDir, err := filepath.Abs(filepath.Join(".", "absdir"))
	if err != nil {
		t.Fatal(err)
	}
	s2 := base
	s2.CopyTo = filepath.Join(absDir, "x.bin")
	_, _, fin2, _, err := resolvePaths(s2)
	if err != nil {
		t.Fatal(err)
	}
	if fin2 != filepath.Join(absDir, "x.bin") {
		t.Fatalf("-cpy absolute path wrong: %s", fin2)
	}

	// 给目录应报错，而不是默默写进目录里
	s3 := base
	s3.CopyTo = absDir + string(filepath.Separator)
	if _, _, _, _, err := resolvePaths(s3); err == nil || !strings.Contains(err.Error(), "directory") {
		t.Fatalf("a directory should fail, got %v", err)
	}
}
