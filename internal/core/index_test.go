package core

import (
	"os"
	"path/filepath"
	"testing"
)

func TestIndexRoundTrip(t *testing.T) {
	dir := workDir(t)
	p := filepath.Join(dir, "a.bin.idx")

	idx := &Index{
		Ver:  indexVer,
		File: IndexFile{Path: "a.bin", Total: 3 << 20, SHA256: "abc"},
		Lanes: []IndexLane{
			{ID: 0, URL: "http://m1/a"},
			{ID: 1, URL: "http://m2/a"},
		},
		Stats: []IndexStat{{ID: 0, Bytes: 100, OK: 10, Fail: 1, Speed: 1000, Score: 0.9}},
		Runs:  [][3]int64{{0, 1 << 20, 0}, {1 << 20, 3 << 20, 1}},
	}
	if err := idx.Write(p); err != nil {
		t.Fatalf("Write: %v", err)
	}

	got, err := LoadIndex(p)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.File.Total != idx.File.Total || len(got.Runs) != 2 || len(got.Lanes) != 2 {
		t.Fatalf("read-back mismatch: %+v", got)
	}
	if !got.Matches(3<<20, "abc") {
		t.Fatal("Matches should hold")
	}
	if got.Matches(3<<20, "deadbeef") {
		t.Fatal("different sha must not match")
	}
	if got.Matches(4<<20, "abc") {
		t.Fatal("different total lengths must not match")
	}
}

// 索引可能被手工改坏，读的时候必须拒绝而不是照单全收。
func TestIndexValidation(t *testing.T) {
	cases := []struct {
		name string
		idx  Index
	}{
		{"range out of bounds", Index{
			Ver: indexVer, File: IndexFile{Total: 100},
			Lanes: []IndexLane{{ID: 0, URL: "u"}},
			Runs:  [][3]int64{{0, 200, 0}},
		}},
		{"overlapping ranges", Index{
			Ver: indexVer, File: IndexFile{Total: 100},
			Lanes: []IndexLane{{ID: 0, URL: "u"}},
			Runs:  [][3]int64{{0, 50, 0}, {40, 60, 0}},
		}},
		{"references a missing source", Index{
			Ver: indexVer, File: IndexFile{Total: 100},
			Lanes: []IndexLane{{ID: 0, URL: "u"}},
			Runs:  [][3]int64{{0, 50, 7}},
		}},
	}
	dir := workDir(t)
	for _, c := range cases {
		p := filepath.Join(dir, "bad.idx")
		if err := c.idx.Write(p); err != nil {
			t.Fatalf("%s: write: %v", c.name, err)
		}
		if _, err := LoadIndex(p); err == nil {
			t.Errorf("%s: should be rejected", c.name)
		}
	}
}

// 版本号不对就整份作废，不做"尽量兼容"。
func TestIndexVersionRejected(t *testing.T) {
	dir := workDir(t)
	p := filepath.Join(dir, "v.idx")
	if err := os.WriteFile(p, []byte(`{"ver":"gdl-idx9","file":{"total":1},"lanes":[],"runs":[]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadIndex(p); err == nil {
		t.Fatal("a version mismatch should fail")
	}
}

// RangesOf 只挑出命名源写过的区间。
func TestIndexRangesOf(t *testing.T) {
	idx := &Index{
		Ver: indexVer, File: IndexFile{Total: 100},
		Lanes: []IndexLane{{ID: 0, URL: "http://m1/a"}, {ID: 1, URL: "http://m2/a"}},
		Runs:  [][3]int64{{0, 10, 0}, {10, 20, 1}, {20, 30, 0}},
	}
	got := idx.RangesOf(map[string]bool{"http://m2/a": true})
	if len(got) != 1 || got[0].Start != 10 || got[0].End != 20 {
		t.Fatalf("should only hit m2's ranges, got %v", got)
	}
	if idx.RangesOf(map[string]bool{"http://nope/": true}) != nil {
		t.Fatal("a miss should return nil")
	}
	if idx.RangesOf(nil) != nil {
		t.Fatal("an empty set should return nil")
	}
}

// buildRuns 要合并相邻同源、按起点排序。
func TestBuildRuns(t *testing.T) {
	owners := []ownerRec{
		{start: 20, end: 30, lane: 0},
		{start: 0, end: 10, lane: 0},
		{start: 10, end: 20, lane: 0},
		{start: 30, end: 40, lane: 1},
	}
	got := buildRuns(owners)
	if len(got) != 2 {
		t.Fatalf("should collapse into 2 ranges, got %v", got)
	}
	if got[0] != [3]int64{0, 30, 0} || got[1] != [3]int64{30, 40, 1} {
		t.Fatalf("merged result wrong: %v", got)
	}
}

// 评分必须落在 0~1，且小样本不该给出满分。
func TestScoreOf(t *testing.T) {
	if v := scoreOf(1, 0, 100, 100); v >= 1.0 {
		t.Fatalf("one success must not be a perfect score, got %v", v)
	}
	if v := scoreOf(0, 0, 0, 0); v < 0 || v > 1 {
		t.Fatalf("empty stats should fall in 0..1, got %v", v)
	}
	good := scoreOf(1000, 1, 1000, 1000)
	bad := scoreOf(1, 1000, 10, 1000)
	if good <= bad {
		t.Fatalf("a good source should score higher than a bad one: %v vs %v", good, bad)
	}
	for _, v := range []float64{good, bad} {
		if v < 0 || v > 1 {
			t.Fatalf("score out of range: %v", v)
		}
	}
}

// 索引路径：空则写在输出旁边，"off" 关闭。
func TestResolveIndexPath(t *testing.T) {
	if got := resolveIndexPath("", "/d/a.bin"); got != "/d/a.bin.idx" {
		t.Fatalf("it should default next to the output: %s", got)
	}
	if got := resolveIndexPath("off", "/d/a.bin"); got != "" {
		t.Fatalf("off should be off: %s", got)
	}
	if got := resolveIndexPath("/x/custom.idx", "/d/a.bin"); got != "/x/custom.idx" {
		t.Fatalf("should honor the explicit path: %s", got)
	}
}
