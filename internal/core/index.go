package core

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// 索引文件：记录「这一份文件的每个区间是谁下的」以及每个源的统计。
//
// 它的用途只有两个：
//  1. 事后定点修复——某个源被判定不可信时，只重下它写过的区间；
//  2. 下次开局参考——哪些源上次表现好。
//
// 与续传状态文件是两回事：状态文件是续传必需的（哪些字节已落盘），
// 索引是可选的资产（这些字节是谁下的）。
const indexVer = "gdl-idx1"

// Index 是索引文件的全部内容。
type Index struct {
	Ver  string      `json:"ver"`
	File IndexFile   `json:"file"`
	Lanes []IndexLane `json:"lanes"`
	Stats []IndexStat `json:"stats"`
	// Runs 是 [start, end, laneID]，按 start 升序、相邻同源合并。
	Runs [][3]int64 `json:"runs"`
}

// IndexFile 是「这份索引描述的是哪个版本的文件」——版本不符就整份作废，
// 否则会拿旧索引去"修复"新文件。
type IndexFile struct {
	Path         string `json:"path"`
	Total        int64  `json:"total"`
	SHA256       string `json:"sha256,omitempty"`
	ETag         string `json:"etag,omitempty"`
	LastModified string `json:"lastModified,omitempty"`
	UpdatedAt    string `json:"updatedAt,omitempty"`
}

// IndexLane 是一条源。
type IndexLane struct {
	ID    int    `json:"id"`
	URL   string `json:"url"`
	Proxy string `json:"proxy,omitempty"`
}

// IndexStat 是这条源在本次下载里的统计。Score 是 0~1 的综合推荐指数。
type IndexStat struct {
	ID    int     `json:"id"`
	Bytes int64   `json:"bytes"`
	OK    int     `json:"ok"`
	Fail  int     `json:"fail"`
	Speed int64   `json:"speed"` // bytes/s
	Score float64 `json:"score"`
}

// scoreOf 把统计折算成 0~1：0.7 看成功率（拉普拉斯平滑），0.3 看相对速度。
//
// 平滑是必须的：没有它，一个只成功过一次的源就是 100%，下次会把活全给它。
func scoreOf(ok, fail int, speed, maxSpeed int64) float64 {
	p := float64(ok+1) / float64(ok+fail+2)
	s := 0.0
	if maxSpeed > 0 {
		s = float64(speed) / float64(maxSpeed)
		if s > 1 {
			s = 1
		}
	}
	v := 0.7*p + 0.3*s
	if v < 0 {
		v = 0
	}
	if v > 1 {
		v = 1
	}
	return v
}

// LoadIndex 读索引；文件不存在返回 (nil, nil)。
func LoadIndex(path string) (*Index, error) {
	if path == "" {
		return nil, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var idx Index
	if err := json.Unmarshal(b, &idx); err != nil {
		return nil, fmt.Errorf("%w: index file is not valid JSON: %v", ErrBadSpec, err)
	}
	if idx.Ver != indexVer {
		return nil, fmt.Errorf("%w: unsupported index version %q (want %s)", ErrBadSpec, idx.Ver, indexVer)
	}
	if err := idx.validate(); err != nil {
		return nil, err
	}
	return &idx, nil
}

// validate 检查区间自洽：有序、不重叠、不越界、lane 引用存在。
// 索引可能被手工改过，不能假设它是对的。
func (x *Index) validate() error {
	known := make(map[int]bool, len(x.Lanes))
	for _, l := range x.Lanes {
		known[l.ID] = true
	}
	var prev int64
	for i, r := range x.Runs {
		if r[1] <= r[0] || r[0] < prev || r[1] > x.File.Total {
			return fmt.Errorf("%w: index range %d is invalid [%d,%d)", ErrBadSpec, i, r[0], r[1])
		}
		if !known[int(r[2])] {
			return fmt.Errorf("%w: index range references missing source %d", ErrBadSpec, int(r[2]))
		}
		prev = r[1]
	}
	return nil
}

// Matches 判断索引是否描述这份文件。
func (x *Index) Matches(total int64, sha string) bool {
	if x == nil || x.File.Total != total {
		return false
	}
	if sha != "" && x.File.SHA256 != "" && !strings.EqualFold(sha, x.File.SHA256) {
		return false
	}
	return true
}

// RangesOf 返回 URL 命中 urls 的那些区间。空集合返回 nil。
func (x *Index) RangesOf(urls map[string]bool) []Span {
	if x == nil || len(urls) == 0 {
		return nil
	}
	hit := make(map[int]bool)
	for _, l := range x.Lanes {
		if urls[l.URL] {
			hit[l.ID] = true
		}
	}
	if len(hit) == 0 {
		return nil
	}
	var out []Span
	for _, r := range x.Runs {
		if hit[int(r[2])] {
			out = append(out, Span{Start: r[0], End: r[1]})
		}
	}
	return out
}

// Write 原子落盘。
func (x *Index) Write(path string) error {
	if path == "" || x == nil {
		return nil
	}
	x.File.UpdatedAt = time.Now().Format(time.RFC3339)
	b, err := json.MarshalIndent(x, "", " ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// buildRuns 把「每片是谁写的」压成合并后的区间序列。
func buildRuns(owners []ownerRec) [][3]int64 {
	if len(owners) == 0 {
		return nil
	}
	sorted := make([]ownerRec, len(owners))
	copy(sorted, owners)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].start < sorted[j].start })

	out := make([][3]int64, 0, len(sorted))
	for _, o := range sorted {
		n := len(out)
		if n > 0 && out[n-1][2] == int64(o.lane) && out[n-1][1] == o.start {
			out[n-1][1] = o.end // 相邻同源直接合并
			continue
		}
		out = append(out, [3]int64{o.start, o.end, int64(o.lane)})
	}
	return out
}

// resolveIndexPath 决定索引写在哪：spec 为空则写在输出文件旁边；"off" 关闭。
func resolveIndexPath(spec, finalPath string) string {
	switch strings.ToLower(strings.TrimSpace(spec)) {
	case "off", "-", "none":
		return ""
	case "":
		return finalPath + ".idx"
	}
	return spec
}

// toStringSet 把 -es 的 URL 列表变成集合。
func toStringSet(ss []string) map[string]bool {
	if len(ss) == 0 {
		return nil
	}
	m := make(map[string]bool, len(ss))
	for _, s := range ss {
		if s = strings.TrimSpace(s); s != "" {
			m[s] = true
		}
	}
	return m
}

// summary 给 -lst 用：每个源的写入量、失败数、评分。
func (x *Index) summary() []IndexStat {
	stats := make([]IndexStat, len(x.Stats))
	copy(stats, x.Stats)
	sort.Slice(stats, func(i, j int) bool { return stats[i].ID < stats[j].ID })
	return stats
}
