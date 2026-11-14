package core

import "sort"

// Span 是左闭右开区间 [Start, End)。
type Span struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
}

func (s Span) Len() int64 { return s.End - s.Start }

// RangeSet 是「已落盘区间」的账本：有序、不相交、已合并。
//
// 它是续传的唯一真相。片只是调度单位，可以随时二分、随时丢弃，
// 而这里记录的是磁盘上确实写好了的字节。
type RangeSet struct {
	spans []Span
	total int64
}

// Add 并入一个区间并做合并。已存在的重叠部分不会重复计数。
func (r *RangeSet) Add(start, end int64) {
	if end <= start {
		return
	}
	// 找到第一个可能与新区间重叠或相邻的 span。
	i := sort.Search(len(r.spans), func(i int) bool { return r.spans[i].End >= start })

	merged := Span{Start: start, End: end}
	var absorbed int64 // 被合并掉的旧长度
	j := i
	for j < len(r.spans) && r.spans[j].Start <= merged.End {
		if r.spans[j].Start < merged.Start {
			merged.Start = r.spans[j].Start
		}
		if r.spans[j].End > merged.End {
			merged.End = r.spans[j].End
		}
		absorbed += r.spans[j].Len()
		j++
	}

	if j > i {
		// 删除 [i, j)，换成一个合并后的 span。
		rest := append([]Span{}, r.spans[j:]...)
		r.spans = append(r.spans[:i], append([]Span{merged}, rest...)...)
	} else {
		r.spans = append(r.spans[:i], append([]Span{merged}, r.spans[i:]...)...)
	}

	r.total += merged.Len() - absorbed
}

// Remove 从账本里抹掉 [start,end)：磁盘上的字节还在，但语义上「这片没下过」，
// 下次重建片列表时会重新下载它。抽样校验发现内容不符时用得上。
func (r *RangeSet) Remove(start, end int64) {
	if end <= start {
		return
	}
	out := make([]Span, 0, len(r.spans)+1)
	for _, s := range r.spans {
		if s.End <= start || s.Start >= end {
			out = append(out, s)
			continue
		}
		if s.Start < start {
			out = append(out, Span{Start: s.Start, End: start})
		}
		if s.End > end {
			out = append(out, Span{Start: end, End: s.End})
		}
	}
	r.spans = out
	r.total = 0
	for _, s := range r.spans {
		r.total += s.Len()
	}
}

// Total 返回已覆盖的总字节数。
func (r *RangeSet) Total() int64 { return r.total }

// Spans 返回内部切片的拷贝，供外部安全遍历。
func (r *RangeSet) Spans() []Span {
	out := make([]Span, len(r.spans))
	copy(out, r.spans)
	return out
}

// Covers 判断 [start,end) 是否已被完全覆盖。
func (r *RangeSet) Covers(start, end int64) bool {
	if end <= start {
		return true
	}
	cur := start
	for _, s := range r.spans {
		if s.End <= cur {
			continue
		}
		if s.Start > cur {
			return false
		}
		cur = s.End
		if cur >= end {
			return true
		}
	}
	return cur >= end
}

// Gaps 返回 [0,total) 中尚未覆盖的区间，即「还需要下载的部分」。
func (r *RangeSet) Gaps(total int64) []Span {
	var out []Span
	cur := int64(0)
	for _, s := range r.spans {
		if s.End <= cur {
			continue
		}
		if s.Start > cur {
			out = append(out, Span{Start: cur, End: min64(s.Start, total)})
		}
		cur = max64(cur, s.End)
		if cur >= total {
			break
		}
	}
	if cur < total {
		out = append(out, Span{Start: cur, End: total})
	}
	return out
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
