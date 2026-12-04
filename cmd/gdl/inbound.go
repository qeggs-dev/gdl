package main

import (
	"encoding/json"
	"fmt"

	"gdl/internal/core"
)

// 服务端经 WebSocket 下发的任务包。
//
// 三种形态都接受，尽量宽容（对接方常常手写 JSON）：
//
//	{"type":"add","tasks":[{...}]}     带类型标记的标准形态
//	{"tasks":[{...}]}                  省略 type
//	[{...}]                            直接一个数组
//
// 每个 {...} 的字段与 `-t` 任务列表完全相同（url/urls/proxies/dir/out/sha256/
// concurrency/pieceSize）。除 `type` 外还认 `id`（回执用）与 `reply`（是否回执）。
type inboundPacket struct {
	Type   string     `json:"type"`
	ID     string     `json:"id"`
	Reply  *bool      `json:"reply"`
	Tasks  []taskJSON `json:"tasks"`
	URL    string     `json:"url"`
	URLs   []string   `json:"urls"`
}

// parseInbound 解析一帧入站数据，返回任务条目。
func parseInbound(payload []byte) ([]taskJSON, error) {
	var arr []taskJSON
	if err := json.Unmarshal(payload, &arr); err == nil {
		return arr, nil
	}
	var p inboundPacket
	if err := json.Unmarshal(payload, &p); err != nil {
		return nil, fmt.Errorf("not a task packet: %w", err)
	}
	switch p.Type {
	case "", "add", "task", "tasks":
	default:
		return nil, fmt.Errorf("unknown packet type %q (want add)", p.Type)
	}
	out := p.Tasks
	// 单任务简写：把顶层 url/urls 当成一条
	if len(out) == 0 && (p.URL != "" || len(p.URLs) > 0) {
		out = append(out, taskJSON{URL: p.URL, URLs: p.URLs})
	}
	return out, nil
}

// specDefaults 是命令行上那些"对所有任务生效"的选项，供入站任务复用。
type specDefaults struct {
	dir      string
	out      string
	sha      string
	algo     core.HashAlgo
	piece    int64
	conc     int
	copyTo   string
	index    string
	exclude  []string
	redo     bool
	proxies  []string
}

// specFrom 把一条任务条目转成 TaskSpec，条目里的字段优先于命令行默认值。
func (d specDefaults) specFrom(it taskJSON) core.TaskSpec {
	us := it.urls()
	return core.TaskSpec{
		CopyTo:       d.copyTo,
		IndexPath:    d.index,
		ExcludeURLs:  d.exclude,
		RedoExcluded: d.redo,
		URLs:         us,
		Proxies:      pickProxies(it.Proxies, d.proxies),
		Dir:          firstNonEmpty(it.Dir, d.dir),
		Out:          firstNonEmpty(it.Out, d.out),
		SHA256:       firstNonEmpty(it.SHA256, d.sha),
		Algo:         d.algo,
		Concurrency:  pickInt(it.Conc, d.conc),
		PieceSize:    firstNonZero(it.Piece, d.piece),
	}
}

// pickProxies：条目自己给了代理就用条目的，否则用命令行的。
func pickProxies(item, fallback []string) []string {
	if len(item) > 0 {
		return item
	}
	return fallback
}
