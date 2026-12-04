package main

import (
	"testing"

	"gdl/internal/core"
)

// 入站任务包：三种形态都要能解析。
func TestParseInboundShapes(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want int
	}{
		{"标准形态", `{"type":"add","tasks":[{"urls":["http://a/x"]},{"urls":["http://b/y"]}]}`, 2},
		{"省略 type", `{"tasks":[{"url":"http://a/x"}]}`, 1},
		{"裸数组", `[{"urls":["http://a/x"]}]`, 1},
		{"单任务简写 url", `{"url":"http://a/x"}`, 1},
		{"单任务简写 urls", `{"urls":["http://a/x","http://b/x"]}`, 1},
		{"空包", `{"tasks":[]}`, 0},
	}
	for _, c := range cases {
		got, err := parseInbound([]byte(c.in))
		if err != nil {
			t.Errorf("%s: 解析失败 %v", c.name, err)
			continue
		}
		if len(got) != c.want {
			t.Errorf("%s: 得到 %d 条，期望 %d", c.name, len(got), c.want)
		}
	}
}

// 不认识的类型、坏 JSON 必须拒绝，而不是当成空包静默忽略。
func TestParseInboundRejects(t *testing.T) {
	bad := []string{
		`not json`,
		`{"type":"delete","tasks":[{"urls":["http://a/x"]}]}`,
		`{"tasks":"not-an-array"}`,
	}
	for _, s := range bad {
		if items, err := parseInbound([]byte(s)); err == nil {
			t.Errorf("%q 应当报错，实际得到 %d 条", s, len(items))
		}
	}
}

// 条目字段优先于命令行默认值；没给的才落默认。
func TestSpecDefaultsPrecedence(t *testing.T) {
	d := specDefaults{
		dir: "D:/base", out: "default.bin", sha: "aaaa", piece: 4 << 20, conc: 8,
		algo: core.AlgoSHA256, proxies: []string{"http://p:1"},
	}
	got := d.specFrom(taskJSON{
		URLs: []string{"http://a/x"}, Out: "mine.bin", Dir: "D:/own",
		Piece: 1 << 20, Conc: 2, SHA256: "bbbb",
	})
	if got.Out != "mine.bin" || got.Dir != "D:/own" {
		t.Errorf("条目字段没有优先: out=%q dir=%q", got.Out, got.Dir)
	}
	if got.PieceSize != 1<<20 || got.Concurrency != 2 || got.SHA256 != "bbbb" {
		t.Errorf("条目字段没有优先: piece=%d conc=%d sha=%q", got.PieceSize, got.Concurrency, got.SHA256)
	}
	if len(got.Proxies) != 1 || got.Proxies[0] != "http://p:1" {
		t.Errorf("没给代理时应当沿用命令行: %v", got.Proxies)
	}

	// 条目自带代理时覆盖命令行
	got = d.specFrom(taskJSON{URLs: []string{"http://a/x"}, Proxies: []string{"socks5://q:9"}})
	if len(got.Proxies) != 1 || got.Proxies[0] != "socks5://q:9" {
		t.Errorf("条目代理应当覆盖命令行: %v", got.Proxies)
	}

	// 什么都不给时全部落默认
	got = d.specFrom(taskJSON{URLs: []string{"http://a/x"}})
	if got.Out != "default.bin" || got.Dir != "D:/base" || got.PieceSize != 4<<20 {
		t.Errorf("默认值没有生效: %+v", got)
	}
}
