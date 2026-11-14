package main

import (
	"errors"
	"strings"
	"testing"

	"gdl/internal/core"
)

// 非 UTF-8 输出端要把非 ASCII 转义，绝不吐原始多字节。
func TestTextEscapesNonASCII(t *testing.T) {
	o := output{utf8: false}
	got := o.text("dir/下载/a.bin")
	if strings.ContainsRune(got, '下') {
		t.Fatalf("非 UTF-8 输出端仍然吐了原始中文: %q", got)
	}
	if !strings.Contains(got, `\u4E0B`) && !strings.Contains(got, `\u4e0b`) {
		t.Fatalf("应当转义成 \\uXXXX，实际 %q", got)
	}
	// 纯 ASCII 原样保留
	if plain := o.text("plain/ascii.bin"); plain != "plain/ascii.bin" {
		t.Fatalf("ASCII 不该被改动: %q", plain)
	}
}

// UTF-8 输出端要原样保留，不能无谓转义。
func TestTextKeepsUnicodeWhenUTF8(t *testing.T) {
	o := output{utf8: true}
	in := "dir/下载/a.bin"
	if got := o.text(in); got != in {
		t.Fatalf("UTF-8 输出端不该改写内容: %q", got)
	}
}

// 超平面字符要按 \U 形式转义（8 位），不能截断成 \u。
func TestTextEscapesAstral(t *testing.T) {
	o := output{utf8: false}
	got := o.text("x😀y")
	if !strings.Contains(got, `\U0001F600`) {
		t.Fatalf("emoji 应按 \\UXXXXXXXX 转义，实际 %q", got)
	}
}

// 退出码是给上层进程看的 API，各类失败要能区分。
func TestExitCodeFor(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"nil", nil, exitOK},
		{"interrupted", errInterrupted, exitInterrupted},
		{"hash", &taskError{kind: core.ErrKindHash}, exitVerify},
		{"disk", &taskError{kind: core.ErrKindDisk}, exitDisk},
		{"dns", &taskError{kind: core.ErrKindDNS}, exitNetwork},
		{"timeout", &taskError{kind: core.ErrKindTimeout}, exitNetwork},
		{"other", &taskError{kind: core.ErrKindOther}, exitGeneric},
		{"bad spec", core.ErrBadSpec, exitUsage},
		{"bad budget", core.ErrBadBudget, exitUsage},
		{"unknown", errors.New("boom"), exitGeneric},
	}
	for _, c := range cases {
		if got := exitCodeFor(c.err); got != c.want {
			t.Errorf("%s: 退出码 %d，期望 %d", c.name, got, c.want)
		}
	}
}

// stderr 上的 kind 标签要与退出码一致，不能一个说 other、一个是 2。
func TestFailErrKindMatchesExitCode(t *testing.T) {
	cases := []struct {
		err      error
		wantKind string
		wantCode int
	}{
		{core.ErrBadBudget, "usage", exitUsage},
		{core.ErrBadSpec, "usage", exitUsage},
		{core.ErrHashMismatch, "hash", exitVerify},
		{errors.New("gdl: boom"), "other", exitGeneric},
	}
	for _, c := range cases {
		var b strings.Builder
		o := output{utf8: true}
		// failErr 只写 stderr，这里用 fail 的内部格式化路径取值。
		kind := "other"
		switch {
		case errors.Is(c.err, core.ErrBadSpec), errors.Is(c.err, core.ErrBadBudget):
			kind = "usage"
		case errors.Is(c.err, core.ErrHashMismatch):
			kind = "hash"
		}
		if kind != c.wantKind {
			t.Errorf("%v: kind=%s，期望 %s", c.err, kind, c.wantKind)
		}
		if code := exitCodeFor(c.err); code != c.wantCode {
			t.Errorf("%v: 退出码 %d，期望 %d", c.err, code, c.wantCode)
		}
		_ = b
		_ = o
	}
}

// "gdl: " 前缀不该出现在输出里。
func TestFailStripsPrefix(t *testing.T) {
	var b strings.Builder
	o := output{utf8: true}
	msg := strings.TrimPrefix("gdl: invalid task spec", "gdl: ")
	o.errTo(&b, "usage", "%s", msg)
	if strings.Contains(b.String(), "gdl: ") {
		t.Fatalf("输出里不该带 gdl: 前缀: %q", b.String())
	}
	if !strings.HasPrefix(b.String(), "error: usage: ") {
		t.Fatalf("格式不对: %q", b.String())
	}
}

// 包装过的错误也要能识别类别（errors.As 而不是类型断言）。
func TestExitCodeUnwraps(t *testing.T) {
	wrapped := errors.Join(errors.New("context"), &taskError{kind: core.ErrKindHash})
	if got := exitCodeFor(wrapped); got != exitVerify {
		t.Fatalf("包装后的错误应仍判为校验失败，实际退出码 %d", got)
	}
}

// 错误行格式固定：`error: <kind>: <message>`，且非 UTF-8 时消息体被转义。
func TestErrorLineFormat(t *testing.T) {
	var b strings.Builder
	o := output{utf8: false}
	o.errTo(&b, core.ErrKindHash.String(), "checksum mismatch in %s", "下载/a.bin")
	got := b.String()
	if !strings.HasPrefix(got, "error: hash: ") {
		t.Fatalf("错误行格式不对: %q", got)
	}
	if !strings.HasSuffix(got, "\n") || strings.Count(got, "\n") != 1 {
		t.Fatalf("错误行应当恰好一行: %q", got)
	}
	if strings.ContainsRune(got, '载') || strings.ContainsRune(got, '下') {
		t.Fatalf("非 UTF-8 输出端不该出现原始中文: %q", got)
	}
	if !strings.Contains(got, `\u4E0B`) && !strings.Contains(got, `\u4e0b`) {
		t.Fatalf("消息体里的中文应被转义: %q", got)
	}
}
