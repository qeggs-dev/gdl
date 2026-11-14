package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"unicode/utf8"

	"gdl/internal/core"
)

// 输出层。
//
// 这个二进制是给**进程调用**的：默认输出必须是机器可消费的形态——
// 一条一行、无颜色、无 ANSI 控制序列、无进度重绘、程序文本全 ASCII。
// 人类友好的形态（单行刷新进度）只在显式给 --progress 且 stdout 是终端时开启。
//
// 另一条约束：数据里的 Unicode（路径、URL、服务端错误文本）内部始终按 UTF-8 处理；
// 只有**输出端不是 UTF-8** 时才把非 ASCII 转义成 \uXXXX——宁可难看，
// 也不要在老控制台上吐乱码字节。

// output 是进程级的输出配置，启动时探测一次。
type output struct {
	tty      bool // stdout 是终端
	progress bool // 是否画进度（--progress 且 tty）
	utf8     bool // 输出端能正确显示 UTF-8
}

var term = detectOutput()

func detectOutput() output {
	o := output{}
	if fi, err := os.Stdout.Stat(); err == nil {
		o.tty = fi.Mode()&os.ModeCharDevice != 0
	}
	o.utf8 = outputIsUTF8(o.tty)
	return o
}

// enableProgress 在解析完参数后调用：只有显式要求且是终端才真的画进度。
func (o *output) enableProgress() {
	o.progress = o.tty && progressFlag
}

// text 把要输出的字符串按输出端能力转换。
// 非 UTF-8 时把非 ASCII 字符转义成 \uXXXX / \UXXXXXXXX。
func (o output) text(s string) string {
	if o.utf8 {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case r < utf8.RuneSelf:
			b.WriteByte(byte(r))
		case r > 0xFFFF:
			fmt.Fprintf(&b, "\\U%08X", r)
		default:
			fmt.Fprintf(&b, "\\u%04X", r)
		}
	}
	return b.String()
}

// line 打一行到 stdout（机器模式的主出口）。
func (o output) line(format string, args ...any) {
	fmt.Fprintf(os.Stdout, "%s\n", o.text(fmt.Sprintf(format, args...)))
}

// errln 把错误打到 stderr，格式固定为 `error: <kind>: <message>`。
// 上层进程按这个格式 grep，所以 kind 必须是稳定的枚举词。
func (o output) errln(kind string, format string, args ...any) {
	o.errTo(os.Stderr, kind, format, args...)
}

// failErr 按错误类型选 kind，保证 stderr 上的标签与退出码一致：
// 预算/参数错误显示 usage（退出码 2），校验错误显示 hash（退出码 5）。
func (o output) failErr(err error) {
	kind := "other"
	switch {
	case errors.Is(err, core.ErrBadSpec), errors.Is(err, core.ErrBadBudget):
		kind = "usage"
	case errors.Is(err, core.ErrHashMismatch):
		kind = "hash"
	}
	o.fail(kind, err)
}

// fail 打印一条错误，并去掉内核错误自带的 "gdl: " 前缀——
// 那个前缀是给 error.Is 链用的，不该出现在输出里。
func (o output) fail(kind string, err error) {
	// 任务级错误会把内核错误嵌在中段（"task 1: gdl: …"），所以全部去掉。
	msg := strings.ReplaceAll(err.Error(), "gdl: ", "")
	o.errln(kind, "%s", msg)
}

// errTo 是 errln 的可测版本：把同样的格式写进任意 writer。
func (o output) errTo(w io.Writer, kind string, format string, args ...any) {
	fmt.Fprintf(w, "error: %s: %s\n", kind, o.text(fmt.Sprintf(format, args...)))
}

// 退出码当 API 用：上层进程靠它区分失败类别，不把一切都压在 1。
const (
	exitOK          = 0
	exitGeneric     = 1 // 其它失败
	exitUsage       = 2 // 参数/配置错误
	exitNetwork     = 3 // 传输类失败（dns/tls/protocol/status/timeout/range/size）
	exitDisk        = 4 // 磁盘类失败
	exitVerify      = 5 // 校验不符
	exitInterrupted = 130
)

// taskError 携带失败类别，供退出码使用。
type taskError struct {
	kind core.ErrorKind
	msg  string
}

func (e *taskError) Error() string { return e.msg }

// exitCodeFor 把一次运行的结果折算成退出码。
func exitCodeFor(err error) int {
	if err == nil {
		return exitOK
	}
	if errors.Is(err, errInterrupted) {
		return exitInterrupted
	}
	var te *taskError
	if errors.As(err, &te) {
		switch te.kind {
		case core.ErrKindHash:
			return exitVerify
		case core.ErrKindDisk:
			return exitDisk
		case core.ErrKindNone, core.ErrKindOther:
			return exitGeneric
		default:
			return exitNetwork
		}
	}
	switch {
	case errors.Is(err, core.ErrHashMismatch):
		return exitVerify
	case errors.Is(err, core.ErrBadSpec), errors.Is(err, core.ErrBadBudget):
		return exitUsage
	case errors.Is(err, core.ErrAllLanesGone), errors.Is(err, core.ErrNotAddressable),
		errors.Is(err, core.ErrBadRange), errors.Is(err, core.ErrSizeChanged):
		return exitNetwork
	}
	return exitGeneric
}
