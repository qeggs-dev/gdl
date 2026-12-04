// Package buildinfo 提供编译期确定的构建信息。
//
// 存在的理由：同一个二进制有两个变体（纯 Go 与 cgo + C 平台层），
// 它们的行为差别很大（Windows 上 mmap 有没有、预分配走哪条系统调用），
// 出问题时第一个要确认的就是「你手上这个是哪个」。所以 `gdl -v` 必须能看出来。
package buildinfo

import (
	"fmt"
	"runtime"
)

// Version 是发行版本号。改动发布口径时同步这里。
const Version = "0.2.0"

// Features 是能力清单：用逗号分隔的稳定标识，供外部程序判断
// "这个二进制支持哪些特性"，不必去猜版本号或试运行命令。
//
// 新增能力时往后追加，不要改名或删除已有的词——它对外是契约。
const Features = "ne,ppw,ws-inbound,server-digest,align,sft"

// Info 是 `-v` 的完整内容。
type Info struct {
	Version  string
	Variant  string   // 两个变体的名字
	Notes    []string // 该变体的关键差异
	Go       string
	Platform string
	Features string
}

// Get 汇总当前二进制的构建信息。
//
// Variant 与 Notes 由带构建标签的文件提供：variantPure / variantCgo。
func Get() Info {
	return Info{
		Version:  Version,
		Variant:  variantName,
		Notes:    variantNotes,
		Go:       runtime.Version(),
		Platform: fmt.Sprintf("%s/%s", runtime.GOOS, runtime.GOARCH),
		Features: Features,
	}
}

// String 是给人看的多行形式。
func (i Info) String() string {
	s := fmt.Sprintf("gdl %s\n", i.Version)
	s += fmt.Sprintf("  Build   %s\n", i.Variant)
	for _, n := range i.Notes {
		s += fmt.Sprintf("          %s\n", n)
	}
	s += fmt.Sprintf("  Go      %s\n", i.Go)
	s += fmt.Sprintf("  OS/Arch %s\n", i.Platform)
	s += fmt.Sprintf("  Features %s\n", i.Features)
	return s
}
