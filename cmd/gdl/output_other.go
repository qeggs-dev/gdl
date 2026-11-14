//go:build !windows

package main

import (
	"os"
	"strings"
)

// outputIsUTF8 在非 Windows 平台上看 locale。
//
// 现代 Unix 基本都是 UTF-8；只有在明确设置了非 UTF-8 的 locale 时才转义，
// 免得把正常环境也搞成 \uXXXX。
func outputIsUTF8(tty bool) bool {
	if !tty {
		return true
	}
	for _, k := range []string{"LC_ALL", "LC_CTYPE", "LANG"} {
		v := os.Getenv(k)
		if v == "" {
			continue
		}
		u := strings.ToLower(v)
		return strings.Contains(u, "utf-8") || strings.Contains(u, "utf8")
	}
	return true
}
