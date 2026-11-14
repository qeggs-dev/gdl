//go:build windows

package main

import "syscall"

var procGetConsoleOutputCP = syscall.NewLazyDLL("kernel32.dll").NewProc("GetConsoleOutputCP")

// outputIsUTF8 判断当前输出端能不能正确显示 UTF-8。
//
// 重定向到文件/管道时写的是 UTF-8 字节流，与终端代码页无关，一律当作 UTF-8；
// 只有在真终端上才看控制台代码页是不是 65001。
func outputIsUTF8(tty bool) bool {
	if !tty {
		return true
	}
	r, _, _ := procGetConsoleOutputCP.Call()
	return r == 65001
}
