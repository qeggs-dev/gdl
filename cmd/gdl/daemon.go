package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"gdl/internal/daemon"
)

// daemonCmd 是常驻模式：前台跑，不 fork、不后台化。
//
// 进程只在 Ctrl+C / SIGTERM 时退出；任务下完继续等新任务。
// Windows 上的守护化（开机自启、崩溃重启）交给外部工具，这里不做。
func daemonCmd(args []string) int {
	fs := flag.NewFlagSet("daemon", flag.ExitOnError)
	dir := fs.String("d", ".", "download dir")
	rpc := fs.String("rpc", daemon.DefaultRPCAddr, "aria2 JSON-RPC listen address")
	rpcSecret := fs.String("rpc-secret", "", "token for aria2 RPC; empty = no auth")
	px := fs.Int("px", 0, "global in-flight cap (default 1024)")
	hpx := fs.Int("hpx", 0, "per-host in-flight cap (default 64)")
	stateDir := fs.String("state", "", "resume state dir (default <download dir>/.gdl)")
	_ = fs.Parse(args)
	if fs.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "gdl daemon does not accept positional arguments:", fs.Args())
		return 2
	}

	// 先挂信号再启动：启动阶段被打断也能走同一条收尾路径。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	d, err := daemon.Start(daemon.Config{
		Dir:        *dir,
		StateDir:   *stateDir,
		RPCAddr:    *rpc,
		RPCSecret:  *rpcSecret,
		MaxConns:   *px,
		MaxPerHost: *hpx,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	<-ctx.Done()
	fmt.Fprintln(os.Stderr, "shutdown signal received, stopping...")
	if err := d.Stop(daemon.DefaultStopTimeout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}
