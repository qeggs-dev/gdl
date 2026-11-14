//go:build race

package core

// raceEnabled 让测试知道自己在 -race 下跑：竞态检测器会把内存与调度开销放大，
// 纯计时的断言必须放宽，否则测的是"这台机器忙不忙"而不是"调度对不对"。
const raceEnabled = true
