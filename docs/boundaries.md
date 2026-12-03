# 已知边界

## 已知限制（下一版再补）

- 不支持 Range 的源退化为单流下载，此时不参与切片，也没有多源能力。
- 全局并发只有 `MaxTotalConcurrency` 一个旋钮，还没有「按任务组分配预算」。
- 没有校验分块级的抽样一致性（多源内容不同但长度相同时，只能靠整份 SHA256 发现）。
- 速度是 EWMA 采样，不是精确的滑动窗口积分。
- CLI 只有一个 `get`，没有任务列表 / 队列管理。


## 两条与本机环境相关的坑（实测）

1. **受限令牌下 Schannel 不可用，但 Go 自己的 TLS 不受影响**（2026-11-02 修正）：
   `curl` / `Invoke-WebRequest` 一律报 `SEC_E_NO_CREDENTIALS`，而本程序在同一个沙箱里
   实测直连 `https://example.com/`（577 B）与 `https://mirrors.aliyun.com/pypi/`（25.4 KiB）
   均成功。Go 走 `crypto/tls`，不经 Windows 的 Schannel。
   **判断「网络不通」必须用 Go 程序验证，拿 curl 的结果当结论会得出反向的错误答案。**
2. **状态文件必须异步写**：本机有文件过滤驱动，一次落盘可能要上百毫秒。
   早期版本在调度循环里同步写，实测让一条 `Pause` 命令延迟 180ms，已改为
   快照 + 独立 writer goroutine，退出时再同步刷最后一份。

## 产物位置

按本机工作区分工：源码在本目录，**构建产物进第三工作区** `G:\work\projects\gdl\out\`，
需要打断点/独立运行的可执行副本放 `G:\work\projects\gdl\run\`（都不带 Low 完整性标签）。
长期从命令行调用的那份装在 `G:\work\PATH\Users\<用户名>\gdl.exe`（已在用户 PATH）。
