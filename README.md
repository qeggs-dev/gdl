# gdl

多来源分片下载内核（Go）。数据面——网络、内存缓冲、磁盘写入——全部在进程内完成，
对外只暴露「命令 + 事件流」，不绑定任何 UI 协议。

## 设计主线

1. **单所有者调度。** 只有 `run()` 那一个 goroutine 读写任务状态；其余 goroutine 只做
   「领一片、下载、写盘、上报」。所以调度逻辑里没有锁，可以按单线程程序推理和测试。
   `go test -race` 全程干净。
2. **片直写最终文件。** 每个片用 `WriteAt` 落到自己的偏移，没有临时片文件、没有拼接步骤。
   进度账本是「已落盘区间集合」（`RangeSet`），片只是调度单位，可随时丢弃或二分。
3. **片数远多于并发数。** 并发上限是信令量，不是切片参数。片由完成得快的通道自然抢走，
   权重只决定「某条通道能占几个 worker」，不决定「下一片给谁」。
4. **事件分两类。** 生命周期事件（加入 / 元信息 / 完成 / 失败 / 暂停）不可丢；
   状态帧（tick）可丢、内容是绝对值，丢一帧由下一帧治愈。`Attach()` 提供冷启动快照。

## 目录

```
cmd/gdl/          最小 CLI：get（下载）+ serve（本地测试源，支持 Range）
internal/core/
  types.go           对外类型：TaskSpec / TaskFrame / Event / Snapshot
  ranges.go          已落盘区间账本（合并、求缺口）
  lane.go            通道 = URL × 代理，含熔断状态机
  transport.go       探测与片传输（Content-Range 校验、错误分类）
  task.go            单任务状态、片网格、路径推导、收尾校验
  engine.go          单所有者调度循环、派发、尾部二分、事件广播
  persist.go         断点续传状态文件（异步落盘）
```

## 用法

### 输出契约：默认就是给进程消费的

gdl 从一开始就是**包在别的进程底下**用的，不是给人手动敲的。所以默认输出是机器形态：

```
$ gdl get -d out -o a.bin http://127.0.0.1:8000/a
task 1 completed: 1048576 bytes
all tasks completed
```

| 维度 | 默认行为 | 说明 |
|---|---|---|
| 形态 | 一条一行 | 不用 `\r` 覆盖，重定向到文件也不会互相踩 |
| 颜色 / ANSI | 无 | 不带任何控制序列 |
| 进度 | 无 | 只在状态变化时打一行（开始/完成/失败） |
| 字符集 | 程序文本全 ASCII | 老终端不会乱码 |
| Unicode 数据 | 内部 UTF-8，输出端非 UTF-8 时转义成 `\uXXXX` | 路径、URL 照常处理，只是显示时转义 |
| 错误 | stderr，格式 `error: <kind>: <message>` | `kind` 取自 `dns/tls/protocol/status/timeout/range/size/hash/disk/other` |

**想看进度条**就显式开（且 stdout 必须是终端，重定向时自动退回行输出）：

```powershell
gdl get --progress -d out -o a.bin URL      # 别名 -prog
```

**退出码**是给上层进程用的 API，不要把一切都压在 1：

| 码 | 含义 |
|---|---|
| 0 | 成功 |
| 1 | 其它失败 |
| 2 | 参数/配置错误 |
| 3 | 传输类失败（dns / tls / protocol / status / timeout / range / size） |
| 4 | 磁盘类失败 |
| 5 | 校验不符 |
| 130 | 被中断（Ctrl+C） |

本机工作区带 Low 完整性标签，Go 的默认缓存目录（`%LOCALAPPDATA%\go-build`）写不进去，
所以必须先指到工作区内：

```powershell
$env:GOCACHE='D:\Projects\Deepseek_Harness_Workspace\.gocache'
$env:GOPATH='D:\Projects\Deepseek_Harness_Workspace\.gopath'
$env:GOMODCACHE='D:\Projects\Deepseek_Harness_Workspace\.gopath\pkg\mod'
$env:GOTOOLCHAIN='local'
$go='D:\Apps\Go\bin\go.exe'

& $go test ./... -race        # 测试（多源、断流切换、暂停续传、跨进程续传、seq、预算冲突）
& $go build -o dist\gdl.exe ./cmd\gdl
```

### 构建模式：默认纯 Go，C 平台层显式开启

平台层（`internal/platform`）按构建标签切实现，**默认构建不编译任何 C 代码**：

| 构建 | 平台层实现 | 产物 |
|---|---|---|
| `go build ./cmd/gdl` | 纯 Go（`os.File` + `Truncate`） | 无 cgo 依赖，体积与原来一致；Windows 的 `-mp` 仍降级为直写 |
| `go build -tags dlplat ./cmd/gdl`（需 `CGO_ENABLED=1`） | `internal/platform/csrc` 的 C 库 | Windows 上 `-mp` 是真映射、`-sf` 走 `FileAllocationInfo` |
| `go build -tags dlplat` 且 `CGO_ENABLED=0` | 无 | 启动即 panic（`platform.ErrNeedsCGO`），不静默降级 |

```powershell
# release：剪掉符号表与调试信息
& $go build -trimpath -ldflags="-s -w" -o dist\gdl.exe ./cmd/gdl
# 带 C 平台层（Windows 真映射）
& $go build -trimpath -ldflags="-s -w" -tags dlplat -o dist\gdl.exe ./cmd/gdl
```

`-s -w` 到底去掉了什么（实测过，别想当然）：

| 项 | 还在吗 | 说明 |
|---|---|---|
| panic 栈的**函数名与行号** | **在** | Go 用 `gopclntab` 回溯，`-s -w` 不碰它 |
| 符号表 | 没了 | `go tool nm` 直接报 `no symbols`，部分 profiler / 外部调试器受影响 |
| DWARF 调试信息 | 没了 | gdb / delve 做不了源码级调试 |
| 文件里的绝对路径 | 取决于 `-trimpath` | 与 strip 无关；加了之后栈里显示 `gdl/internal/...` |

所以 release 用 `-s -w`（体积 −31%），需要调试时用不带的版本；
`-trimpath` 是可复现构建，与 strip 是两件事，别混着理解。

```powershell
# 三镜像并行（-mh 打开单资源跨主机）
.\dist\gdl.exe get -d out -o a.bin -px 12 -hpx 4 -mh -rpx 3 `
    https://m1.example.com/a.bin https://m2.example.com/a.bin https://m3.example.com/a.bin

# 任务列表 + 动态规划
.\dist\gdl.exe get -d out -t tasks.json -dp -px 8 -hpx 3

# 顺序流（最稳、启动最快、不支持续传）
.\dist\gdl.exe get -d out -o a.bin -seq URL

# 本地端到端验证（不需要外网）
.\dist\gdl.exe serve -f source.bin -addr 127.0.0.1:18777
.\dist\gdl.exe get -d out -o demo.bin http://127.0.0.1:18777/a http://127.0.0.1:18777/b
```

中断（Ctrl+C）会暂停并写出状态文件；重跑同一条命令即从断点继续。
`-seq` 不写状态，中断即整份重下。

### `-seq` 与 chunked（没有 Content-Length）

对端用 `Transfer-Encoding: chunked` 时没有总长，普通分片模式没法工作
（不知道要切几片、也没法按偏移写）。`-seq` 现在会**自动进入流式模式**：

- 不发 Range，一条 GET 从 0 读到 EOF；
- 边收边写，**收完才把实际字节数当作总长**；
- 断流不续传（`-seq` 本来就不续传），从 0 整份重来，最多 3 次；
- 总长未知期间进度只显示已收字节，完成时才落定 `Total`。

实测：3 MiB 的 chunked 源，`-seq` 下载后 SHA256 与源一致。

多镜像时如果**只有部分源**没有 Content-Length，那些源会被摘除（它们无法参与分片），
但只要还有一条能给长度，任务就照常按分片模式跑。

## 版本与构建变体（`gdl -v`）

同一个二进制会编出两个变体，行为差别不小，所以 `-v` 必须能分辨：

```
$ gdl -v                      # 纯 Go（零 cgo）
gdl 0.1.0-dev
  构建    纯 Go（零 cgo）
          mmap：不可用（要 -mp 真映射，需要用 -tags dlplat 且 CGO_ENABLED=1 构建）
          预分配：Windows 走 syscall 直调，Linux 走 syscall.Fallocate
          优势：交叉编译不需要 C 工具链，单文件即可分发
  Go      go1.27.3
  平台    windows/amd64

$ gdl-cgo -v                  # -tags dlplat
gdl 0.1.0-dev
  构建    cgo + C 平台层（-tags dlplat）
          mmap：可用（映射基址只存在 C 结构体里，Go 侧不做 uintptr 往返）
          预分配：Linux 走 fallocate(FALLOC_FL_KEEP_SIZE)，Windows 走 FileAllocationInfo
          体积：比纯 Go 版大约 1%（strip 后）
  Go      go1.27.3
  平台    windows/amd64
```

变体名与差异说明由 `internal/buildinfo` 的两个构建标签文件提供，
`-v` 只是把它打印出来——所以**不可能出现“说的是一个变体、编的是另一个”**。
## 完整性校验：四种摘要算法

校验只有一个入口：`core.VerifyFile(path, Digest)`，算法在那一层路由；
新增算法只动常量表与长度映射，调用方不用改。

摘要值仍由 `-sha256` 给（字段名是历史包袱，值本身与算法无关），
算法用 `-vh` 指定，或者写进摘要里：

```powershell
gdl get -sha256 <hex> URL                 # 默认 sha256，按长度也能推断出别的算法
gdl get -vh md5      -sha256 <md5hex> URL # 设默认算法
gdl get -vh md5:<hex> URL                 # 算法与摘要一起给
gdl get -sha256 sha1:<hex> URL            # 摘要自带算法名
```

**优先级（从高到低）**：

1. 摘要自带算法名（`sha1:abcd…`，写在 `-vh` 或 `-sha256` 里都算）；
2. `-vh` 给的默认算法；
3. 按摘要长度推断：32→md5、40→sha1、64→sha256、128→sha512。

| 算法 | 摘要长度 |
|---|---|
| MD5 | 32 |
| SHA-1 | 40 |
| SHA-256（默认） | 64 |
| SHA-512 | 128 |

几条约束：

- 显式算法与摘要长度不符（如 `-vh sha512` 配 32 位）直接报错，**不猜**；
- 校验失败是 `error: hash: …`，退出码 **5**（与传输失败 3、磁盘失败 4 区分）；
- 索引文件里的 `sha256` 字段存的就是这个摘要，`-rty` 用它判断「是不是同一份文件」。

### 服务端给的摘要（响应头）

如果服务器在响应头里给了摘要，而调用方没有指定，GDL 会自动采纳它做末尾校验：

| 响应头 | 格式 | 示例 |
|---|---|---|
| `Content-Digest`（RFC 9530，首选） | `algo=:base64:` | `sha-256=:X48E9q…=:` |
| `Repr-Digest`（RFC 9530） | 同上 | |
| `Digest`（RFC 3230，老格式） | `ALGO=base64` | `SHA-256=X48E9q…` |

规则：

- **优先级**：`Content-Digest` > `Repr-Digest` > `Digest`；同一个头里有多个算法时取最强
  （sha512 > sha256 > sha1 > md5）；
- **用户显式给的摘要永远优先**，响应头不会覆盖它；
- 只认 md5/sha1/sha256/sha512；`blake2`、`sha-512/256` 这类不认识的算法**忽略**，
  不会"装作认识"然后校验失败；
- 摘要长度与算法不匹配、base64 解不开的，同样忽略。

这意味着：源只要照 RFC 9530 给出摘要，调用方连 `-sha256` 都不用写，下完自动校验。

只依赖标准库（`crypto/md5`、`crypto/sha1`、`crypto/sha256`、`crypto/sha512`），
没有引入任何第三方依赖。
## 调度模式

三种模式共用同一个数据面（网络 / 写盘 / 校验），只在「派发层怎么算」上分叉。

| | `-seq` | `-fst`（默认） | `-dp` |
|---|---|---|---|
| 并发 | 每资源 1 条顺序流 | 固定规则并行 | 每拍重解并行 |
| 初始化 | 裸 GET 只读响应头，1 个 RTT | **首个 206 就开跑**，其余通道随后接入 | 全探测 + 测速 + 磁盘基线 |
| 运行时改策略 | 否 | 否（规则固定，只在通道集变化时按同公式重算） | 是 |
| 续传 | 拒绝 | 支持 | 支持 |
| 可复现 | 是 | 是 | 否 |

`-fst` 的**快速启动**：探测是流式的，谁先回来谁先启用——拿到第一个 206 就切网格、开文件、开始下载，
其余通道仍然在探测（状态 `probing`，不参与派发），回来后逐条接入；长度不一致的会被摘除。
实测：慢镜像要 900 ms 才回探测时，任务在 **23 ms** 就开跑了。

> 之所以敢这么干：`Content-Range` 的总长校验发生在**写盘之前**，
> 所以一个长度不符的镜像即使晚到，它的第一个片也会被整段拒收，不会污染已下载的数据。

`--faddr`（要求全源可寻址）与 `-seq` 不走快速启动——这两种情况必须等齐全部探测才能下结论。

`-seq` 与 `-fst`/`-dp` **不互斥**：前两者管跨资源调度，`-seq` 管单个资源内部的传输形态。
但 `-seq` 与 `-rpx > 1` / `-rpm > 1` / `-mh` / `--faddr` 冲突（单资源只有一条顺序流，不发 Range）。

### 预算参数

| 参数 | 层 | 默认 | 含义 |
|---|---|---|---|
| `-px` | 全局 | 1024 | 同时在飞的上限 |
| `-pm` | 全局 | 0（不设） | 保底预算；**与 `-dp` 互斥** |
| `-hpx` | 主机 | 64 | 单个出口主机的并发上限 |
| `-hpm` | 主机 | 0（不设） | 单主机保底；>0 时优先用满已分配主机（粘连） |
| `-rpx` | 资源 | 1 | 单资源最多用几台主机 |
| `-rpm` | 资源 | 1 | 单资源最少几台主机，探测后不足即失败 |
| `-mh` | 开关 | 关 | 允许单资源跨主机并行；不写则多 URL 互为**备用** |

这些上限是**信令量，不是预分配**：没有 worker 池，也不会先把 1024 个槽位建出来等着。
只有「有片 + 有可用通道」时才派发一次、才创建一个请求；资源不够时就只用到够为止。
所以 `-px 1024` 在单镜像任务里实际只走 `-hpx 64`，只有主机够多时才用得上全局额度。

「主机」= 出口身份（`代理 + host:port`），不是 URL：同一 CDN 的不同路径算一台，
不同代理算不同主机——限速与封禁都是按出口算的。

### 分配表怎么算

`-fst` 与 `-dp` 共用同一个注水分配器，只有权重不同：

- **`-fst`**：权重 = 吸收上限（能切几片、能开几台主机），不看实测速率 → 可复现；
- **`-dp`**：权重 = 剩余字节 → 注水解 `x∝s`，等价于让所有任务同时完成，
  也就是 makespan 最优（此时 `makespan = Σs/C`，是下界）。

四条实现约束：

1. **吸收上限夹逼**：只剩 500 KiB 的任务给 16 个席位也没用，它切不出 16 片；
2. **整数化用最大余数法**，保证 Σ 恰好等于容量；
3. **不饿死**：容量够时每个有活的任务至少 1；容量不够时按 tick 轮转；
4. **阻尼**：动态模式只在新旧差 ≥2 时改，降额只停派发、不取消在飞请求。

静态模式还有一层 `-pm` 保底：先从池子里给每个任务扣掉 `MinConns`（不超过它的吸收上限），
剩下的容量才按权重分配——这正是 `-pm` 与 `-dp` 互斥的物理含义（先扣后分 / 全池按需）。

### 粘连（`-hpm`）与它的退出条件

`-hpm N` 让派发层优先把连接塞进"已经分配过额度、但还没用满 N 条"的主机，
少开新连接、少握手。但粘连有个副作用：**一台慢主机会被一直优先选中**。

所以粘连额度是**可收回**的：

```
某主机在自己的额度内、连续 2 个采样窗口吞吐低于「本资源最快主机」的 30% → 收回粘连权
恢复到「最快主机」的 50% 以上、连续 2 个窗口 → 归还
```

30% / 50% 两档是迟滞带：单阈值会让一台在临界点附近波动的主机反复被收回又归还，派发跟着抖。
判定只针对**正在干活**（有在飞请求）的主机——空闲主机的速度会衰减到 0，
拿它跟别人比没有意义，而粘连本来就是"先把手头这台的额度用满"。

## 实验：makespan 对比

两个来源：`bench_test.go` 里的确定性**流体模拟**，和一条**真机**端到端对比。

### 流体模拟（确定性，不跑网络）

模型：每席位每秒搬 1 单位，任务按吸收上限吃不下更多，每到有任务完成就重解一次。

| 场景 | 下界 | 我们的分配器 | 「容量全堆给最大文件」 |
|---|---|---|---|
| 大文件只吃得下 1 条连接，另有 2 个中等文件 | 32 | **32** | 48 |

结论有两层：

1. **只要「容量不闲着 + 尊重吸收上限 + 不饿死」，任何 work-conserving 策略都贴着下界**——
   所以不需要为"哪种权重更优"纠结，权重只在整数化和尾部这种离散场合才有差别。
2. 真正会让 makespan 变差的是**把席位分给吃不下席位的任务**：大文件吸收上限是 1，
   你给它 8 个席位，7 个就在空转。

### 真机对比

三台限速服务器（每连接约 4 MiB/s）、三个 4 MiB 任务、全局容量 6：

| 策略 | 用时 | 与下界之比 |
|---|---|---|
| 串行（`-px 1`） | 2.9 s | 5.8× |
| `-fst`（`-px 6`） | 575 ms | 1.15× |
| `-dp`（`-px 6`） | 620 ms | 1.24× |
| 理论下界 `Σs/C` | 500 ms | 1.0× |

这个实验当场抓到一个回归：阻尼规则把 `2→3` 当成"小幅变化"忽略（|Δ|=1），
任务减少后仍按 2 个席位跑，**动态模式白白慢了 14%**。
修法是把"小幅"同时按绝对值和相对值判断，并补了一条 `fixed` 与 `dynamic` 差距不得超过 1.3× 的断言防止回潮。

### 预热（`-dpw`）：实测结论是**默认别开**

`-dpw <窗口>` 只在 `-dp` 下生效，窗口内每个任务只放 1 条连接（用来量稳态速率），
同时后台写 16 MiB + fsync 量一次**磁盘基线**，把磁盘吞吐折算成"能同时喂饱几条连接"。
窗口结束才按计划放量。

它确实按设计工作（窗口内在飞恒为 1，结束后放量），但**收益没有兑现**：

| 场景 | 用时 |
|---|---|
| 3×4 MiB 任务、`-dp`、预热关 | 600 ms |
| 同上、预热 400 ms | 817 ms |

多出来的 217 ms 就是窗口的成本，makespan 一点没变好。原因还是那条流体结论：
**work-conserving 调度下，分配好坏不影响总时间**，所以"把速率量得更准"并不能买到更短的时间。

它的价值只在**探测会骗人**的场合才可能出现：探测只读 64 KiB 的突发速率，
若某个源"开头很快、随后限速"，探测会把它当主力，而 300 ms 的预热能识破。
要不要为这种场景付固定成本，取决于源的质量——所以默认关闭，需要时再开。

### 磁盘反馈（仅 `-dp`）

`WriteAt` 的耗时进 24 桶对数直方图，每拍取 p95：

```
p95 > 50ms → 席位数砍到 3/4（至少 1）
p95 > 20ms → 维持不动
p95 <  8ms → 慢慢加回来（每拍 +2）
```

只降得快、升得慢，是因为页缓存会让前一段写入「快到不像话」，
等脏页逼近水位才开始抖——瞬时值不可信，只能看长窗口的长尾。

## 事件上报（`-pp`）

`-pp <base_url>` 让核心把事件推到 `<base>/events`，三种传输方式互斥：

| 开关 | 传输 | 形态 |
|---|---|---|
| 默认 | 批量 POST | 每 `PushInterval`（200ms）一个 POST，body 是一批 |
| `-ppw` | WebSocket 长连接 | 每批一个文本帧，断线自动重连 |
| `-pps` | HTTP 客户端流式 | 一条长驻 POST，body 是 NDJSON（一行一批） |

`-ppw` 可以配两个参数做保活：

| 参数 | 含义 |
|---|---|
| `-wsp <间隔>` | 每这么久发一次 ping；不给 = 不保活 |
| `-wspt <窗口>` | 发出 ping 后等多久算超时；**不给则等于 `-wsp`** |

判定只有一条：**最近一次 ping 之后必须收到过入站帧**，否则窗口一过就掐连接、下次推送重连。
所以默认（`-wspt` 省略）的含义正好是「pong 必须赶在下一个 ping 之前回来」。

> **`-wspt` 省略时是零容忍**：窗口等于间隔，一次调度抖动就可能误判。
> 生产建议 `-wspt` 给 `2~3 × -wsp`；只有确实想要「下一个 ping 前必须回应」时才省略。

「被回应」按**收到任何入站帧**算——服务端在推数据同样证明链路活着；只想认 pong 的话，
把 `wsConn.lastRecvAt` 改成只记录 `opcode 0xA` 的时刻即可。

### 上报鉴权（`-ppa`）

`-ppa "Authorization: Bearer xxx"` 会附加到**上报请求**上（三种传输都算，WS 是拼进握手请求）：

- 与 `-hds` 分开是刻意的——下载源和上报端的凭证互不相干，混成一个参数等于把下载侧凭据发给上报端；
- 保留头 `Host` / `Content-Length` / `Transfer-Encoding` / `Connection` / `Upgrade` /
  `Sec-WebSocket-Key` / `Sec-WebSocket-Version` 由内核管理，给了直接报错。

### 失败退避

上报失败后按 **250ms → 500ms → 1s → 2s → 4s → 5s（封顶）** 指数退避，**成功一次即复位**。

- 失败时**不再「立刻重试一次」**：同一瞬间的第二次尝试几乎必然同样失败，只是把对方再打一遍；
- **关键事件回队列**（上限 1024，溢出丢最旧的并计入 `dropped`），进度帧直接丢弃（下一拍会重新采到）；
- 退避期间 `flush` 直接返回，不会占线程、不会刷日志。

负载：

```json
{"seq":142,"sentAt":"2026-11-02T...","dropped":0,
 "events":[{"seq":142,"kind":"verify-ok","task":1,"frame":{...},"detail":"<sha256>"}]}
```

事件分两级，**优先级不同的两件事**：

- **关键事件**（`added` / `meta` / `started` / `paused` / `resumed` / `completed` /
  `failed` / `verify-start` / `verify-ok` / `verify-fail` / `error` / `lane-down` / `lane-up`）
  必送，失败重试一次；仍失败就计入 `dropped` 丢弃，**不积压**。
- **进度更新**（`tick`）只保留每个任务最新一条，按批合并。

`error` 事件带 `errKind` 分类，接收端不用解析字符串：

```
dns / tls / protocol / status / timeout / range / size / hash / disk / other
```

三条硬约束：

1. **上报绝不阻塞下载**：`enqueue` 是 O(1) 且不带等待，队列满就丢最旧的并记账；
2. **上报失败不影响下载**：端点不可达时任务照常完成（实测过）；
3. **关停时刷最后一批**：`Close()` 会先 flush 再退出。

## 索引与定点重下（`-idx` / `-es` / `-rty` / `-lst`）（`-idx <路径>` 改位置，`-idx off` 关闭），
记录**每个区间是谁下的**，以及各源的写入量、成功/失败次数、速度与 0~1 的综合评分。

```powershell
gdl get -idx off -o a.bin URL1 URL2        # 不写索引
gdl get -o a.bin -lst                       # 看索引内容
```

`-lst` 输出示例：

```
文件 a.bin  总长 1.00 MiB  更新于 2026-11-13T22:20:00+08:00

#   源                              写入   成功   失败        速度   评分
0   http://m1/a                      512KiB    2      0   6.1 MiB/s   88%
1   http://m2/a                      512KiB    2      1   2.0 MiB/s   62%

区间归属：共 2 段
  源 0：1 段，512 KiB
  源 1：1 段，512 KiB
```

### 只重下坏源写过的部分

```powershell
gdl get -o a.bin -rty -es http://m2/a URL1 URL2
```

`-es` 的源**与普通源同格式**（就是 URL），效果是排除：

1. 被排除的源不再参与本次下载；
2. 配合 `-rty`，索引里记为它们写过的区间会从账本抹掉、重新下载，其余区间保留。

**这是"发现某个镜像坏了之后，只修它污染的部分"的正确做法**——不用整份重下。

三条硬约束：

- **版本绑定**：索引头部记录 `total / sha256`，与本次不符就整份作废（宁可重下，不能拿旧索引改新文件）；
- **归属与账本同粒度**：记的是"实际写进磁盘的字节"，不只是完整片——否则从索引重建账本会漏缺口，导致多下；
- **就地修补**：`-rty` 直接改最终文件（不走 `.part` → rename），文件尺寸对不上则回退整份重下。

索引里的 URL 可能是带签名的，等同凭据——文件权限与输出目录保持一致，别随手分享。

`get` 运行期间会开一个**本地控制端点**：绑 `127.0.0.1` 的随机端口，
把端口与一次性 token 写进 `<状态目录>/gdl-ctl.json`（权限 `0600`），退出即删除。

```powershell
gdl list   -d out          # 任务表：ID / 状态 / 已完成 / 总长 / 速度 / 在飞
gdl pause  -d out 1
gdl resume -d out 1
gdl cancel -d out 1
```

- 选 TCP 而不是命名管道：跨平台、零依赖；
- 安全靠「只绑回环 + token 文件」——同机别的进程即使扫到端口，没有 token 也发不了命令；
- 控制端点是**旁路**：连不上只影响管理命令，不影响下载本身。

实测（24 MiB、限速 3 MB/s）：

```
list   → 1  active  16.00 MiB/24.00 MiB  3.84 MiB/s  在飞 2
pause  → 1  paused  21.03 MiB/24.00 MiB     0 B/s    在飞 0
resume → 1  active  22.50 MiB/24.00 MiB  4.37 MiB/s  在飞 1
完成   → 文件哈希与源一致
```

## 本地源搬运（`-cpy`）

`-cpy <新文件名>`：把输出写到这个新文件，同时**把原文件当本地源**——
能直接从硬盘搬的块就搬过去，只有搬不了的缺口才走网络。

```powershell
gdl get -d out -o orig.bin -cpy copy.bin URL1 URL2
# 读出 out/orig.bin 的块写进 out/copy.bin；orig.bin 不在或尺寸不符 → 直接报错
```

三条约束：

- **不退化成"只改输出位置"**：原文件不存在、或尺寸与远端总长不符，一律报错。
  静默退回会让人以为数据是本地搬的，实际又走了一遍网络；
- **跳过区间**：配合 `-rty -es` 时，被排除源写过的区间不搬，留给网络重下；
- **搬运粒度**：1 MiB 一块，按区间切开写 `WriteAt`，与分片账本同步记账。

实测（2 MiB 文件、本地源已存在）：网络侧只花了探测的那点字节，其余全部从磁盘搬。

## 写路径（`-sf` / `-mp` / `-bio`）

落盘抽成了一层 `writer` 接口（`WriteAt/ReadAt/Sync/Close`），上面三条路径可换，
分片传输、校验、收尾都只认接口：

| 开关 | 做法 | 平台 |
|---|---|---|
| 默认 | 直接 `WriteAt` 到文件 | 全平台 |
| `-sf` | 提前向系统申请整份空间 | Windows 走 `SetFileInformationByHandle(FileAllocationInfo)`；Linux 走 `fallocate`；其它平台静默降级为 `truncate` |
| `-mp` | 文件映射进内存，写入变成内存拷贝 | Unix（`mmap`）默认即可；Windows 需要 `-tags dlplat`（`CreateFileMappingW` + `MapViewOfFile`），默认构建仍降级为直写 |
| `-bio <字节>` | 先攒内存，超限时把**最大连续段**连同相邻块合并成一次大写入 | 全平台 |

几点说明：

- `-bio` 与 `-mp` 互斥，同时给时以 `-bio` 为准（一个在内存里攒、一个直接改映射，混着没有意义）；
- `-bio` 的读路径是**穿透**的：`ReadAt` 会先把覆盖该区间的缓冲刷下去再读，否则校验会读到旧数据；
- `-mp` / `-sf` 的落盘原语由 `internal/platform` 提供：默认构建是纯 Go（映射/预分配报告不支持，
  core 退回各平台原语，行为与以前一致）；`-tags dlplat` 时换成 `internal/platform/csrc` 的 C 库。
  C 代码只在那一个带标签的编译单元里出现，默认产物连 C 编译器都不启动。
- `-mp` 之所以过去在 Windows 上不做，是因为 `MapViewOfFile` 返回 `uintptr`，转成 Go 的 `[]byte`
  必须做 `uintptr → unsafe.Pointer` 往返，`go vet` 判为 possible misuse。现在映射基址只保存在
  C 结构体里（不透明句柄），Go 侧只传字节切片指针让 C 做 `memcpy`，整条 unsafe 往返消失；
  用 `-tags dlplat` 构建后，Windows 上 `-mp` 是真正的映射。

实测（8 MiB、本地源）：`-sf` / `-mp` / `-bio 1048576` 三条路径产物哈希全部一致。

## aria2 RPC 兼容层（`-rpc`）

`get` 运行时可以在指定地址上暴露 **aria2 的 JSON-RPC 协议**，
现成前端（AriaNg、Aria2 Explorer 之类）可以直接接上来，不用为 gdl 单独写 UI。

```powershell
gdl get -d out -o a.bin -rpc 127.0.0.1:6800 URL1 URL2
# aria2 RPC: http://127.0.0.1:6800/jsonrpc
```

加 `-rpc-secret <值>` 就要求首参数带 `token:<值>`，与 aria2 的 `--rpc-secret` 一致。

已实现的方法：

| 方法 | 说明 |
|---|---|
| `aria2.addUri` | 新建任务；认 `dir` / `out` / `split` 三个选项 |
| `aria2.tellStatus` / `tellActive` / `tellWaiting` / `tellStopped` | 查询 |
| `aria2.pause` / `unpause` / `remove`（含 `force*`、`*All`） | 控制 |
| `aria2.getGlobalStat` / `getVersion` / `getSessionInfo` / `getGlobalOption` | 全局信息 |
| `aria2.shutdown` / `forceShutdown` | 停掉所有任务 |
| `system.multicall` | 批量调用 |

两个关键约定：

- **数值字段全是字符串**（`"totalLength":"8388608"`）。这是 aria2 的怪癖，前端依赖它，不能"顺手修正"成数字；
- **gid 直接由任务号生成**（16 位十六进制），不额外维护映射表；重启后同一任务仍是同一 gid。

状态映射：`pending → waiting`、`active → active`、`paused → paused`、
`complete → complete`、`failed → error`、`removed → removed`。
注意暂停的任务在 aria2 语义里属于 **waiting**、不属于 active——前端靠这一条把任务挪到"已暂停"。

实测（限速 8 MiB 源）：

```
getVersion   → {"version":"1.36.0","enabledFeatures":[...]}
getGlobalStat→ {"numActive":"1","downloadSpeed":"0",...}
tellActive   → gid=0000000000000001 status=active
               files[0]=...\out2\b.bin (8388608 bytes)
addUri       → gid=0000000000000002
```

边界：`aria2.addTorrent` / `addMetalink` / BT 相关方法**没有实现**（不是 BT 客户端，也不打算是）。
`Version` 报的是 `1.36.0` 而不是 `gdl`，因为前端按版本号做能力判断——这是兼容伪装，不是我们的真实版本。
## 常驻 daemon（`daemon`）

`get` 是一次性的；`daemon` 挂在那里不走，任务下完也不退出，外部随时能加任务、查状态、控制。

```powershell
gdl daemon -d out -rpc 127.0.0.1:6800 [-rpc-secret <值>] [-px 64] [-hpx 16]
```

起来之后：

```
gdl daemon: 下载目录 ...\out，状态目录 ...\out\.gdl
aria2 RPC: http://127.0.0.1:6800/jsonrpc
控制端点: 127.0.0.1:4279（gdl list / pause / resume / cancel）
```

配合 `-rpc` 就能直接挂 AriaNg 之类的前端用。

**生命周期**

- 前台常驻，不 fork（Windows 上的守护化交给外部工具）；`Ctrl+C` / SIGTERM 退出；
- 退出时**暂停**运行中的任务而不是取消：取消会删 `.part` 并抹掉账本，那就没法续传了；
  暂停只是取消在飞请求、保留已写区间；
- **单实例**：同一状态目录已有实例在跑时直接报错退出。判定复用 `ctl` 的发现文件
  （文件能读 + 端口通 + `list` 有响应），被强杀留下的陈旧文件不会挡住启动。

**重启续传**

状态文件的格式归内核管（`core.Engine.Unfinished()`），daemon 只负责把返回的任务重新
`AddTask` 一遍——内核在 `initTask` 里按「最终路径 + 总长」自动接上旧账本。

实测：1 MiB 任务下到 98,304 字节时退出，重启日志出现
`恢复任务 gid=... 已完成=98304/1048576 字节`，续跑到完成，SHA256 与源一致。

> 元信息还没解析出来（`total<=0`）的任务不会被写进状态文件，这类任务重启后不恢复。
> daemon 退出前会等探测落定（最多 5 秒），窗口外仍可能丢这一类。
## 附加请求头（`-hds`）

`-hds "Name: Value"`，可重复，会附加到探测与每一个分片请求上。

不允许覆盖的保留头（给了直接报错，不静默忽略）：

```
Range  Host  Content-Length  Transfer-Encoding  Connection  Accept-Encoding
```

它们决定「向哪里、要哪一段、怎么传输」——被覆盖会让寻址与分片语义失效。
其余随便加（`Referer`、`Cookie`、`Authorization`、自定义头，
甚至 `User-Agent` 也能覆盖内核默认值）。

### 抽样校验（`-vfs N`）

多源最阴的失败不是"下不动"，而是**长度相同、内容不同**：镜像被替换、CDN 回了个别的版本。
这种事整份 SHA256 只能事后发现，而那时文件已经"下完了"。

`-vfs N` 每完成 N 片抽一段（默认 64 KiB），向**另一条通道**取同一区间逐字节比对：

- 参照通道固定取**通道顺序里的第一条可用者**（也就是第一条 URL），且不校验它自己写的片——
  裁判不参与比赛，结果才可复现；
- 比对**不符 → 判定该源不可信**：摘掉它、取消它在飞的请求、把它写过的所有区间从账本里抹掉，
  全部退回队列由可信源重下。

> 两件事必须同时做，缺一条就会静默卡死：
> **① 取消在飞请求时，那些片必须原样退回队列**（只取消不回队 = 这些区间永远没人下）；
> **② 一致性问题必须兜底**——`pumpTask` 里有一条检查：还有缺口、却没有待下片也没有在飞请求，
> 就立即 `buildPieces` 重建；重建不出东西才报错。
> 第二条是"任何一拍弄丢了分片"这类 bug 的兜底，比修好单一路径更可靠。

单源任务不启用（没有可比的第二方）。

```go
opts := core.DefaultOptions()
opts.Budget = core.DefaultBudget()   // 或从 CLI 参数构造
eng := core.New(opts)
eng.Start(ctx)
id, _ := eng.AddTask(core.TaskSpec{URLs: []string{u1, u2}, Dir: ".", Out: "a.bin", SHA256: h})
snap, ch, cancel, _ := eng.Attach()   // 冷启动锚点：一次全量 + 之后增量
eng.Pause(id) / eng.Resume(id) / eng.Cancel(id)
eng.Wait(ctx, id)                     // 只靠事件，不轮询
```

`Options.TickInterval` 同时是合并窗口与保底心跳（当前实现里 MIN = MAX = 该值）。

## 已实现的语义

| 行为 | 说明 |
|---|---|
| 多源一致 | 探测用 `GET + Range`（不用 HEAD），以 206 的 `Content-Range` 总长为权威；长度不一致的通道直接摘除 |
| 探测量即真实数据 | 探测读到的字节丢弃，不影响账本；避免「测速完再从 0 重下」 |
| 运行中故障切换 | 失败按 `(片, 通道)` 计数，满 3 次该组合永久排除，片换通道重下 |
| 熔断 | 连续失败 3 次或窗口失败率 ≥50% → 摘除；冷却后放一个半开探测，成功才恢复 |
| 致命错误 | 401/403/404/410/416、证书错误 → 立即摘除，不浪费重试 |
| 协议不诚 | 206 的 `Content-Range` 与请求起点不符 → 摘除该通道 |
| 长度变化 | 同一通道报告的总长与已定总长不符 → 任务级失败，避免拼出半个新版本 |
| 尾部提速 | 没有待下片但在飞未满时，挑最大在飞片砍半，喂给空闲通道 |
| 暂停 | 取消在飞请求，**已写字节计入账本**；恢复时按缺口重建片列表，不重下已完成部分 |
| 全通道不可用 | 任务保持 active、速度归零；超过 `BlockTimeout` 才判失败 |
| 续传 | 状态文件只存「已落盘区间」，片由区间与总长重算 |
| 校验 | 给了 `SHA256` 就在收尾时整份校验，失败即任务失败并保留 `.part` |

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

## 许可证

[MIT](LICENSE)
