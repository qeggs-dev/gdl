# 用法与参数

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


## 常驻模式与 WS 动态下发任务

### 常驻：`-ne` / `-dm` / `--no-exit` / `--daemon`

四个写法等价，作用相同：**任务全部完成后不退出**，继续等待新任务，直到被 Ctrl+C 中断。

```powershell
# 纯监听：不给任何初始任务，只等对端下发
gdl get -ne -pp http://127.0.0.1:9000 -ppw -d D:\dl

# 也可以先给任务，跑完后继续挂着
gdl get -ne -pp http://127.0.0.1:9000 -ppw -d D:\dl <URL>
```

- 空转时会打印一行 `idle: all tasks finished, waiting for new ones (Ctrl+C to exit)`；
- 新任务是经 **WS 下发** 或 **本地控制端点**（`gdl list/pause/resume/cancel` 那一套）加入的；
- `--daemon` 与 `daemon` 子命令不是一回事：前者让当前 `get` 会话不退出，后者是常驻服务进程并暴露 aria2 RPC。

### WS 下发任务的报文

服务端在 `<base>/events` 建立 WebSocket 之后，可以随时下发**文本帧**。三种形态都接受：

```json
{"type":"add","tasks":[{"urls":["https://a/x.zip"],"out":"x.zip"}]}
{"tasks":[{"url":"https://a/x.zip"}]}
[{"urls":["https://a/x.zip","https://b/x.zip"]}]
```

单任务简写也认：

```json
{"url":"https://a/x.zip","out":"x.zip"}
```

`tasks[]` 里每个对象的字段与 `-t` 任务列表完全相同：
`url` / `urls` / `proxies` / `dir` / `out` / `sha256` / `concurrency` / `pieceSize`。

**优先级**：条目里的字段 > 命令行给的默认值（`-d`、`-o`、`-sha256`、`-s`、`-c`、`-p`）。

收到之后的输出：

```
task 1 added by remote
task 1 adopted (already running)      # 若任务抢在监听器就绪之前已开始
task 1: 2097152 bytes to fetch
task 1 completed: 2097152 bytes
```

**不接受的报文**：未知 `type`（目前只认 `add`）、`tasks` 不是数组、非法 JSON，
都会在 stderr 输出 `error: other: inbound packet rejected: ...` 并忽略该帧，不影响已连接。

**连接策略**：启用入站（`-ne` + `-ppw`）时，进程启动就主动建立 WS 连接，
不等第一条事件——否则空载时没有可上报的事件，对端也无从下发。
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
