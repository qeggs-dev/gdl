# gdl

多来源分片下载内核：把同一份文件的多个镜像地址合起来并行下载，按实测速度动态分配连接预算。
单文件、零第三方依赖、不需要安装。

```powershell
gdl get -mh -rpx 3 https://a.example.com/f.iso https://b.example.com/f.iso -sha256 <hex>
```

## 能力

- **多源并行**：多条镜像同时干活（`-mh -rpx N`），按实测吞吐分配连接；单源不可用时自动降级
- **分片与续传**：任意大小分片并行下载，中断（Ctrl+C）后重跑同一命令即接着下
- **完整性校验**：MD5 / SHA-1 / SHA-256 / SHA-512，也支持服务端在响应头里给的摘要（RFC 9530 / RFC 3230）
- **机器可读输出**：默认逐行、纯 ASCII、无进度条；分类退出码，便于被其它进程调用
- **事件推送**：HTTP 批量、HTTP 流式（NDJSON）、WebSocket 三种方式实时上报进度与状态
- **兼容 aria2**：`daemon` 子命令暴露 aria2 JSON-RPC，可直接接 AriaNg 一类前端
- **零依赖**：纯 Go 构建，发布的 exe 解压即用

## 安装

**直接使用**：解压发布包，得到 `gdl.exe` 即可运行（Windows amd64）。

**从源码构建**：

```powershell
$env:GOCACHE='D:\Projects\Deepseek_Harness_Workspace\.gocache'  # 本机沙箱需要
$env:GOTOOLCHAIN='local'
go build -trimpath -ldflags="-s -w" -o dist\gdl.exe ./cmd/gdl        # 纯 Go，推荐
go build -tags dlplat -o dist\gdl-cgo.exe ./cmd/gdl                  # 带 C 平台层（真 mmap）
```

默认构建不编译任何 C 代码；`-tags dlplat` 才启用平台层（需要 `CGO_ENABLED=1`）。

## 快速开始

```powershell
# 单个地址，存到当前目录
gdl get https://example.com/f.zip

# 多条镜像并行 + 校验
gdl get -mh -rpx 3 -sha256 <64位hex> `
  https://a.example.com/f.zip https://b.example.com/f.zip https://c.example.com/f.zip

# 批量任务
gdl get -t tasks.json -d D:\Downloads
```

中断后重跑同一条命令即可续传；`-seq` 模式除外（它不支持续传）。

## 文档

| 文档 | 内容 |
|---|---|
| [docs/usage.md](docs/usage.md) | 全部命令行参数、输出契约、退出码、任务列表格式、事件上报、索引与定点重下 |
| [docs/configuration.md](docs/configuration.md) | 调度模式与预算分配、写路径、aria2 RPC、常驻 daemon、构建变体 |
| [docs/boundaries.md](docs/boundaries.md) | 已知限制、本机环境相关的坑、产物位置 |
| [docs/verification.md](docs/verification.md) | makespan 实验与实测结论 |
| [docs/architecture.md](docs/architecture.md) | 设计主线：单所有者调度、区间账本、事件分类 |

## 设计要点

见 [docs/architecture.md](docs/architecture.md)：单所有者调度、片直写最终文件、
片数远多于并发数、事件分两类。

## 许可证

MIT，见 [LICENSE](LICENSE)。Copyright (c) 2026 Qeggs。
