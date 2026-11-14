#!/usr/bin/env bash
# Linux 侧验收：这些路径在 Windows 上根本跑不到，只能在真 Linux 上验。
#
#   bash scripts/verify-linux.sh
#
# 需要：go（1.22+）、gcc（-race 与 -tags dlplat 都要）、bash。
# 全程只读项目目录、只在临时目录写文件，不联网。

set -u
cd "$(dirname "$0")/.." || exit 1

FAIL=0
say()  { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }
ok()   { printf '  \033[32mPASS\033[0m %s\n' "$*"; }
bad()  { printf '  \033[31mFAIL\033[0m %s\n' "$*"; FAIL=1; }
run()  { # run <描述> <命令...>
  local desc="$1"; shift
  if "$@" >/tmp/gdl-out.txt 2>&1; then
    ok "$desc"
  else
    bad "$desc"
    sed 's/^/      /' /tmp/gdl-out.txt | tail -30
  fi
}

say "环境"
command -v go >/dev/null 2>&1 || { echo "没有 go，请先装 Go ≥ 1.22"; exit 1; }
go version
GOVER=$(go env GOVERSION | sed 's/^go//')
GMIN=$(echo "$GOVER" | cut -d. -f2)
if [ "$GMIN" -lt 22 ] 2>/dev/null; then
  echo "  Go 版本 $GOVER 太旧，本项目要 1.22+（Ubuntu 22.04 自带的 1.18 不行）"
  echo "  装法：sudo snap install go --classic   或从 https://go.dev/dl/ 下 tar 包"
  exit 2
fi
gcc --version 2>/dev/null | head -1 || echo "  （没有 gcc：-race 与 -tags dlplat 会跳过）"
uname -a

say "1. 默认构建（纯 Go，零 cgo）"
export CGO_ENABLED=0
run "go build ./..."   go build ./...
run "go vet ./..."     go vet ./...
run "go test ./..."    go test ./... -count=1

cc_ok=0
gcc --version >/dev/null 2>&1 && cc_ok=1

if [ "$cc_ok" = 1 ]; then
  say "2. 带竞态检测（需要 cgo/gcc）"
  export CGO_ENABLED=1
  run "go test -race ./..." go test ./... -race -count=1

  say "3. 平台层 C 库（-tags dlplat）"
  run "go vet -tags dlplat ./..."              go vet -tags dlplat ./...
  run "go test -tags dlplat ./... -race"       go test -tags dlplat ./... -race -count=1
else
  say "2/3. 跳过 -race 与 dlplat（没有 gcc）"
fi

say "4. Linux 专属：预分配真的分配了空间吗"
# 用平台层开一个 256 MiB 的文件，看 /tmp 所在文件系统的可用空间是否真的减少。
# 只「长度变大」不算数——ftruncate 也会让长度变大，但不占簇。
TMPD=$(mktemp -d)
cat > "$TMPD/main.go" <<'GO'
package main

import (
	"fmt"
	"os"

	"gdl/internal/platform"
)

func main() {
	size := int64(256) << 20
	f, err := platform.Open(os.Args[1], size)
	if err != nil {
		fmt.Println("open:", err)
		os.Exit(1)
	}
	defer f.Close()
	if err := f.Preallocate(size); err != nil {
		fmt.Println("prealloc:", err)
		os.Exit(2)
	}
	fmt.Println("ok")
}
GO
mkdir -p verifytmp && cp "$TMPD/main.go" verifytmp/main.go
BEFORE=$(df -B1 --output=avail "$TMPD" | tail -1 | tr -d ' ')
if [ "$cc_ok" = 1 ]; then
  export CGO_ENABLED=1
  if go run -tags dlplat ./verifytmp "$TMPD/pre.bin" >/tmp/gdl-out.txt 2>&1; then
    AFTER=$(df -B1 --output=avail "$TMPD" | tail -1 | tr -d ' ')
    DELTA=$(( (BEFORE - AFTER) / 1048576 ))
    rm -f "$TMPD/pre.bin"
    # 256 MiB 的文件，可用空间应减少 200 MiB 以上
    if [ "$DELTA" -gt 200 ]; then
      ok "预分配生效：可用空间减少 ${DELTA} MiB"
    else
      bad "预分配没有真正分配：可用空间只减少 ${DELTA} MiB"
    fi
  else
    bad "预分配调用失败"
    sed 's/^/      /' /tmp/gdl-out.txt
  fi
else
  echo "  跳过（没有 gcc）"
fi
rm -rf verifytmp "$TMPD"

say "5. Linux 专属：-mp 是不是真的走了映射"
run "TestDownloadMMap" go test ./internal/core -run 'TestDownloadMMap|TestMmapCapability' -count=1 -v

say "6. 产物体积"
export CGO_ENABLED=0
go build -o /tmp/gdl-dflt ./cmd/gdl   && echo "  默认        $(stat -c%s /tmp/gdl-dflt)"
if [ "$cc_ok" = 1 ]; then
  export CGO_ENABLED=1
  go build -tags dlplat -o /tmp/gdl-cgo ./cmd/gdl && echo "  dlplat      $(stat -c%s /tmp/gdl-cgo)"
  go build -trimpath -ldflags='-s -w' -tags dlplat -o /tmp/gdl-cgo-s ./cmd/gdl && echo "  dlplat+strip $(stat -c%s /tmp/gdl-cgo-s)"
fi
export CGO_ENABLED=0
go build -trimpath -ldflags='-s -w' -o /tmp/gdl-dflt-s ./cmd/gdl && echo "  默认+strip   $(stat -c%s /tmp/gdl-dflt-s)"

say "结论"
if [ "$FAIL" = 0 ]; then
  printf '  \033[32m全部通过\033[0m\n'
else
  printf '  \033[31m有失败项，见上面的 FAIL\033[0m\n'
fi
exit "$FAIL"
