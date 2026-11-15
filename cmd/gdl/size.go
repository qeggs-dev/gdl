package main

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode"
)

// 字节数解析：给 -sft / -alg 这类旗标用。
//
// 语法是 <数字><单位>：数字与单位之间不允许空白（"4M"、"1.5KiB"），
// 但首尾空白会被去掉（" 2M " 等价于 "2M"）。
//
// 数字是十进制整数或浮点；浮点结果四舍五入到整字节（"0.1K" = 102.4 → 102）。
// 负号、空串、非数字前缀、未知单位、int64 溢出都返回错误，由调用方转成退出码 2。
//
// 单位大小写不敏感，认这几组写法（裸数字一律指字节）：
//
//	裸数字 / B                 字节
//	K M G T P                  1024 的幂（短写）
//	KB MB GB TB PB             SI 风格
//	KiB MiB GiB TiB PiB        IEC 风格
//	Ki Mi Gi Ti Pi             IEC 两字母省写
//
// **所有单位一律按 1024 进制换算，包括看起来是 SI 的 KB/MB/GB/TB/PB。**
// 本程序的体积计算（humanBytes、分片、预算）全都按 2 的幂，同一个旗标不能出现
// 两套语义，所以 "1KB" == "1KiB" == "1K" == 1024。
// 不要把它们"修正"成 1000：那会让 -sft 1KB 与 -sft 1KiB 在同一个运行里给出不同的
// 字节数，而且会和页对齐、分片边界这些下游计算对不上。
func parseSize(s string) (int64, error) {
	raw := strings.TrimSpace(s)
	if raw == "" {
		return 0, fmt.Errorf("empty size")
	}

	// 切出数字前缀（十进制数字、正负号、小数点）和单位后缀。
	// 指数写法在这里就走不通：'e' 不是数字字符，"1e3M" 会落到未知单位分支。
	i := 0
	for i < len(raw) && isSizeNumChar(raw[i]) {
		i++
	}
	numPart, unitPart := raw[:i], raw[i:]

	// 单位部分不允许任何空白："4 K"、"4 K X" 都是畸形输入，直接拒绝。
	if strings.IndexFunc(unitPart, unicode.IsSpace) >= 0 {
		return 0, fmt.Errorf("invalid size %q: spaces are not allowed between the number and the unit", s)
	}
	// 先确认有数字，再判负号，这样 "-" / "." 这类会报"没有数字"而不是"负数"。
	if !strings.ContainsAny(numPart, "0123456789") {
		return 0, fmt.Errorf("invalid size %q: no leading number", s)
	}
	// 负号一律拒绝（体积没有负值），"-0"、"-.5" 也按负号处理。
	if strings.HasPrefix(numPart, "-") {
		return 0, fmt.Errorf("size must not be negative: %q", s)
	}

	mult, ok := sizeUnitMultipliers[strings.ToLower(unitPart)]
	if !ok {
		return 0, fmt.Errorf("unknown unit %q in size %q (want B, K/KB/KiB, M/MB/MiB, G/GB/GiB, T/TB/TiB, P/PB/PiB)", unitPart, s)
	}

	// 整数走精确路径：float64 只有 53 位尾数，"9223372036854775807" 这种合法的
	// int64 上限先转 float 会变成 2^63，从而被误判成溢出。
	if n, err := strconv.ParseInt(numPart, 10, 64); err == nil {
		if n > 0 && mult > sizeMaxInt64/n {
			return 0, fmt.Errorf("size %q overflows int64", s)
		}
		return n * mult, nil
	}

	num, err := strconv.ParseFloat(numPart, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid number %q in size %q", numPart, s)
	}
	// 用 >= 2^63 判断溢出，而不是 > int64 上限：float64 里 int64 上限本身就
	// 会被舍入成 2^63，两种写法在浮点上没有区别。
	v := num * float64(mult)
	if math.IsInf(v, 0) || math.IsNaN(v) || v >= sizeMaxInt64AsFloat {
		return 0, fmt.Errorf("size %q overflows int64", s)
	}
	return int64(math.Round(v)), nil
}

const (
	// sizeMaxInt64 是 int64 的上限，用于整数路径的乘法溢出判断。
	sizeMaxInt64 int64 = 1<<63 - 1
	// sizeMaxInt64AsFloat 是 2^63：float64 能表示、但已经放不进 int64 的第一个值。
	sizeMaxInt64AsFloat = float64(1 << 63)
)

// isSizeNumChar 报告 c 是否属于数字前缀：十进制数字、正负号、小数点。
func isSizeNumChar(c byte) bool {
	return (c >= '0' && c <= '9') || c == '.' || c == '+' || c == '-'
}

// 1024 的幂，单位换算的唯一来源。
const (
	sizeByte int64 = 1
	sizeKiB  int64 = sizeByte << 10
	sizeMiB  int64 = sizeByte << 20
	sizeGiB  int64 = sizeByte << 30
	sizeTiB  int64 = sizeByte << 40
	sizePiB  int64 = sizeByte << 50
)

// sizeUnitMultipliers 把（小写）单位后缀映射到倍数。表里每一条都是 1024 的幂：
// KB/MB/GB/TB/PB 与 KiB/MiB/GiB/TiB/PiB 刻意等价，原因见 parseSize 的注释。
var sizeUnitMultipliers = map[string]int64{
	"":  sizeByte,
	"b": sizeByte,

	"k":   sizeKiB,
	"kb":  sizeKiB,
	"ki":  sizeKiB,
	"kib": sizeKiB,

	"m":   sizeMiB,
	"mb":  sizeMiB,
	"mi":  sizeMiB,
	"mib": sizeMiB,

	"g":   sizeGiB,
	"gb":  sizeGiB,
	"gi":  sizeGiB,
	"gib": sizeGiB,

	"t":   sizeTiB,
	"tb":  sizeTiB,
	"ti":  sizeTiB,
	"tib": sizeTiB,

	"p":   sizePiB,
	"pb":  sizePiB,
	"pi":  sizePiB,
	"pib": sizePiB,
}
