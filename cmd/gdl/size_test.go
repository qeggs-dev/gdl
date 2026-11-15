package main

import (
	"strings"
	"testing"
)

// TestParseSize 覆盖 parseSize 的全部正常写法与每一条错误分支：
//   - 无单位 = 字节（含 int64 上限、2^53+1 这类 float64 表示不了的整数）
//   - 短写 B/K/M/G/T/P、SI 的 KB..PB、IEC 的 KiB..PiB 与两字母省写 Ki..Pi
//   - 大小写混写等价、浮点与单位组合、首尾空白
//   - 空串、负号、非数字前缀、未知单位、内部空白、畸形数字、int64 溢出
//
// 所有单位（包括 SI 的 KB）都按 1024 进制，这是本程序的既定取舍。
func TestParseSize(t *testing.T) {
	t.Run("valid", func(t *testing.T) {
		valid := []struct {
			in   string
			want int64
		}{
			// 无单位 = 字节（裸数字）。
			{"0", 0},
			{"1", 1},
			{"512", 512},
			{"4096", 4096},
			{"9223372036854775807", 9223372036854775807}, // int64 上限，必须走整数精确路径
			{"9007199254740993", 9007199254740993},       // 2^53+1，float64 表示不了，验证不丢精度
			{"8191P", 8191 << 50},                        // int64 溢出边界正下方

			// 短写：B 与 K/M/G/T/P，大小写各一遍。
			{"1B", 1},
			{"1b", 1},
			{"512B", 512},
			{"512b", 512},
			{"0B", 0},
			{"4K", 4 << 10},
			{"4k", 4 << 10},
			{"1M", 1 << 20},
			{"1m", 1 << 20},
			{"1G", 1 << 30},
			{"1g", 1 << 30},
			{"1T", 1 << 40},
			{"1t", 1 << 40},
			{"1P", 1 << 50},
			{"1p", 1 << 50},

			// SI 风格：KB/MB/GB/TB/PB，同样是 1024 进制。
			{"4KB", 4 << 10},
			{"4kb", 4 << 10},
			{"4Kb", 4 << 10},
			{"8MB", 8 << 20},
			{"8mb", 8 << 20},
			{"1GB", 1 << 30},
			{"1gb", 1 << 30},
			{"1TB", 1 << 40},
			{"1tb", 1 << 40},
			{"1PB", 1 << 50},
			{"1pb", 1 << 50},

			// IEC 风格：KiB/MiB/GiB/TiB/PiB，大小写混写都等价。
			{"4KiB", 4 << 10},
			{"4kib", 4 << 10},
			{"4KIB", 4 << 10},
			{"4Kib", 4 << 10},
			{"8MiB", 8 << 20},
			{"8mib", 8 << 20},
			{"1GiB", 1 << 30},
			{"1gib", 1 << 30},
			{"1TiB", 1 << 40},
			{"1tib", 1 << 40},
			{"1PiB", 1 << 50},
			{"1pib", 1 << 50},

			// IEC 两字母省写：Ki/Mi/Gi/Ti/Pi。
			{"4Ki", 4 << 10},
			{"4ki", 4 << 10},
			{"8Mi", 8 << 20},
			{"8mi", 8 << 20},
			{"1Gi", 1 << 30},
			{"1gi", 1 << 30},
			{"1Ti", 1 << 40},
			{"1ti", 1 << 40},
			{"1Pi", 1 << 50},
			{"1pi", 1 << 50},

			// 首尾空白：去掉空白后再按上面的语法解析。
			{" 512 ", 512},
			{" 2M ", 2 << 20},
			{"\t4KiB\n", 4 << 10},
			{"\n\t1.5GiB \t\n", 1610612736},

			// 浮点与单位组合，结果四舍五入到整字节。
			{"1.5M", 1572864},
			{"1.5MiB", 1572864},
			{"1.5KiB", 1536},
			{"1.5Ki", 1536},
			{"0.5GiB", 536870912},
			{"0.5G", 536870912},
			{"2.25MB", 2359296},
			{"1.25K", 1280},
			{"0.1K", 102},    // 102.4 → 102
			{"0.001M", 1049}, // 1048.576 → 1049
			{"2.5Ki", 2560},
			{"0.25M", 262144},
			{".5K", 512}, // 允许省略整数部分的写法
		}
		for _, c := range valid {
			got, err := parseSize(c.in)
			if err != nil {
				t.Errorf("parseSize(%q) 报错 %v，期望 %d", c.in, err, c.want)
				continue
			}
			if got != c.want {
				t.Errorf("parseSize(%q) = %d，期望 %d", c.in, got, c.want)
			}
		}
		t.Logf("正例 %d 条", len(valid))
	})

	t.Run("invalid", func(t *testing.T) {
		bad := []struct {
			in      string
			wantErr string
		}{
			// 空串（含纯空白）。
			{"", "empty"},
			{"   ", "empty"},
			{"\t\n ", "empty"},
			{"\u00a0", "empty"},

			// 负号。
			{"-1", "negative"},
			{"-0", "negative"},
			{"-4K", "negative"},
			{"-1.5M", "negative"},
			{"-9223372036854775808", "negative"},

			// 非数字前缀 / 没有数字。
			{"abc", "no leading number"},
			{"M", "no leading number"},
			{"K4", "no leading number"},
			{"Z4K", "no leading number"},
			{"+", "no leading number"},
			{"-", "no leading number"},
			{".", "no leading number"},

			// 未知单位。
			{"4X", "unknown unit"},
			{"1Zeb", "unknown unit"},
			{"1Z", "unknown unit"},
			{"1EB", "unknown unit"}, // 没有 E（exa）
			{"1e3M", "unknown unit"},
			{"4KBB", "unknown unit"},
			{"4BB", "unknown unit"},
			{"4bB", "unknown unit"},
			{"4iB", "unknown unit"},
			{"4Bi", "unknown unit"},
			{"4KiBB", "unknown unit"},

			// 内部空白：数字与单位之间、单位内部都不接受。
			{"4 K", "spaces are not allowed"},
			{"4 K X", "spaces are not allowed"},
			{"4K X", "spaces are not allowed"},
			{"4 M ", "spaces are not allowed"},
			{"4Ki B", "spaces are not allowed"},
			{"4\tK", "spaces are not allowed"},

			// 畸形数字。
			{"1.2.3K", "invalid number"},
			{"1..5K", "invalid number"},
			{"1.5.5M", "invalid number"},
			{"4..K", "invalid number"},
			{"++.5K", "invalid number"},

			// int64 溢出。
			{"9223372036854775808", "overflows int64"},
			{"10000000000000000000", "overflows int64"},
			{"99999999999999999999999999999", "overflows int64"},
			{"8192P", "overflows int64"},
			{"8192PiB", "overflows int64"},
		}
		for _, c := range bad {
			got, err := parseSize(c.in)
			if err == nil {
				t.Errorf("parseSize(%q) = %d，期望报错（%s）", c.in, got, c.wantErr)
				continue
			}
			if !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("parseSize(%q) 错误 = %q，期望包含 %q", c.in, err, c.wantErr)
			}
		}
		t.Logf("反例 %d 条", len(bad))
	})
}
