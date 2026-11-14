package core

import (
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"fmt"
	"hash"
	"io"
	"os"
	"strings"
)

// 完整性校验只有**一个入口**：VerifyFile(path, Digest)。
//
// 算法路由集中在 hashFor(名字) 这张表里，新增一个算法要动三处：
// 常量、hashFor 的表项、以及 hexLen 的长度映射。除此之外调用方不用改。

// HashAlgo 是摘要算法。
type HashAlgo uint8

const (
	AlgoSHA256 HashAlgo = iota // 默认
	AlgoSHA512
	AlgoSHA1
	AlgoMD5
)

// hashFor 是唯一的算法路由表：名字 → 构造函数。
var hashFor = map[string]func() hash.Hash{
	"md5":    md5.New,
	"sha1":   sha1.New,
	"sha256": sha256.New,
	"sha512": sha512.New,
}

// algoNames 让 String 与路由表共用一份名字，不会漂移。
func algoNames() []string { return []string{"md5", "sha1", "sha256", "sha512"} }

// String 返回稳定的英文名，CLI 与索引文件都用它。
func (a HashAlgo) String() string {
	switch a {
	case AlgoMD5:
		return "md5"
	case AlgoSHA1:
		return "sha1"
	case AlgoSHA512:
		return "sha512"
	default:
		return "sha256"
	}
}

// New 通过路由表拿一个 hash.Hash；表里没有就退回 sha256。
func (a HashAlgo) New() hash.Hash {
	if f, ok := hashFor[a.String()]; ok {
		return f()
	}
	return sha256.New()
}

// hexLen 是摘要的十六进制长度，用来从摘要本身反推算法。
func (a HashAlgo) hexLen() int {
	switch a {
	case AlgoMD5:
		return 32
	case AlgoSHA1:
		return 40
	case AlgoSHA512:
		return 128
	default:
		return 64
	}
}

// ParseHashAlgo 解析算法名，大小写不敏感，接受 sha-256 之类的别名。
func ParseHashAlgo(s string) (HashAlgo, error) {
	name := strings.ToLower(strings.TrimSpace(s))
	name = strings.ReplaceAll(name, "-", "")
	switch name {
	case "", "sha256":
		return AlgoSHA256, nil
	case "sha512":
		return AlgoSHA512, nil
	case "sha1":
		return AlgoSHA1, nil
	case "md5":
		return AlgoMD5, nil
	}
	return AlgoSHA256, fmt.Errorf("%w: unknown hash algorithm %q (want %s)",
		ErrBadSpec, s, strings.Join(algoNames(), "/"))
}

// Digest 是一个"算法 + 期望值"的组合，校验的唯一输入。
type Digest struct {
	Algo HashAlgo
	Hex  string // 小写十六进制；空表示不校验
}

// IsZero 表示没有要求校验。
func (d Digest) IsZero() bool { return strings.TrimSpace(d.Hex) == "" }

// String 是 `algo:hex` 形式，用于日志与索引。
func (d Digest) String() string {
	if d.IsZero() {
		return ""
	}
	return d.Algo.String() + ":" + strings.ToLower(d.Hex)
}

// ParseDigest 解析用户给的摘要。
//
// 两种写法都接受：
//   - `sha1:abcdef…`（显式算法）
//   - `abcdef…`（裸摘要，按长度推断算法——四种算法的长度互不相同）
func ParseDigest(s string) (Digest, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return Digest{}, nil
	}
	if i := strings.IndexByte(s, ':'); i >= 0 {
		algo, err := ParseHashAlgo(s[:i])
		if err != nil {
			return Digest{}, err
		}
		hexPart := strings.TrimSpace(s[i+1:])
		if err := checkHex(hexPart, algo); err != nil {
			return Digest{}, err
		}
		return Digest{Algo: algo, Hex: strings.ToLower(hexPart)}, nil
	}
	algo, err := InferHashAlgo(s)
	if err != nil {
		return Digest{}, err
	}
	return Digest{Algo: algo, Hex: strings.ToLower(s)}, nil
}

// InferHashAlgo 从摘要长度反推算法。
func InferHashAlgo(digest string) (HashAlgo, error) {
	n := len(strings.TrimSpace(digest))
	for _, a := range []HashAlgo{AlgoMD5, AlgoSHA1, AlgoSHA256, AlgoSHA512} {
		if n == a.hexLen() {
			return a, nil
		}
	}
	return AlgoSHA256, fmt.Errorf("%w: digest length %d matches no supported algorithm (want %v)",
		ErrBadSpec, n, []int{32, 40, 64, 128})
}

// checkHex 确认摘要确实是十六进制且长度与算法匹配。
func checkHex(s string, a HashAlgo) error {
	if len(s) != a.hexLen() {
		return fmt.Errorf("%w: %s digest must be %d hex chars, got %d",
			ErrBadSpec, a, a.hexLen(), len(s))
	}
	if _, err := hex.DecodeString(s); err != nil {
		return fmt.Errorf("%w: digest is not valid hex: %v", ErrBadSpec, err)
	}
	return nil
}

// Verifier 是校验的统一入口内部用的策略接口。
//
// 现在只有"整文件摘要"一种，但把它留成接口，将来加分段哈希或边下边校验时
// 调用方（VerifyFile）不用改签名。
type Verifier interface {
	Verify(path string) error
}

// fileDigestVerifier 按算法算整文件摘要再比对。
type fileDigestVerifier struct{ d Digest }

func (v fileDigestVerifier) Verify(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	h := v.d.Algo.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	got := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(got, v.d.Hex) {
		return fmt.Errorf("%w: %s mismatch: want %s, got %s",
			ErrHashMismatch, v.d.Algo, strings.ToLower(v.d.Hex), got)
	}
	return nil
}

// VerifyFile 是整个项目的**唯一**校验入口：给路径和一个 Digest，算法在这里路由。
func VerifyFile(path string, d Digest) error {
	if d.IsZero() {
		return nil
	}
	return verifierFor(d).Verify(path)
}

// verifierFor 选择校验策略。目前一律整文件摘要；将来要加流式校验就改这里。
func verifierFor(d Digest) Verifier { return fileDigestVerifier{d: d} }

// digestOf 由任务的 spec 得到 Digest：显式算法优先，否则按长度推断。
func digestOf(hexDigest string, explicit HashAlgo) (Digest, error) {
	if strings.TrimSpace(hexDigest) == "" {
		return Digest{}, nil
	}
	inferred, err := InferHashAlgo(hexDigest)
	if err != nil {
		return Digest{}, err
	}
	// 显式指定与长度不符时直接报错，不替用户猜。
	if explicit != AlgoSHA256 && explicit != inferred {
		return Digest{}, fmt.Errorf("%w: digest length looks like %s but %s was requested",
			ErrBadSpec, inferred, explicit)
	}
	return Digest{Algo: inferred, Hex: strings.ToLower(strings.TrimSpace(hexDigest))}, nil
}
