package core

import (
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// 每个算法都能从裸摘要长度反推出来。
func TestInferHashAlgo(t *testing.T) {
	cases := []struct {
		sum  string
		want HashAlgo
	}{
		{"d41d8cd98f00b204e9800998ecf8427e", AlgoMD5},
		{"da39a3ee5e6b4b0d3255bfef95601890afd80709", AlgoSHA1},
		{"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", AlgoSHA256},
		{strings.Repeat("a", 128), AlgoSHA512},
	}
	for _, c := range cases {
		got, err := InferHashAlgo(c.sum)
		if err != nil {
			t.Fatalf("len=%d: %v", len(c.sum), err)
		}
		if got != c.want {
			t.Errorf("len=%d: 推断成 %s，应为 %s", len(c.sum), got, c.want)
		}
	}
	// 长度对不上任何一个 → 报错，不要猜。
	if _, err := InferHashAlgo(strings.Repeat("a", 50)); err == nil {
		t.Fatal("长度 50 应当报错")
	}
}

// ParseDigest 同时接受 `algo:hex` 与裸摘要。
func TestParseDigest(t *testing.T) {
	d, err := ParseDigest("sha1:da39a3ee5e6b4b0d3255bfef95601890afd80709")
	if err != nil || d.Algo != AlgoSHA1 {
		t.Fatalf("显式算法解析失败: %v %+v", err, d)
	}
	d, err = ParseDigest("d41d8cd98f00b204e9800998ecf8427e")
	if err != nil || d.Algo != AlgoMD5 {
		t.Fatalf("裸摘要应推断成 md5: %v %+v", err, d)
	}
	if d.String() != "md5:d41d8cd98f00b204e9800998ecf8427e" {
		t.Fatalf("String 形态不对: %s", d.String())
	}
	if !(Digest{}).IsZero() {
		t.Fatal("空 Digest 应视为不校验")
	}
	// 算法与长度不符要报错
	if _, err := ParseDigest("sha512:d41d8cd98f00b204e9800998ecf8427e"); err == nil {
		t.Fatal("sha512 配 32 位摘要应报错")
	}
	// 非十六进制要报错
	if _, err := ParseDigest("sha256:zzzz"); err == nil {
		t.Fatal("非 hex 应报错")
	}
}

// 四个算法都必须能真校验通过（空文件的已知摘要）。
func TestVerifyFileAllAlgos(t *testing.T) {
	dir := workDir(t)
	p := filepath.Join(dir, "empty.bin")
	if err := os.WriteFile(p, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		algo HashAlgo
		sum  string
	}{
		{AlgoMD5, hex.EncodeToString(md5Sum(nil))},
		{AlgoSHA1, hex.EncodeToString(sha1Sum(nil))},
		{AlgoSHA256, hex.EncodeToString(sha256Sum(nil))},
		{AlgoSHA512, hex.EncodeToString(sha512Sum(nil))},
	}
	for _, c := range cases {
		if err := VerifyFile(p, Digest{Algo: c.algo, Hex: c.sum}); err != nil {
			t.Errorf("%s 校验空文件失败: %v", c.algo, err)
		}
		// 错值必须报 ErrHashMismatch
		bad := Digest{Algo: c.algo, Hex: strings.Repeat("0", len(c.sum))}
		if err := VerifyFile(p, bad); !errors.Is(err, ErrHashMismatch) {
			t.Errorf("%s 错值应报 ErrHashMismatch，实际 %v", c.algo, err)
		}
	}
}

// 空 Digest 表示不校验。
func TestVerifyFileSkip(t *testing.T) {
	if err := VerifyFile("does-not-exist", Digest{}); err != nil {
		t.Fatalf("空 Digest 不该去读文件: %v", err)
	}
}

func md5Sum(b []byte) []byte    { s := md5.Sum(b); return s[:] }
func sha1Sum(b []byte) []byte   { s := sha1.Sum(b); return s[:] }
func sha256Sum(b []byte) []byte { s := sha256.Sum256(b); return s[:] }
func sha512Sum(b []byte) []byte { s := sha512.Sum512(b); return s[:] }
