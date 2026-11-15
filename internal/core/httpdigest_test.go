package core

import (
	"encoding/base64"
	"os"
	"testing"
)

// sha256 of "" 是 e3b0c442...；用它的 base64 作为标准样本。
const (
	emptySHA256B64 = "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="
	emptySHA256Hex = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
)

func TestParseDigestHeaderFormats(t *testing.T) {
	cases := []struct {
		name string
		hdr  string
		want HashAlgo
		hex  string
	}{
		{"RFC9530 冒号写法", "sha-256=:" + emptySHA256B64 + ":", AlgoSHA256, emptySHA256Hex},
		{"RFC3230 裸 base64", "SHA-256=" + emptySHA256B64, AlgoSHA256, emptySHA256Hex},
		{"小写算法名", "sha256=:" + emptySHA256B64 + ":", AlgoSHA256, emptySHA256Hex},
		// md5 of "" 是 d41d8cd98f00b204e9800998ecf8427e
		{"md5", "md5=:1B2M2Y8AsgTpgAmY7PhCfg==:", AlgoMD5, "d41d8cd98f00b204e9800998ecf8427e"},
	}
	for _, c := range cases {
		got, ok := parseDigestHeader(c.hdr)
		if !ok {
			t.Errorf("%s: 没解析出来", c.name)
			continue
		}
		if got.Algo != c.want || got.Hex != c.hex {
			t.Errorf("%s: 得到 %s:%s，期望 %s:%s", c.name, got.Algo, got.Hex, c.want, c.hex)
		}
	}
}

// 同一个头里多个算法：取最强的（sha512 > sha256 > sha1 > md5）。
func TestParseDigestHeaderPicksStrongest(t *testing.T) {
	hdr := "md5=:1B2M2Y8AsgTpgAmY7PhCfg==:, sha-256=:" + emptySHA256B64 + ":"
	got, ok := parseDigestHeader(hdr)
	if !ok || got.Algo != AlgoSHA256 {
		t.Fatalf("应当挑 sha256，实际 %v %s", ok, got.Algo)
	}
}

// 不认识的算法、坏 base64、长度对不上的，一律忽略而不是误用。
func TestParseDigestHeaderRejects(t *testing.T) {
	bad := []string{
		"",
		"sha-512/256=:AAAA:",
		"blake2=:AAAA:",
		"sha-256=:not*base64!:",
		"sha-256=:AAAA:",   // 长度不对
		"sha-256=" + base64.StdEncoding.EncodeToString([]byte("short")),
		"garbage",
		"=:AAAA:",
	}
	for _, h := range bad {
		if d, ok := parseDigestHeader(h); ok {
			t.Errorf("%q 不该被接受，却得到 %s:%s", h, d.Algo, d.Hex)
		}
	}
}

// 头优先级：Content-Digest 比 Digest 优先。
func TestDigestFromHeaderPriority(t *testing.T) {
	h := map[string][]string{
		"Digest":         {"md5=:1B2M2Y8AsgTpgAmY7PhCfg==:"},
		"Content-Digest": {"sha-256=:" + emptySHA256B64 + ":"},
	}
	got, ok := digestFromHeader(h)
	if !ok || got.Algo != AlgoSHA256 {
		t.Fatalf("应当优先用 Content-Digest，实际 %v %s", ok, got.Algo)
	}
}

// 我们自己算出来的摘要必须和头里给的一致（用的是同一份数据的已知摘要）。
func TestVerifyFileWithHeaderDigest(t *testing.T) {
	dir := workDir(t)
	p := dir + "/empty.bin"
	if err := os.WriteFile(p, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	d, ok := parseDigestHeader("sha-256=:" + emptySHA256B64 + ":")
	if !ok {
		t.Fatal("解析失败")
	}
	if err := VerifyFile(p, d); err != nil {
		t.Fatalf("空文件应当通过 sha256 校验: %v", err)
	}
}
