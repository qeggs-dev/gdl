package core

import (
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"strings"
)

// 服务器自己给出的摘要（响应头），用来在用户没提供摘要时校验完整性。
//
// 支持两种格式：
//   - RFC 9530 `Content-Digest` / `Repr-Digest`：结构化字段，值是 `:base64:`
//     （冒号是字节序列的定界符，不是 base64 的一部分）
//   - RFC 3230 `Digest`：老格式，值直接是 base64
//
// 两种都能出现多个算法，用逗号分隔，例如：
//   Content-Digest: sha-256=:X48E9q...=:, sha-512=:nvLP...
//   Digest: SHA-256=X48E9q..., MD5=...
//
// 我们只认四种算法里能对上号的（md5/sha1/sha256/sha512），
// 其余（如 sha-512/256、blake2）直接忽略——不认识就不要装作认识。

// digestFromHeader 从响应头里挑一个我们能用的摘要。
//
// 优先级：Content-Digest（RFC 9530，语义最明确）> Repr-Digest > Digest（老格式）。
// 同一头里出现多个算法时，取强度最高的那个（sha512 > sha256 > sha1 > md5）。
func digestFromHeader(h http.Header) (Digest, bool) {
	for _, name := range []string{"Content-Digest", "Repr-Digest", "Digest"} {
		v := h.Get(name)
		if v == "" {
			continue
		}
		if d, ok := parseDigestHeader(v); ok {
			return d, true
		}
	}
	return Digest{}, false
}

// parseDigestHeader 解析一个摘要响应头的值。
func parseDigestHeader(v string) (Digest, bool) {
	var best Digest
	found := false
	for _, part := range strings.Split(v, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		eq := strings.IndexByte(part, '=')
		if eq <= 0 {
			continue
		}
		algoName := strings.TrimSpace(part[:eq])
		val := strings.TrimSpace(part[eq+1:])

		// RFC 9530 的字节序列写法：:base64:
		if len(val) >= 2 && strings.HasPrefix(val, ":") && strings.HasSuffix(val, ":") {
			val = val[1 : len(val)-1]
		}
		// 不是 base64 的东西（参数、未知编码）一律跳过。
		raw, err := base64.StdEncoding.DecodeString(val)
		if err != nil {
			raw, err = base64.RawStdEncoding.DecodeString(val)
			if err != nil {
				continue
			}
		}
		algo, ok := algoFromHeaderName(algoName)
		if !ok {
			continue
		}
		// 长度必须与算法匹配，否则说明这个头不是我们以为的语义。
		if len(raw) != algo.hexLen()/2 {
			continue
		}
		d := Digest{Algo: algo, Hex: hex.EncodeToString(raw)}
		if !found || algoRank(d.Algo) > algoRank(best.Algo) {
			best, found = d, true
		}
	}
	return best, found
}

// algoFromHeaderName 把响应头里的算法名映射成枚举。
// 头里通常写 `sha-256`，也有写 `sha256` 的，都认。
func algoFromHeaderName(s string) (HashAlgo, bool) {
	n := strings.ToLower(strings.TrimSpace(s))
	n = strings.ReplaceAll(n, "-", "")
	switch n {
	case "md5":
		return AlgoMD5, true
	case "sha1":
		return AlgoSHA1, true
	case "sha256":
		return AlgoSHA256, true
	case "sha512":
		return AlgoSHA512, true
	}
	return AlgoSHA256, false
}

// algoRank 用来在同一个头里挑"最强"的算法。
func algoRank(a HashAlgo) int {
	switch a {
	case AlgoSHA512:
		return 4
	case AlgoSHA256:
		return 3
	case AlgoSHA1:
		return 2
	default:
		return 1
	}
}
