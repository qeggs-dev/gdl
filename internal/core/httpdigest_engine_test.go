package core

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// digestHeader 构造一个 RFC 9530 风格的 Content-Digest 值。
func digestHeader(b []byte) (string, string) {
	sum := sha256.Sum256(b)
	return "sha-256=:" + base64.StdEncoding.EncodeToString(sum[:]) + ":", sha256hex(b)
}

// 服务端给了 Content-Digest、用户没给摘要：应当自动采纳并校验通过。
func TestHeaderDigestAdopted(t *testing.T) {
	data := makeData(256<<10, 11)
	hdr, _ := digestHeader(data)

	tf := &testFile{data: data, chunk: 64 << 10}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Digest", hdr)
		tf.ServeHTTP(w, r)
	}))
	defer srv.Close()

	dir := workDir(t)
	e := New(Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    64 << 10,
		MinPieceSize: 16 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 3 * time.Second,
		BlockTimeout: 20 * time.Second,
		Budget:       DefaultBudget(),
	})
	e.Start(context.Background())
	defer e.Close()

	// 注意：TaskSpec 里**没有** sha256，靠响应头。
	id, err := e.AddTask(TaskSpec{URLs: []string{srv.URL + "/h"}, Dir: dir, Out: "h.bin"})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := e.Wait(ctx, id); err != nil {
		t.Fatalf("应当靠响应头摘要校验通过，实际失败: %v", err)
	}
	assertFile(t, dir+"/h.bin", data)

	e.do(func(eng *Engine) error {
		tk := eng.tasks[id]
		if tk == nil {
			return nil
		}
		if !tk.hasHTTPDigest {
			t.Error("任务应当记下响应头摘要")
		}
		return nil
	})
}

// 服务端给了摘要、但内容被篡改：必须判失败，且类别是校验不符。
func TestHeaderDigestCatchesCorruption(t *testing.T) {
	good := makeData(256<<10, 12)
	bad := append([]byte(nil), good...)
	bad[1000] ^= 0xFF
	hdr, _ := digestHeader(good) // 摘要对应"正确内容"，但发的却是坏内容

	tf := &testFile{data: bad, chunk: 64 << 10}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Digest", hdr)
		tf.ServeHTTP(w, r)
	}))
	defer srv.Close()

	dir := workDir(t)
	e := New(Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    64 << 10,
		MinPieceSize: 16 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 3 * time.Second,
		BlockTimeout: 20 * time.Second,
		Budget:       DefaultBudget(),
	})
	e.Start(context.Background())
	defer e.Close()

	id, err := e.AddTask(TaskSpec{URLs: []string{srv.URL + "/c"}, Dir: dir, Out: "c.bin"})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	err = e.Wait(ctx, id)
	if err == nil {
		t.Fatal("内容与响应头摘要不符，应当失败")
	}
	// 说明：Wait 返回的是任务失败时记录下来的**字符串**，不是原始 error，
	// 所以这里不能用 errors.Is；分类信息在 EvFailed 事件的 ErrKind 上
	// （CLI 用它将退出码定为 5）。
	if !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("失败原因应当是校验不符，实际: %v", err)
	}
}

// 用户显式给了摘要时，响应头的摘要不能覆盖它。
func TestHeaderDigestDoesNotOverrideUser(t *testing.T) {
	data := makeData(128<<10, 13)
	hdr, _ := digestHeader(makeData(128<<10, 99)) // 头里的摘要对应另一份内容

	tf := &testFile{data: data, chunk: 64 << 10}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Digest", hdr)
		tf.ServeHTTP(w, r)
	}))
	defer srv.Close()

	dir := workDir(t)
	e := New(Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    64 << 10,
		MinPieceSize: 16 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 3 * time.Second,
		BlockTimeout: 20 * time.Second,
		Budget:       DefaultBudget(),
	})
	e.Start(context.Background())
	defer e.Close()

	// 用户给的摘要是对的；头里的摘要虽然不匹配，但不该被采用。
	id, err := e.AddTask(TaskSpec{
		URLs: []string{srv.URL + "/u"}, Dir: dir, Out: "u.bin",
		SHA256: sha256hex(data),
	})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := e.Wait(ctx, id); err != nil {
		t.Fatalf("用户摘要应当优先，实际失败: %v", err)
	}
}
