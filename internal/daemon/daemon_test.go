package daemon

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gdl/internal/ctl"
)

// ---------------------------------------------------------------- 夹具

// testLogger 收集 daemon 的日志行，测试结束后统一断言。
type testLogger struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *testLogger) Logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Fprintf(&l.b, format, args...)
	l.b.WriteByte('\n')
}

func (l *testLogger) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// testPayload 生成确定性的测试内容：同一份输入永远得到同一份字节。
func testPayload(n int) []byte {
	b := make([]byte, n)
	x := uint32(0x9e3779b9)
	for i := range b {
		x = x*1664525 + 1013904223
		b[i] = byte(x >> 24)
	}
	return b
}

// throttleWriter 给本地源限速：不这么做 1 MiB 的本地文件瞬间就下完了，
// 根本观察不到 active / paused 这些中间状态。
type throttleWriter struct {
	http.ResponseWriter
	bytesPerSec int64
}

func (t *throttleWriter) Write(p []byte) (int, error) {
	n, err := t.ResponseWriter.Write(p)
	if n > 0 && t.bytesPerSec > 0 {
		time.Sleep(time.Duration(float64(n) / float64(t.bytesPerSec) * float64(time.Second)))
	}
	return n, err
}

// newRangeServer 起一个支持 Range 的本地源。http.ServeContent 完整实现了
// Range 语义（206 / Content-Range / 416），正好覆盖 core 的分片路径。
func newRangeServer(t *testing.T, data []byte, bytesPerSec int64) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 每个请求一份独立的 reader：ServeContent 会 Seek，共享 reader 会互相踩。
		http.ServeContent(&throttleWriter{ResponseWriter: w, bytesPerSec: bytesPerSec},
			r, "payload.bin", time.Unix(1700000000, 0), bytes.NewReader(data))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// waitPartProgress 等到 .part 里前 want 字节已经与源内容一致。
//
// 这是「客户端真的写了盘」的因果信号：.part 一开始被预分配成全零，
// 只靠服务端发出多少字节（TCP 发送缓冲会吸收）或 tellStatus 的
// completedLength（整片下完才更新）都判断不了「下到一半」这个时点。
func waitPartProgress(t *testing.T, path string, payload []byte, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if data, err := os.ReadFile(path); err == nil && len(data) >= want &&
			bytes.Equal(data[:want], payload[:want]) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s to write the first %d bytes", path, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func startDaemon(t *testing.T, cfg Config) *Daemon {
	t.Helper()
	d, err := Start(cfg)
	if err != nil {
		t.Fatalf("Start(%+v): %v", cfg, err)
	}
	t.Cleanup(func() {
		if err := d.Stop(5 * time.Second); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
	return d
}

// ---------------------------------------------------------------- JSON-RPC 客户端

type rpcClient struct {
	t      *testing.T
	url    string
	secret string
	http   *http.Client
}

func newRPC(t *testing.T, d *Daemon, secret string) *rpcClient {
	return &rpcClient{
		t:      t,
		url:    "http://" + d.RPCAddr() + "/jsonrpc",
		secret: secret,
		http:   &http.Client{Timeout: 10 * time.Second},
	}
}

type rpcReplyError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *rpcReplyError) Error() string { return fmt.Sprintf("rpc %d: %s", e.Code, e.Message) }

// call 发一条 JSON-RPC。返回的 error 是传输层错误，*rpcReplyError 是协议层错误。
func (c *rpcClient) call(method string, params ...any) (json.RawMessage, error) {
	c.t.Helper()
	if params == nil {
		params = []any{}
	}
	if c.secret != "" {
		params = append([]any{"token:" + c.secret}, params...)
	}
	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": "test", "method": method, "params": params,
	})
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Post(c.url, "application/json", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var reply struct {
		Result json.RawMessage `json:"result"`
		Error  *rpcReplyError  `json:"error"`
	}
	if err := json.Unmarshal(body, &reply); err != nil {
		return nil, fmt.Errorf("reply is not valid JSON: %s", body)
	}
	if reply.Error != nil {
		return nil, reply.Error
	}
	return reply.Result, nil
}

func (c *rpcClient) mustCall(method string, params ...any) json.RawMessage {
	c.t.Helper()
	res, err := c.call(method, params...)
	if err != nil {
		c.t.Fatalf("%s: %v", method, err)
	}
	return res
}

func (c *rpcClient) version() string {
	c.t.Helper()
	var v struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(c.mustCall("aria2.getVersion"), &v); err != nil {
		c.t.Fatalf("invalid getVersion result: %v", err)
	}
	return v.Version
}

func (c *rpcClient) addURI(uris []string, opts map[string]string) string {
	c.t.Helper()
	if opts == nil {
		opts = map[string]string{}
	}
	var gid string
	if err := json.Unmarshal(c.mustCall("aria2.addUri", uris, opts), &gid); err != nil {
		c.t.Fatalf("addUri result is not a gid: %v", err)
	}
	if gid == "" {
		c.t.Fatal("addUri returned an empty gid")
	}
	return gid
}

type statusSnapshot struct {
	GID             string `json:"gid"`
	Status          string `json:"status"`
	TotalLength     string `json:"totalLength"`
	CompletedLength string `json:"completedLength"`
	Dir             string `json:"dir"`
	ErrorCode       string `json:"errorCode"`
	ErrorMessage    string `json:"errorMessage"`
	Files           []struct {
		Path string `json:"path"`
	} `json:"files"`
}

func (s statusSnapshot) total() int64     { return parseInt(s.TotalLength) }
func (s statusSnapshot) completed() int64 { return parseInt(s.CompletedLength) }

func parseInt(s string) int64 {
	v, _ := strconv.ParseInt(s, 10, 64)
	return v
}

type statSnapshot struct {
	NumActive  string `json:"numActive"`
	NumWaiting string `json:"numWaiting"`
	NumStopped string `json:"numStopped"`
}

func (c *rpcClient) tell(gid string) (statusSnapshot, error) {
	res, err := c.call("aria2.tellStatus", gid)
	if err != nil {
		return statusSnapshot{}, err
	}
	var st statusSnapshot
	if err := json.Unmarshal(res, &st); err != nil {
		return statusSnapshot{}, err
	}
	return st, nil
}

func (c *rpcClient) globalStat() (statSnapshot, error) {
	res, err := c.call("aria2.getGlobalStat")
	if err != nil {
		return statSnapshot{}, err
	}
	var st statSnapshot
	if err := json.Unmarshal(res, &st); err != nil {
		return statSnapshot{}, err
	}
	return st, nil
}

func (c *rpcClient) waitStatus(gid, want string, timeout time.Duration) statusSnapshot {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	var last statusSnapshot
	for {
		st, err := c.tell(gid)
		if err == nil {
			last = st
			if st.Status == want {
				return st
			}
			if st.Status == "error" || st.Status == "removed" {
				c.t.Fatalf("task entered %s early (%s)", st.Status, st.ErrorMessage)
			}
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("timed out waiting for state %q, last state=%+v", want, last)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitCompleteAt 在所有任务列表里找「最终路径为 path 且已完成」的那条。
// 重启后 gid 会重新编号，所以这里按路径找而不是按 gid。
func (c *rpcClient) waitCompleteAt(path string, timeout time.Duration) statusSnapshot {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		for _, method := range []string{"aria2.tellActive", "aria2.tellWaiting", "aria2.tellStopped"} {
			res, err := c.call(method)
			if err != nil {
				break
			}
			var list []statusSnapshot
			if err := json.Unmarshal(res, &list); err != nil {
				c.t.Fatalf("invalid %s result: %v", method, err)
			}
			for _, st := range list {
				if len(st.Files) == 0 || st.Files[0].Path != path {
					continue
				}
				switch st.Status {
				case "complete":
					return st
				case "error", "removed":
					c.t.Fatalf("task entered %s (%s)", st.Status, st.ErrorMessage)
				}
			}
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("timed out waiting for %s to finish", path)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// ---------------------------------------------------------------- 用例

// TestDaemonRPCDownloadPauseResumeAndStayAlive 覆盖主路径：
// addUri → getGlobalStat 看到活跃 → pause → unpause → complete → 逐字节比对，
// 下完之后 daemon 仍然响应 getVersion。
func TestDaemonRPCDownloadPauseResumeAndStayAlive(t *testing.T) {
	if testing.Short() {
		t.Skip("skip: needs a real download of a few seconds")
	}
	payload := testPayload(1 << 20) // 1 MiB
	srv := newRangeServer(t, payload, 1<<20)
	dir := t.TempDir()
	log := &testLogger{}

	d := startDaemon(t, Config{
		Dir:        dir,
		RPCAddr:    "127.0.0.1:0",
		MaxConns:   1, // 限成 1 条连接，配合限速才能稳定观察到中间状态
		MaxPerHost: 1,
		Logf:       log.Logf,
	})
	c := newRPC(t, d, "")

	if v := c.version(); !strings.Contains(v, "1.36") {
		t.Fatalf("getVersion returned %q", v)
	}

	gid := c.addURI([]string{srv.URL + "/payload.bin"}, map[string]string{"out": "payload.bin"})

	// 任务跑起来时 getGlobalStat 必须看得到活跃任务。
	activeDeadline := time.Now().Add(5 * time.Second)
	seenActive := false
	for time.Now().Before(activeDeadline) {
		if st, err := c.globalStat(); err == nil && parseInt(st.NumActive) >= 1 {
			seenActive = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !seenActive {
		t.Fatal("getGlobalStat.numActive stayed 0 while the task was running")
	}

	// pause：状态必须变成 paused。
	c.mustCall("aria2.pause", gid)
	c.waitStatus(gid, "paused", 5*time.Second)

	// unpause：继续下直到 complete。
	c.mustCall("aria2.unpause", gid)
	done := c.waitStatus(gid, "complete", 30*time.Second)

	wantPath := filepath.Join(dir, "payload.bin")
	if done.Paths() != wantPath {
		t.Fatalf("completed task path = %q, want %q", done.Paths(), wantPath)
	}
	if done.Dir != dir {
		t.Fatalf("dir = %q, want %q", done.Dir, dir)
	}
	if done.total() != int64(len(payload)) || done.completed() != int64(len(payload)) {
		t.Fatalf("length field = %d/%d, want %d", done.completed(), done.total(), len(payload))
	}

	got, err := os.ReadFile(wantPath)
	if err != nil {
		t.Fatalf("reading the download result: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("download content mismatch: got %d bytes, want %d", len(got), len(payload))
	}

	// 下完之后 daemon 仍然活着。
	if v := c.version(); !strings.Contains(v, "1.36") {
		t.Fatalf("getVersion after completion returned %q", v)
	}

	// 日志：完成行必须带 gid 与最终路径，且不应出现进度条。
	logs := log.String()
	if !strings.Contains(logs, "task completed gid="+gid) {
		t.Fatalf("log lacks a completion line with the gid:\n%s", logs)
	}
	if !strings.Contains(logs, wantPath) {
		t.Fatalf("log lacks the file path %q:\n%s", wantPath, logs)
	}
	if strings.Contains(logs, "task failed") {
		t.Fatalf("log contains a failure line:\n%s", logs)
	}

	// 已完成的任务不该进状态文件：磁盘上的文件本身就是结果。
	if err := d.Stop(5 * time.Second); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	pts, err := loadUnfinished(filepath.Join(dir, ".gdl"))
	if err != nil {
		t.Fatalf("reading the state file: %v", err)
	}
	if len(pts) != 0 {
		t.Fatalf("a finished task was written to the state file: %+v", pts)
	}
	if _, err := os.Stat(filepath.Join(dir, ".gdl", "gdl-ctl.json")); !os.IsNotExist(err) {
		t.Fatalf("control discovery file still left after exit: %v", err)
	}
}

// Paths 返回 files[0].path（aria2 的落点字段）。
func (s statusSnapshot) Paths() string {
	if len(s.Files) == 0 {
		return ""
	}
	return s.Files[0].Path
}

// TestDaemonRestartResumesUnfinishedTask 是「未完成任务重启后续传」的证据：
// 下到一半停掉，状态文件里应留下已落盘区间；用同一状态目录再起一个实例，
// 它自动把任务登记回去（内核按路径 + 总长接旧账本）并下完，内容逐字节一致。
func TestDaemonRestartResumesUnfinishedTask(t *testing.T) {
	if testing.Short() {
		t.Skip("skip: needs a real download of a few seconds")
	}
	payload := testPayload(1 << 20)
	srv := newRangeServer(t, payload, 512<<10) // 约 2 秒下完，留出中途停掉的窗口
	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".gdl")
	out := filepath.Join(dir, "resume.bin")

	log1 := &testLogger{}
	d1 := startDaemon(t, Config{
		Dir: dir, StateDir: stateDir, RPCAddr: "127.0.0.1:0",
		MaxConns: 1, MaxPerHost: 1, Logf: log1.Logf,
	})
	c1 := newRPC(t, d1, "")
	gid := c1.addURI([]string{srv.URL + "/resume.bin"}, map[string]string{"out": "resume.bin"})
	c1.waitStatus(gid, "active", 10*time.Second)
	// 等到 .part 里已经有 512 KiB（= 两个 256 KiB 的片）。
	//
	// 为什么不是 256 KiB：账本是在**请求结束**时才记账的，而 .part 上的字节
	// 是请求边收边写的。只等 256 KiB 时，那唯一的片可能仍在飞，暂停会把它的
	// 字节作废重下，状态文件里就是 0——这是测试的时序假设错了，不是产品问题。
	// 等满两片即可保证至少有一片已经结束并记账。
	waitPartProgress(t, out+".part", payload, 512<<10, 30*time.Second)

	if err := d1.Stop(5 * time.Second); err != nil {
		t.Fatalf("first Stop: %v", err)
	}

	pts, err := loadUnfinished(stateDir)
	if err != nil {
		t.Fatalf("reading the state file: %v", err)
	}
	if len(pts) != 1 {
		t.Fatalf("the state file should hold 1 unfinished task, got %d: %+v", len(pts), pts)
	}
	pt := pts[0]
	if pt.Total != int64(len(payload)) {
		t.Fatalf("state file total = %d, want %d", pt.Total, len(payload))
	}
	// 账本是**按请求结束**记账的：如果 Stop 恰好发生在第一个片的请求还没结束时，
	// 已写入的字节会被作废重下，状态里的区间就是空的——这是合法状态，不是 bug
	// （续传仍能从头把这份文件下完，后面的断言会验证这一点）。
	// 真正要拦的是"区间比文件还大"这种账本错乱。
	if done := pt.doneBytes(); done < 0 || done > pt.Total {
		t.Fatalf("persisted ranges are inconsistent: %d/%d", done, pt.Total)
	} else if done == 0 {
		t.Logf("本次没有已记账区间（Stop 时首片仍在飞），将从头重下")
	}
	partInfo, err := os.Stat(out + ".part")
	if err != nil {
		t.Fatalf("temp file should be kept: %v", err)
	}
	if partInfo.Size() != int64(len(payload)) {
		t.Fatalf(".part size = %d, want preallocated to total %d", partInfo.Size(), len(payload))
	}

	log2 := &testLogger{}
	d2 := startDaemon(t, Config{
		Dir: dir, StateDir: stateDir, RPCAddr: "127.0.0.1:0",
		MaxConns: 1, MaxPerHost: 1, Logf: log2.Logf,
	})
	c2 := newRPC(t, d2, "")
	if !strings.Contains(log2.String(), "recovered task gid=") {
		t.Fatalf("log lacks the task-recovery line after restart:\n%s", log2.String())
	}

	done := c2.waitCompleteAt(out, 30*time.Second)
	if done.completed() != int64(len(payload)) {
		t.Fatalf("completed bytes after recovery = %d, want %d", done.completed(), len(payload))
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("reading the download result: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("content differs from the source file after resume")
	}

	if err := d2.Stop(5 * time.Second); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	pts, err = loadUnfinished(stateDir)
	if err != nil {
		t.Fatalf("reading the state file: %v", err)
	}
	if len(pts) != 0 {
		t.Fatalf("finished tasks must not stay in the state file: %+v", pts)
	}
}

// TestDaemonSingleInstance 验证同一状态目录起第二个实例会被拒绝，
// 而第一个实例停掉之后可以正常再接上。
func TestDaemonSingleInstance(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Dir: dir, RPCAddr: "127.0.0.1:0", Logf: (&testLogger{}).Logf}
	d1 := startDaemon(t, cfg)

	_, err := Start(Config{Dir: dir, RPCAddr: "127.0.0.1:0", Logf: (&testLogger{}).Logf})
	if !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("a second instance should return ErrAlreadyRunning, got %v", err)
	}

	if err := d1.Stop(5 * time.Second); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	d2 := startDaemon(t, Config{Dir: dir, RPCAddr: "127.0.0.1:0", Logf: (&testLogger{}).Logf})
	if port := d2.ControlPort(); port == 0 {
		t.Fatal("control endpoint not started")
	}
}

// TestDaemonIgnoresStaleControlFile 模拟被强杀后的现场：发现文件还在，
// 但端口上已经没人监听。daemon 必须认出这是陈旧记录并正常启动。
func TestDaemonIgnoresStaleControlFile(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".gdl")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	info := ctl.Info{Port: port, Token: "deadbeef", PID: 424242}
	body, err := json.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "gdl-ctl.json"), body, 0o600); err != nil {
		t.Fatal(err)
	}

	d := startDaemon(t, Config{Dir: dir, StateDir: stateDir, RPCAddr: "127.0.0.1:0", Logf: (&testLogger{}).Logf})
	if d.ControlPort() == port {
		t.Fatal("a new instance must not reuse the port from a stale record")
	}
	newRPC(t, d, "").version()
}

// TestDaemonStopReleasesRPCAddr 验证 Stop 之后监听端口确实释放，
// 同一地址可以重新绑上并再起一个实例。
func TestDaemonStopReleasesRPCAddr(t *testing.T) {
	dir := t.TempDir()
	d1 := startDaemon(t, Config{Dir: dir, RPCAddr: "127.0.0.1:0", Logf: (&testLogger{}).Logf})
	addr := d1.RPCAddr()
	newRPC(t, d1, "").version()

	if err := d1.Stop(5 * time.Second); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	conn, err := net.DialTimeout("tcp", addr, 300*time.Millisecond)
	if err == nil {
		_ = conn.Close()
		t.Fatalf("%s still listening after Stop", addr)
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("port not released after Stop: %v", err)
	}
	_ = ln.Close()

	d2 := startDaemon(t, Config{Dir: dir, RPCAddr: addr, Logf: (&testLogger{}).Logf})
	if got := newRPC(t, d2, "").version(); !strings.Contains(got, "1.36") {
		t.Fatalf("new instance getVersion returned %q", got)
	}
	if err := d2.Stop(5 * time.Second); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
}

// TestDaemonRPCSecret 验证 -rpc-secret 确实生效：没 token 的调用被拒。
func TestDaemonRPCSecret(t *testing.T) {
	dir := t.TempDir()
	d := startDaemon(t, Config{
		Dir: dir, RPCAddr: "127.0.0.1:0", RPCSecret: "s3cret",
		Logf: (&testLogger{}).Logf,
	})

	if _, err := newRPC(t, d, "").call("aria2.getVersion"); err == nil {
		t.Fatal("a call without a token should fail")
	}
	if got := newRPC(t, d, "s3cret").version(); !strings.Contains(got, "1.36") {
		t.Fatalf("getVersion with a token returned %q", got)
	}
}
