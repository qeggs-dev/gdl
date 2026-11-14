package aria2

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// fakeBackend 让协议层脱离真实内核来测。
type fakeBackend struct {
	tasks   map[string]*Status
	order   []string
	added   []string
	options map[string]string
	closed  bool
}

func newFake() *fakeBackend {
	return &fakeBackend{tasks: map[string]*Status{}}
}

func (f *fakeBackend) Add(uris []string, opts map[string]string) (string, error) {
	gid := fmt.Sprintf("%016x", len(f.order)+1)
	f.tasks[gid] = &Status{
		GID: gid, State: "active", Total: 100, Completed: 10, Speed: 5,
		Connections: 2, Dir: "/d", Path: "/d/a.bin", URIs: uris,
	}
	f.order = append(f.order, gid)
	f.added = append(f.added, uris...)
	f.options = opts
	return gid, nil
}

func (f *fakeBackend) Pause(gid string) error {
	if st, ok := f.tasks[gid]; ok {
		st.State = "paused"
		return nil
	}
	return errNotFound(gid)
}

func (f *fakeBackend) Unpause(gid string) error {
	if st, ok := f.tasks[gid]; ok {
		st.State = "active"
		return nil
	}
	return errNotFound(gid)
}

func (f *fakeBackend) Remove(gid string) error {
	if st, ok := f.tasks[gid]; ok {
		st.State = "removed"
		return nil
	}
	return errNotFound(gid)
}

func (f *fakeBackend) Status(gid string) (Status, bool) {
	st, ok := f.tasks[gid]
	if !ok {
		return Status{}, false
	}
	return *st, true
}

func (f *fakeBackend) List() []Status {
	out := make([]Status, 0, len(f.order))
	for _, g := range f.order {
		out = append(out, *f.tasks[g])
	}
	return out
}

func (f *fakeBackend) Stat() GlobalStat {
	var s GlobalStat
	for _, st := range f.tasks {
		switch st.State {
		case "active":
			s.NumActive++
			s.Speed += st.Speed
		case "waiting", "paused":
			s.NumWaiting++
		default:
			s.NumStopped++
		}
	}
	return s
}

func (f *fakeBackend) Shutdown() error { f.closed = true; return nil }

type errNotFound string

func (e errNotFound) Error() string { return "GID " + string(e) + " not found" }

// call 发一条 JSON-RPC 并解出 result/error。
func call(t *testing.T, srv *Server, method string, params ...any) (json.RawMessage, string) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": "t", "method": method, "params": params,
	})
	req := httptest.NewRequest(http.MethodPost, "/jsonrpc", strings.NewReader(string(body)))
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	var resp struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("reply is not valid JSON: %s", w.Body.String())
	}
	if resp.Error != nil {
		return nil, resp.Error.Message
	}
	return resp.Result, ""
}

func TestAddAndTellStatus(t *testing.T) {
	f := newFake()
	srv := NewServer(f, "")

	res, errMsg := call(t, srv, "aria2.addUri", []string{"http://x/a"}, map[string]string{"dir": "/d", "out": "a"})
	if errMsg != "" {
		t.Fatalf("addUri failed: %s", errMsg)
	}
	var gid string
	if err := json.Unmarshal(res, &gid); err != nil {
		t.Fatalf("addUri should return a gid string: %s", res)
	}
	if len(gid) != 16 {
		t.Fatalf("gid should be 16 hex digits, got %q", gid)
	}

	res, errMsg = call(t, srv, "aria2.tellStatus", gid)
	if errMsg != "" {
		t.Fatalf("tellStatus failed: %s", errMsg)
	}
	var st map[string]any
	if err := json.Unmarshal(res, &st); err != nil {
		t.Fatal(err)
	}
	if st["status"] != "active" {
		t.Fatalf("state should be active, got %v", st["status"])
	}
	// aria2 的数值字段必须是字符串，前端依赖这一点。
	if st["totalLength"] != "100" {
		t.Fatalf("totalLength should be the string \"100\", got %#v", st["totalLength"])
	}
	if st["completedLength"] != "10" {
		t.Fatalf("completedLength should be \"10\", got %#v", st["completedLength"])
	}
	if _, ok := st["files"].([]any); !ok {
		t.Fatalf("files should be an array, got %#v", st["files"])
	}
}

func TestPauseUnpauseRemove(t *testing.T) {
	f := newFake()
	srv := NewServer(f, "")
	res, _ := call(t, srv, "aria2.addUri", []string{"http://x/a"})
	var gid string
	_ = json.Unmarshal(res, &gid)

	if _, e := call(t, srv, "aria2.pause", gid); e != "" {
		t.Fatalf("pause: %s", e)
	}
	if f.tasks[gid].State != "paused" {
		t.Fatal("pause had no effect")
	}
	if _, e := call(t, srv, "aria2.unpause", gid); e != "" {
		t.Fatalf("unpause: %s", e)
	}
	if f.tasks[gid].State != "active" {
		t.Fatal("unpause had no effect")
	}
	if _, e := call(t, srv, "aria2.remove", gid); e != "" {
		t.Fatalf("remove: %s", e)
	}
	if f.tasks[gid].State != "removed" {
		t.Fatal("remove had no effect")
	}
}

func TestUnknownGIDAndMethod(t *testing.T) {
	srv := NewServer(newFake(), "")
	if _, e := call(t, srv, "aria2.tellStatus", "ffffffffffffffff"); e == "" {
		t.Fatal("a missing gid should fail")
	}
	if _, e := call(t, srv, "aria2.noSuchMethod"); e == "" {
		t.Fatal("an unknown method should fail")
	}
}

func TestTokenAuth(t *testing.T) {
	f := newFake()
	srv := NewServer(f, "s3cret")

	if _, e := call(t, srv, "aria2.getVersion"); e == "" {
		t.Fatal("a token is configured but the call sends none, should be rejected")
	}
	if _, e := call(t, srv, "aria2.getVersion", "token:wrong"); e == "" {
		t.Fatal("a wrong token should be rejected")
	}
	if _, e := call(t, srv, "aria2.getVersion", "token:s3cret"); e != "" {
		t.Fatalf("a correct token should pass: %s", e)
	}
}

func TestGlobalStatAndVersion(t *testing.T) {
	f := newFake()
	srv := NewServer(f, "")
	_, _ = call(t, srv, "aria2.addUri", []string{"http://x/a"})

	res, e := call(t, srv, "aria2.getGlobalStat")
	if e != "" {
		t.Fatalf("getGlobalStat: %s", e)
	}
	var gs map[string]any
	_ = json.Unmarshal(res, &gs)
	if gs["numActive"] != "1" {
		t.Fatalf("numActive should be \"1\", got %#v", gs["numActive"])
	}

	res, e = call(t, srv, "aria2.getVersion")
	if e != "" {
		t.Fatalf("getVersion: %s", e)
	}
	var v map[string]any
	_ = json.Unmarshal(res, &v)
	if v["version"] != Version {
		t.Fatalf("wrong version: %v", v["version"])
	}
}

func TestTellLists(t *testing.T) {
	f := newFake()
	srv := NewServer(f, "")
	_, _ = call(t, srv, "aria2.addUri", []string{"http://x/a"})

	res, _ := call(t, srv, "aria2.tellActive")
	var arr []any
	if err := json.Unmarshal(res, &arr); err != nil || len(arr) != 1 {
		t.Fatalf("tellActive should return 1 entry: %s", res)
	}
	res, _ = call(t, srv, "aria2.tellWaiting")
	_ = json.Unmarshal(res, &arr)
	if len(arr) != 0 {
		t.Fatalf("tellWaiting should be empty: %s", res)
	}

	// 暂停后在 aria2 语义里属于 waiting 而不是 active：
	// 前端靠这个把任务从「正在下载」挪到「已暂停」。
	var gid string
	_ = json.Unmarshal(res, &gid)
	res, _ = call(t, srv, "aria2.addUri", []string{"http://x/b"})
	var gid2 string
	_ = json.Unmarshal(res, &gid2)
	if _, e := call(t, srv, "aria2.pause", gid2); e != "" {
		t.Fatalf("pause: %s", e)
	}

	res, _ = call(t, srv, "aria2.tellActive")
	_ = json.Unmarshal(res, &arr)
	if len(arr) != 1 {
		t.Fatalf("after pausing one, active should have 1 entry, got %d", len(arr))
	}
	res, _ = call(t, srv, "aria2.tellWaiting")
	_ = json.Unmarshal(res, &arr)
	if len(arr) != 1 {
		t.Fatalf("a paused task should appear in waiting, got %d", len(arr))
	}
	res, _ = call(t, srv, "aria2.tellStopped")
	_ = json.Unmarshal(res, &arr)
	if len(arr) != 0 {
		t.Fatalf("tellStopped should be empty, got %d", len(arr))
	}
}

func TestMulticall(t *testing.T) {
	f := newFake()
	srv := NewServer(f, "")
	_, _ = call(t, srv, "aria2.addUri", []string{"http://x/a"})

	body := `{"jsonrpc":"2.0","id":"m","method":"system.multicall","params":[[
		{"methodName":"aria2.getVersion","params":[]},
		{"methodName":"aria2.tellActive","params":[]}
	]]}`
	req := httptest.NewRequest(http.MethodPost, "/jsonrpc", strings.NewReader(body))
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	var resp struct {
		Result []any `json:"result"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("invalid multicall reply: %s", w.Body.String())
	}
	if len(resp.Result) != 2 {
		t.Fatalf("multicall should return 2 entries, got %d", len(resp.Result))
	}
}

// GET 形态（method + base64 的 params）也要能用。
func TestGetForm(t *testing.T) {
	srv := NewServer(newFake(), "")
	req := httptest.NewRequest(http.MethodGet, "/jsonrpc?method=aria2.getVersion", nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	var resp struct {
		Result map[string]any `json:"result"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("invalid GET reply: %s", w.Body.String())
	}
	if resp.Result["version"] != Version {
		t.Fatalf("GET form returned no version")
	}
}
