package ctl

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

type fakeHandler struct {
	paused, resumed, cancelled int64
}

func (f *fakeHandler) List() ([]json.RawMessage, error) {
	return []json.RawMessage{json.RawMessage(`{"id":1,"state":"active"}`)}, nil
}
func (f *fakeHandler) Pause(id int64) error  { f.paused = id; return nil }
func (f *fakeHandler) Resume(id int64) error { f.resumed = id; return nil }
func (f *fakeHandler) Cancel(id int64) error {
	if id == 99 {
		return errors.New("task 99 not found")
	}
	f.cancelled = id
	return nil
}

func testDir(t *testing.T) string {
	t.Helper()
	base := filepath.Join("..", "..", ".testtmp")
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatalf("creating test dir failed: %v", err)
	}
	d, err := os.MkdirTemp(base, "ctl")
	if err != nil {
		t.Fatalf("creating test dir failed: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(d) })
	return d
}

func TestRoundTrip(t *testing.T) {
	dir := testDir(t)
	h := &fakeHandler{}
	srv, err := Start(dir, h)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close()

	info, err := Load(dir)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if info.Port == 0 || info.Token == "" {
		t.Fatalf("incomplete discovery info: %+v", info)
	}

	resp, err := Call(info, Request{Cmd: "list"})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if !resp.OK || len(resp.Tasks) != 1 {
		t.Fatalf("list reply wrong: %+v", resp)
	}

	if _, err := Call(info, Request{Cmd: "pause", ID: 7}); err != nil {
		t.Fatalf("pause: %v", err)
	}
	if h.paused != 7 {
		t.Fatalf("pause not passed to handler: %d", h.paused)
	}
	if _, err := Call(info, Request{Cmd: "resume", ID: 7}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if h.resumed != 7 {
		t.Fatalf("resume not passed to handler: %d", h.resumed)
	}
}

// token 不对必须被拒：控制端点只绑回环，但仍要防同机其它进程。
func TestRejectsWrongToken(t *testing.T) {
	dir := testDir(t)
	h := &fakeHandler{}
	srv, err := Start(dir, h)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close()

	info, _ := Load(dir)
	info.Token = "bogus"
	resp, err := Call(info, Request{Cmd: "pause", ID: 3})
	if err != nil {
		t.Fatalf("Call itself must not fail: %v", err)
	}
	if resp.OK {
		t.Fatal("a wrong token was accepted")
	}
	if h.paused != 0 {
		t.Fatal("a wrong token must not trigger any operation")
	}
}

// handler 返回错误时要原样带回去。
func TestHandlerErrorPropagates(t *testing.T) {
	dir := testDir(t)
	srv, err := Start(dir, &fakeHandler{})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close()

	info, _ := Load(dir)
	resp, err := Call(info, Request{Cmd: "cancel", ID: 99})
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if resp.OK || resp.Err == "" {
		t.Fatalf("should carry back the handler error: %+v", resp)
	}
}

// 关闭后发现文件要消失，避免后来者连到死端口。
func TestCloseRemovesFile(t *testing.T) {
	dir := testDir(t)
	srv, err := Start(dir, &fakeHandler{})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	path := filepath.Join(dir, "gdl-ctl.json")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("control file should exist: %v", err)
	}
	srv.Close()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("control file must be removed after Close")
	}
	if _, err := Load(dir); err == nil {
		t.Fatal("Load must fail after Close")
	}
}

// stateDir 为空表示不启用控制端点。
func TestDisabledWithoutStateDir(t *testing.T) {
	srv, err := Start("", &fakeHandler{})
	if err != nil || srv != nil {
		t.Fatalf("an empty stateDir should return nil, nil; got %v, %v", srv, err)
	}
}
