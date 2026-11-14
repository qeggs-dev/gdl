// Package ctl 是给命令行用的本地控制通道。
//
// 一次 get 运行期间会监听 127.0.0.1 的随机端口，把端口与一次性 token
// 写进 <stateDir>/gdl-ctl.json（权限 0600）；另一个 gdl 进程读它、
// 连上来发一条 JSON、拿一条 JSON 回。用得完就把文件删掉。
//
// 选 TCP 而不是命名管道是为了跨平台且不引第三方库；安全靠"只绑回环 + token 文件"。
package ctl

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"
)

// Info 是控制端点的发现信息，落盘在状态目录里。
type Info struct {
	Port  int    `json:"port"`
	Token string `json:"token"`
	PID   int    `json:"pid"`
}

// Request 是一条控制命令。
type Request struct {
	Token string   `json:"token"`
	Cmd   string   `json:"cmd"` // list | pause | resume | cancel
	ID    int64    `json:"id,omitempty"`
}

// Response 是控制命令的回复。
type Response struct {
	OK    bool          `json:"ok"`
	Err   string        `json:"err,omitempty"`
	Tasks []json.RawMessage `json:"tasks,omitempty"`
	Note  string        `json:"note,omitempty"`
}

// Handler 由调用方实现，负责把命令翻译成引擎操作。
type Handler interface {
	// List 返回当前任务的 JSON 快照。
	List() ([]json.RawMessage, error)
	Pause(id int64) error
	Resume(id int64) error
	Cancel(id int64) error
}

// Server 是运行期的控制端点。
type Server struct {
	ln   net.Listener
	info Info
	path string
	done chan struct{}
}

// Start 在 stateDir 下开一个控制端点。stateDir 为空则不启用（返回 nil）。
func Start(stateDir string, h Handler) (*Server, error) {
	if stateDir == "" {
		return nil, nil
	}
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	port := ln.Addr().(*net.TCPAddr).Port
	tok, err := randomToken()
	if err != nil {
		ln.Close()
		return nil, err
	}
	s := &Server{
		ln:   ln,
		info: Info{Port: port, Token: tok, PID: os.Getpid()},
		path: filepath.Join(stateDir, "gdl-ctl.json"),
		done: make(chan struct{}),
	}
	if err := writeInfo(s.path, s.info); err != nil {
		ln.Close()
		return nil, err
	}
	go s.accept(h)
	return s, nil
}

// Close 关掉端点并删除发现文件。
func (s *Server) Close() {
	if s == nil {
		return
	}
	select {
	case <-s.done:
	default:
		close(s.done)
	}
	s.ln.Close()
	_ = os.Remove(s.path)
}

// Info 返回本端点的发现信息（测试与提示用）。
func (s *Server) Info() Info { return s.info }

func (s *Server) accept(h Handler) {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go serveConn(conn, h, s.info.Token)
	}
}

func serveConn(conn net.Conn, h Handler, token string) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	br := bufio.NewReader(conn)
	line, err := br.ReadBytes('\n')
	if err != nil {
		return
	}
	var req Request
	if err := json.Unmarshal(line, &req); err != nil {
		writeResp(conn, Response{Err: "request is not valid JSON"})
		return
	}
	if req.Token != token {
		writeResp(conn, Response{Err: "token mismatch"})
		return
	}

	switch req.Cmd {
	case "list":
		tasks, err := h.List()
		if err != nil {
			writeResp(conn, Response{Err: err.Error()})
			return
		}
		writeResp(conn, Response{OK: true, Tasks: tasks})
	case "pause":
		writeResp(conn, done(h.Pause(req.ID)))
	case "resume":
		writeResp(conn, done(h.Resume(req.ID)))
	case "cancel":
		writeResp(conn, done(h.Cancel(req.ID)))
	default:
		writeResp(conn, Response{Err: "unknown command: " + req.Cmd})
	}
}

func done(err error) Response {
	if err != nil {
		return Response{Err: err.Error()}
	}
	return Response{OK: true}
}

func writeResp(conn net.Conn, r Response) {
	b, err := json.Marshal(r)
	if err != nil {
		return
	}
	_, _ = conn.Write(append(b, '\n'))
}

func writeInfo(path string, info Info) error {
	b, err := json.Marshal(info)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// ---------------------------------------------------------------- 客户端

// Load 读取某状态目录下的端点信息。
func Load(stateDir string) (Info, error) {
	var info Info
	b, err := os.ReadFile(filepath.Join(stateDir, "gdl-ctl.json"))
	if err != nil {
		return info, fmt.Errorf("no running instance found (%v)", err)
	}
	if err := json.Unmarshal(b, &info); err != nil {
		return info, fmt.Errorf("control file is corrupt: %v", err)
	}
	return info, nil
}

// Call 发一条命令并等回复。
func Call(info Info, req Request) (Response, error) {
	req.Token = info.Token
	var resp Response
	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", info.Port), 3*time.Second)
	if err != nil {
		return resp, fmt.Errorf("cannot connect to the running instance (port %d): %v", info.Port, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	b, err := json.Marshal(req)
	if err != nil {
		return resp, err
	}
	if _, err := conn.Write(append(b, '\n')); err != nil {
		return resp, err
	}
	br := bufio.NewReader(conn)
	line, err := br.ReadBytes('\n')
	if err != nil {
		return resp, fmt.Errorf("no reply received: %v", err)
	}
	if err := json.Unmarshal(line, &resp); err != nil {
		return resp, fmt.Errorf("reply is not valid JSON: %v", err)
	}
	return resp, nil
}
// randomToken 生成一次性 token：随机端口 + token 文件，
// 别的本机进程即使扫到端口，没有 token 也发不了命令。
func randomToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}