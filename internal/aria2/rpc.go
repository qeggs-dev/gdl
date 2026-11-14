// Package aria2 实现 aria2 的 JSON-RPC 兼容层。
//
// 目的只有一个：让现成的 aria2 前端（AriaNg、Aria2 Explorer 之类）能直接连上来，
// 不用为 gdl 单独写一个 UI。
//
// 它与内核解耦：协议层只认下面的 Backend 接口，内核那一侧由 core.go 适配。
// 这样协议本身可以脱离真实下载来测。
package aria2

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

// Version 是报给客户端的 aria2 版本号。
//
// 用真实存在的版本号而不是 "gdl"，因为前端会按版本做能力判断
// （能不能用某个方法、某个字段）。这是一层兼容伪装，不是我们的真实版本。
const Version = "1.36.0"

// 错误码沿用 aria2 的约定：1 = 一般错误/找不到，2 = 参数错误。
const (
	codeFailed   = 1
	codeBadParam = 2
)

// Status 是协议层看到的一个任务。
//
// 数值字段在 aria2 协议里全是**字符串**（这是它的怪癖，客户端依赖这一点）。
type Status struct {
	GID          string
	State        string // active / waiting / paused / error / complete / removed
	Total        int64
	Completed    int64
	Speed        int64
	Connections  int
	Path         string
	Dir          string
	ErrCode      string // 出错时的 aria2 错误码，正常为 ""
	ErrMessage   string
	PieceLength  int64
	NumPieces    int64
	URIs         []string
}

// GlobalStat 是 getGlobalStat 的返回。
type GlobalStat struct {
	Speed      int64
	NumActive  int
	NumWaiting int
	NumStopped int
}

// Backend 是内核侧的适配接口。协议层只依赖它。
type Backend interface {
	// Add 新建一个下载，返回 gid。options 是 aria2 的键值（dir/out/split 等）。
	Add(uris []string, options map[string]string) (string, error)
	Pause(gid string) error
	Unpause(gid string) error
	Remove(gid string) error
	Status(gid string) (Status, bool)
	List() []Status
	Stat() GlobalStat
	Shutdown() error
}

// Server 是 JSON-RPC 端点。
type Server struct {
	back   Backend
	secret string
	// 落盘位置的前缀，用于 tellStatus 里的 dir 字段。
	mu sync.Mutex
}

// NewServer 构造端点；secret 为空表示不校验 token。
func NewServer(b Backend, secret string) *Server {
	return &Server{back: b, secret: secret}
}

// ServeHTTP 同时支持 POST（JSON 体）和 GET（method/params 查询参数）。
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	var req rpcRequest
	switch r.Method {
	case http.MethodPost:
		body, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
		if err != nil {
			writeError(w, nil, codeBadParam, "reading the request failed")
			return
		}
		if err := json.Unmarshal(body, &req); err != nil {
			writeError(w, nil, codeBadParam, "request is not valid JSON")
			return
		}
	case http.MethodGet:
		req.Method = r.URL.Query().Get("method")
		req.JSONRPC = "2.0"
		req.ID = json.RawMessage(`"gdl"`)
		if p := r.URL.Query().Get("params"); p != "" {
			// aria2 的 GET 形态：params 是 base64 过的 JSON 数组。
			if raw, err := base64.StdEncoding.DecodeString(p); err == nil {
				req.Params = raw
			}
		}
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	if req.Method == "" {
		writeError(w, req.ID, codeBadParam, "missing method")
		return
	}

	// system.multicall 是批量入口，单独处理。
	if req.Method == "system.multicall" {
		s.handleMulticall(w, req)
		return
	}

	result, rpcErr := s.dispatch(req.Method, req.Params)
	if rpcErr != nil {
		writeError(w, req.ID, rpcErr.code, rpcErr.msg)
		return
	}
	writeResult(w, req.ID, result)
}

type rpcError struct {
	code int
	msg  string
}

func (s *Server) handleMulticall(w http.ResponseWriter, req rpcRequest) {
	// params 有两种形态：[{...},{...}] 和 [[{...},{...}]]（多一层数组）。
	// 先摊平成一层再逐条解析，避免歧义。
	var raw []json.RawMessage
	if err := json.Unmarshal(req.Params, &raw); err != nil {
		writeError(w, req.ID, codeBadParam, "invalid multicall params")
		return
	}
	if len(raw) == 1 {
		var inner []json.RawMessage
		if err := json.Unmarshal(raw[0], &inner); err == nil {
			raw = inner
		}
	}

	type mcCall struct {
		MethodName string          `json:"methodName"`
		Params     json.RawMessage `json:"params"`
	}

	out := make([]json.RawMessage, 0, len(raw))
	for _, item := range raw {
		var c mcCall
		if err := json.Unmarshal(item, &c); err != nil {
			writeError(w, req.ID, codeBadParam, "invalid multicall entry")
			return
		}
		result, rpcErr := s.dispatch(c.MethodName, c.Params)
		if rpcErr != nil {
			b, _ := json.Marshal(map[string]any{
				"code": rpcErr.code, "message": rpcErr.msg,
			})
			out = append(out, b)
			continue
		}
		b, _ := json.Marshal([]any{result})
		out = append(out, b)
	}
	writeResult(w, req.ID, out)
}

// dispatch 处理单条调用。
func (s *Server) dispatch(method string, params json.RawMessage) (any, *rpcError) {
	args, rpcErr := s.stripToken(params)
	if rpcErr != nil {
		return nil, rpcErr
	}

	switch method {
	case "aria2.getVersion":
		return map[string]any{
			"version":         Version,
			"enabledFeatures": []string{"Async DNS", "HTTPS", "SFTP"},
		}, nil

	case "aria2.getSessionInfo":
		return map[string]any{"sessionId": "gdl"}, nil

	case "aria2.getGlobalOption":
		return map[string]any{}, nil

	case "aria2.getGlobalStat":
		st := s.back.Stat()
		return map[string]any{
			"downloadSpeed":   i64s(st.Speed),
			"uploadSpeed":     "0",
			"numActive":       i64s(int64(st.NumActive)),
			"numWaiting":      i64s(int64(st.NumWaiting)),
			"numStopped":      i64s(int64(st.NumStopped)),
			"numStoppedTotal": i64s(int64(st.NumStopped)),
		}, nil

	case "aria2.addUri":
		return s.addURI(args)

	case "aria2.tellStatus":
		gid, err := argString(args, 0)
		if err != nil {
			return nil, &rpcError{codeBadParam, "missing gid"}
		}
		st, ok := s.back.Status(gid)
		if !ok {
			return nil, &rpcError{codeFailed, "GID " + gid + " not found"}
		}
		return statusJSON(st), nil

	case "aria2.tellActive":
		return s.tellList("active"), nil
	case "aria2.tellWaiting":
		return s.tellList("waiting"), nil
	case "aria2.tellStopped":
		return s.tellList("stopped"), nil

	case "aria2.pause", "aria2.forcePause":
		gid, err := argString(args, 0)
		if err != nil {
			return nil, &rpcError{codeBadParam, "missing gid"}
		}
		if err := s.back.Pause(gid); err != nil {
			return nil, &rpcError{codeFailed, err.Error()}
		}
		return gid, nil

	case "aria2.pauseAll":
		for _, st := range s.back.List() {
			_ = s.back.Pause(st.GID)
		}
		return "OK", nil

	case "aria2.unpause", "aria2.forceUnpause":
		gid, err := argString(args, 0)
		if err != nil {
			return nil, &rpcError{codeBadParam, "missing gid"}
		}
		if err := s.back.Unpause(gid); err != nil {
			return nil, &rpcError{codeFailed, err.Error()}
		}
		return gid, nil

	case "aria2.unpauseAll":
		for _, st := range s.back.List() {
			_ = s.back.Unpause(st.GID)
		}
		return "OK", nil

	case "aria2.remove", "aria2.forceRemove":
		gid, err := argString(args, 0)
		if err != nil {
			return nil, &rpcError{codeBadParam, "missing gid"}
		}
		if err := s.back.Remove(gid); err != nil {
			return nil, &rpcError{codeFailed, err.Error()}
		}
		return gid, nil

	case "aria2.shutdown", "aria2.forceShutdown":
		_ = s.back.Shutdown()
		return "OK", nil
	}

	return nil, &rpcError{codeFailed, "unsupported method: " + method}
}

func (s *Server) tellList(kind string) []any {
	out := []any{}
	for _, st := range s.back.List() {
		switch kind {
		case "active":
			if st.State != "active" {
				continue
			}
		case "waiting":
			if st.State != "waiting" && st.State != "paused" {
				continue
			}
		case "stopped":
			if st.State != "complete" && st.State != "error" && st.State != "removed" {
				continue
			}
		}
		out = append(out, statusJSON(st))
	}
	return out
}

func (s *Server) addURI(args []json.RawMessage) (any, *rpcError) {
	if len(args) == 0 {
		return nil, &rpcError{codeBadParam, "missing uris"}
	}
	var uris []string
	if err := json.Unmarshal(args[0], &uris); err != nil {
		// 也接受单个字符串。
		var one string
		if err2 := json.Unmarshal(args[0], &one); err2 != nil {
			return nil, &rpcError{codeBadParam, "uris must be an array of strings"}
		}
		uris = []string{one}
	}
	opts := map[string]string{}
	if len(args) > 1 {
		_ = json.Unmarshal(args[1], &opts)
	}
	gid, err := s.back.Add(uris, opts)
	if err != nil {
		return nil, &rpcError{codeFailed, err.Error()}
	}
	return gid, nil
}

// stripToken 处理 aria2 的 --rpc-secret：首个参数是 "token:<secret>"。
func (s *Server) stripToken(params json.RawMessage) ([]json.RawMessage, *rpcError) {
	var args []json.RawMessage
	if len(params) > 0 {
		if err := json.Unmarshal(params, &args); err != nil {
			return nil, &rpcError{codeBadParam, "params must be an array"}
		}
	}
	if s.secret == "" {
		return args, nil
	}
	if len(args) == 0 {
		return nil, &rpcError{codeFailed, "missing token"}
	}
	var tok string
	if err := json.Unmarshal(args[0], &tok); err != nil || tok != "token:"+s.secret {
		return nil, &rpcError{codeFailed, "token mismatch"}
	}
	return args[1:], nil
}

// ---------------------------------------------------------------- 序列化

func statusJSON(st Status) map[string]any {
	path := st.Path
	files := []any{}
	if path != "" {
		files = append(files, map[string]any{
			"index":            "1",
			"path":             path,
			"length":           i64s(st.Total),
			"completedLength":  i64s(st.Completed),
			"selected":         "true",
			"uris":             uriList(st.URIs),
		})
	}
	m := map[string]any{
		"gid":             st.GID,
		"status":          st.State,
		"totalLength":     i64s(st.Total),
		"completedLength": i64s(st.Completed),
		"downloadSpeed":   i64s(st.Speed),
		"uploadSpeed":     "0",
		"uploadLength":    "0",
		"connections":     i64s(int64(st.Connections)),
		"numPieces":       i64s(st.NumPieces),
		"pieceLength":     i64s(st.PieceLength),
		"dir":             st.Dir,
		"files":           files,
		"followedBy":      []string{},
		"bitfield":        "",
		"errorCode":       st.ErrCode,
		"errorMessage":    st.ErrMessage,
	}
	return m
}

func uriList(uris []string) []any {
	out := make([]any, 0, len(uris))
	for _, u := range uris {
		out = append(out, map[string]any{"uri": u, "status": "used"})
	}
	return out
}

func i64s(v int64) string { return strconv.FormatInt(v, 10) }

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

func writeResult(w http.ResponseWriter, id json.RawMessage, result any) {
	if id == nil {
		id = json.RawMessage(`"gdl"`)
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id": id, "jsonrpc": "2.0", "result": result,
	})
}

func writeError(w http.ResponseWriter, id json.RawMessage, code int, msg string) {
	if id == nil {
		id = json.RawMessage(`"gdl"`)
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id": id, "jsonrpc": "2.0",
		"error": map[string]any{"code": code, "message": msg},
	})
}

func argString(args []json.RawMessage, i int) (string, error) {
	if i >= len(args) {
		return "", fmt.Errorf("missing argument %d", i)
	}
	var s string
	if err := json.Unmarshal(args[i], &s); err != nil {
		return "", fmt.Errorf("argument %d is not a string", i)
	}
	if strings.TrimSpace(s) == "" {
		return "", fmt.Errorf("argument %d is empty", i)
	}
	return s, nil
}
