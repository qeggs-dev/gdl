package core

import (
	"context"
	"fmt"
	"io"
	"net/http"
)

// fetchFrom 用一条已经打开的响应体续读（流交接）。
//
// 与 fetchPiece 的区别有两点：
//   - 不发请求：连接是探针留下的，已经读过开头一段；
//   - 先写 prefix（探针读掉的那部分），再从 body 当前位置续读。
//
// 写入从 offset 0 开始且连续，所以调用方可以直接把 [0, written) 记进账本。
// 任何中途失败都返回已经写下的字节数，由上层决定是退回重发还是沿用。
func fetchFrom(ctx context.Context, ln *lane, w writer, body io.ReadCloser, prefix []byte, total int64, obs *writeStats) pieceResult {
	var res pieceResult
	defer body.Close()

	if len(prefix) > 0 {
		if _, err := w.WriteAt(prefix, 0); err != nil {
			res.err = err
			res.fatal = true
			return res
		}
		res.written = int64(len(prefix))
	}

	// 剩余部分：从 prefix 长度处写到 total。总长未知（chunked）时读到 EOF 为止。
	var src io.Reader = body
	limit := total - res.written
	if limit > 0 {
		src = io.LimitReader(body, limit)
	}

	aw := &atWriter{w: w, off: res.written, obs: obs}
	buf := make([]byte, 256<<10)
	n, err := io.CopyBuffer(aw, src, buf)
	res.written += n
	if err != nil {
		res.err = err
		res.fatal = transportFatal(err)
		return res
	}
	if total > 0 && res.written < total {
		res.err = io.ErrUnexpectedEOF
		return res
	}
	if total > 0 && res.written > total {
		// 服务端给多了：截断到总长，避免把文件写大。
		res.written = total
		res.err = fmt.Errorf("%w: server sent more bytes than Content-Length", ErrSizeChanged)
		return res
	}
	return res
}

// 确保 http 包被引用（交接路径本身不发请求，但错误分类会用到状态码语义）。
var _ = http.StatusOK
