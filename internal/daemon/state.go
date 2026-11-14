package daemon

import (
	"path/filepath"

)

// recoverTasks 把上次退出时没下完的任务重新登记进引擎。返回成功登记的条数。
//
// 状态文件的格式归内核所有（`core.Engine.Unfinished`），这里**不再自己解析**
// 那份 JSON：早先的实现为了知道「还有哪些任务没下完」镜像了内核的字段，
// 内核一改格式它就会静默失效，而且这种失效没有任何报错。
//
// 为什么要重新 AddTask：内核只把状态读进内存，真正接旧账本是在任务被
// 重新加入之后的 initTask 里（按「最终路径 + 总长」匹配）。
func (d *Daemon) recoverTasks() int {
	specs := d.eng.Unfinished()
	n := 0
	for _, spec := range specs {
		// 状态里的相对 dir 是「当时进程的工作目录」，对常驻进程没有意义；
		// 按 daemon 的 -d 解析，才不会把文件下到别处。
		if spec.Dir != "" && !filepath.IsAbs(spec.Dir) {
			spec.Dir = filepath.Join(d.cfg.Dir, spec.Dir)
		}

		path := filepath.Join(spec.Dir, spec.Out)
		id, err := d.eng.AddTask(spec)
		if err != nil {
			d.logf("recovering task failed path=%s: %v", path, err)
			continue
		}
		d.logf("recovered task gid=%s path=%s", gidOf(id), path)
		n++
	}
	return n
}
