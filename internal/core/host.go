package core

import (
	"net/url"
	"sort"
)

// hostGroup 是「同一出口主机」的一组通道。
//
// 出口身份 = 代理 + host:port。同一个 CDN 的不同路径算同一台主机；
// 不同代理算不同主机——限速和封禁都是按出口算的。
type hostGroup struct {
	key      string
	lanes    []*lane
	inflight int
	cap      int // 本主机当前允许的并发（≤ Budget.MaxPerHost）

	// 粘连调节（-hpm）：
	// 某台主机在自己的额度里连续跑得比同伴慢太多，就把粘连权收回，
	// 让派发层去过别的机会；恢复到足够快再还回去。
	speed      int64 // 本窗口吞吐（组内通道之和）
	slowStreak int
	fastStreak int
	stickyOff  bool
}

// 粘连的进入 / 退出阈值与连续窗口数。
//
// 两档阈值（30% 收回、50% 归还）是刻意的：单阈值会让一台在阈值上下
// 轻微波动的主机反复被收回又归还，派发跟着抖。
const (
	stickyOffRatio = 30 // 低于「最快主机」的这个百分比
	stickyOnRatio  = 50 // 高于这个百分比才考虑归还
	stickyWindows  = 2  // 连续几个采样窗口
)

// updateSticky 按本窗口的实测吞吐调整各主机的粘连权。
//
// 只判定**正在干活**（inflight > 0）的主机：空闲主机的速度会衰减到 0，
// 拿它跟别人比毫无意义，而粘连本来就是「先把手头这台用满」的意思。
func (t *task) updateSticky() {
	if t.minPerHost <= 0 {
		return // 没开 -hpm 就没有粘连可调
	}
	var best int64
	for _, g := range t.hosts {
		if g.inflight > 0 && g.speed > best {
			best = g.speed
		}
	}
	if best <= 0 {
		return
	}
	for _, g := range t.hosts {
		if g.inflight == 0 {
			continue
		}
		switch {
		case g.speed*100 < best*stickyOffRatio:
			g.slowStreak++
			g.fastStreak = 0
			if g.slowStreak >= stickyWindows {
				g.stickyOff = true
			}
		case g.speed*100 >= best*stickyOnRatio:
			g.fastStreak++
			g.slowStreak = 0
			if g.fastStreak >= stickyWindows {
				g.stickyOff = false
			}
		}
	}
}

func hostKeyOf(rawURL, proxy string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return proxy + "|" + rawURL
	}
	h := u.Host
	if u.Port() == "" {
		switch u.Scheme {
		case "https":
			h += ":443"
		case "http":
			h += ":80"
		}
	}
	return proxy + "|" + h
}

// buildHostGroups 把通道按出口主机归并，并挂回 lane.host。
func buildHostGroups(lanes []*lane) []*hostGroup {
	idx := make(map[string]*hostGroup, len(lanes))
	var out []*hostGroup
	for _, ln := range lanes {
		k := hostKeyOf(ln.url, ln.proxy)
		g, ok := idx[k]
		if !ok {
			g = &hostGroup{key: k, cap: 1}
			idx[k] = g
			out = append(out, g)
		}
		g.lanes = append(g.lanes, ln)
		ln.host = g
	}
	return out
}

// selectPrimaryHosts 按 -rpx 选出「主动参与并行」的主机，其余保留为备用。
//
// 选法用主机 key 的字典序（固定模式要可复现）；探测出速率后由
// promoteFastestHosts 按实测速率重排（仅动态模式）。
func (t *task) selectPrimaryHosts(limit int) {
	t.primary = make(map[string]bool, len(t.hosts))
	if limit <= 0 {
		limit = 1
	}
	if limit > len(t.hosts) {
		limit = len(t.hosts)
	}
	idx := make([]*hostGroup, len(t.hosts))
	copy(idx, t.hosts)
	sort.SliceStable(idx, func(i, j int) bool { return idx[i].key < idx[j].key })
	for i := 0; i < limit; i++ {
		t.primary[idx[i].key] = true
	}
}

// promoteFastestHosts 在拿到探测结果后，按实测吞吐重新选主动主机。
func (t *task) promoteFastestHosts(limit int) {
	if limit <= 0 || limit >= len(t.hosts) {
		return
	}
	idx := make([]*hostGroup, len(t.hosts))
	copy(idx, t.hosts)
	sort.SliceStable(idx, func(i, j int) bool {
		var si, sj float64
		for _, ln := range idx[i].lanes {
			si += float64(ln.speed)
		}
		for _, ln := range idx[j].lanes {
			sj += float64(ln.speed)
		}
		if si != sj {
			return si > sj
		}
		return idx[i].key < idx[j].key
	})
	t.primary = make(map[string]bool, limit)
	for i := 0; i < limit; i++ {
		t.primary[idx[i].key] = true
	}
}
//
// 组间按实测速率分（固定模式按组大小的均分），每台主机至少 1 个席位、
// 至多 MaxPerHost；组内不再细分，由 hostGroup.inflight 统一约束，
// 因为同一出口主机上的多条通道通常是等价的。
// distributeSlots 把任务的席位数分到主机组，再落到通道。
func (t *task) distributeSlots() {
	if len(t.hosts) == 0 {
		return
	}
	var usable []*hostGroup
	for _, g := range t.hosts {
		// 只要组里还有一条通道可用就算这台主机可用——
		// 快速启动时同一主机下的其它通道可能还在探测。
		for _, ln := range g.lanes {
			if ln.usable() {
				usable = append(usable, g)
				break
			}
		}
	}
	if len(usable) == 0 || t.slots <= 0 {
		for _, g := range t.hosts {
			g.cap = 0
			for _, ln := range g.lanes {
				ln.cap = 0
			}
		}
		return
	}

	// 组间权重：固定模式用组内通道数（规则固定、可复现），动态模式用实测速率。
	weight := func(g *hostGroup) float64 {
		if t.dynamic {
			var s float64
			for _, ln := range g.lanes {
				s += float64(ln.speed)
			}
			if s <= 0 {
				return 1
			}
			return s
		}
		return float64(len(g.lanes))
	}

	sort.SliceStable(usable, func(i, j int) bool { return usable[i].key < usable[j].key })
	var sum float64
	for _, g := range usable {
		sum += weight(g)
	}

	per := t.slots / len(usable)
	if per < 1 {
		per = 1
	}
	left := t.slots
	for _, g := range usable {
		q := per
		if sum > 0 {
			q = int(float64(t.slots) * weight(g) / sum)
		}
		if q < 1 {
			q = 1
		}
		if q > t.maxPerHost {
			q = t.maxPerHost
		}
		if q > left {
			q = left
		}
		if q < 0 {
			q = 0
		}
		g.cap = q
		left -= q
	}
	// 余量给最快的那台（固定模式下按 key 顺序，保持可复现）。
	if left > 0 {
		for _, g := range usable {
			if left == 0 {
				break
			}
			if g.cap < t.maxPerHost {
				g.cap++
				left--
			}
		}
	}

	for _, g := range t.hosts {
		for _, ln := range g.lanes {
			ln.cap = g.cap
		}
	}
}
