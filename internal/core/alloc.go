package core

import "sort"

// slotDemand 是分配器的输入。
type slotDemand struct {
	ID     TaskID
	Remain int64 // 剩余字节 s_i
	Absorb int   // 吸收上限 R_i：这个任务最多能吃下几个席位
}

// allocEntry 是注水过程中的一项。
type allocEntry struct {
	id     TaskID
	w      float64
	absorb int
	share  float64 // 尚未触顶时的连续解
}

// allocateWithFloor 先给每个任务预留 floor 个席位（-pm 的保底），
// 剩下的容量再按权重分配。
//
// 这就是「-pm 与 -dp 互斥」的物理含义：一个是先扣后分，一个是全池按需。
func allocateWithFloor(capacity int, ds []slotDemand, weight func(slotDemand) float64, floor, rotate int) map[TaskID]int {
	if floor <= 0 {
		return allocate(capacity, ds, weight, rotate)
	}
	out := make(map[TaskID]int, len(ds))
	rest := make([]slotDemand, len(ds))
	copy(rest, ds)

	left := capacity
	for i := range rest {
		r := floor
		if r > rest[i].Absorb {
			r = rest[i].Absorb
		}
		if r > left {
			r = left
		}
		if r < 0 {
			r = 0
		}
		out[rest[i].ID] += r
		left -= r
		rest[i].Absorb -= r
		if rest[i].Absorb < 0 {
			rest[i].Absorb = 0
		}
	}
	for id, v := range allocate(left, rest, weight, rotate) {
		out[id] += v
	}
	return out
}

// allocate 把 capacity 个席位分给各任务。
//
// weight 决定「谁优先」：
//   - 固定模式用 absorb：不看实测速率，规则可复现；
//   - 动态模式用 remain：按剩余量注水，等价于让所有任务同时完成，
//     也就是 makespan 最优。
//
// rotate 用于「席位比任务还少」时决定谁先跑，避免同一批任务永远饿死。
//
// 两个不变量（测试里逐条断言）：
//  1. 每个任务的席位数 ≤ 它的吸收上限；
//  2. 在席位够用时，任何还有剩余工作的任务至少拿到 1 个。
func allocate(capacity int, ds []slotDemand, weight func(slotDemand) float64, rotate int) map[TaskID]int {
	out := make(map[TaskID]int, len(ds))
	if capacity <= 0 || len(ds) == 0 {
		return out
	}

	var items []*allocEntry
	for _, d := range ds {
		if d.Remain <= 0 || d.Absorb <= 0 {
			continue
		}
		w := weight(d)
		if w <= 0 {
			w = 1
		}
		items = append(items, &allocEntry{id: d.ID, w: w, absorb: d.Absorb})
	}
	if len(items) == 0 {
		return out
	}

	// 注水：按权重分配，触顶的拿满后退出，剩下的重新分配。
	free := items
	assigned := 0
	for len(free) > 0 {
		rem := capacity - assigned
		if rem <= 0 {
			break
		}
		var freeW float64
		for _, it := range free {
			freeW += it.w
		}
		if freeW <= 0 {
			break
		}

		var next []*allocEntry
		capped := false
		for _, it := range free {
			share := float64(rem) * it.w / freeW
			if share >= float64(it.absorb) {
				out[it.id] = it.absorb
				assigned += it.absorb
				capped = true
				continue
			}
			it.share = share
			next = append(next, it)
		}
		if !capped {
			integerize(out, next, capacity-assigned)
			break
		}
		free = next
	}

	antiStarvation(out, items, capacity, rotate)
	return out
}

// integerize 用最大余数法把连续解落到整数，保证总和恰好等于 budget。
func integerize(out map[TaskID]int, items []*allocEntry, budget int) {
	if budget < 0 {
		budget = 0
	}
	type cand struct {
		id     TaskID
		fl     int
		frac   float64
		absorb int
	}
	cs := make([]cand, 0, len(items))
	sum := 0
	for _, it := range items {
		fl := int(it.share)
		if fl > it.absorb {
			fl = it.absorb
		}
		if fl < 0 {
			fl = 0
		}
		cs = append(cs, cand{id: it.id, fl: fl, frac: it.share - float64(fl), absorb: it.absorb})
		sum += fl
	}
	left := budget - sum
	sort.Slice(cs, func(i, j int) bool {
		if cs[i].frac != cs[j].frac {
			return cs[i].frac > cs[j].frac
		}
		return cs[i].id < cs[j].id // 定序，保证可复现
	})
	for i := 0; left > 0 && i < len(cs); i++ {
		if cs[i].fl < cs[i].absorb {
			cs[i].fl++
			left--
		}
	}
	for _, c := range cs {
		if c.fl > 0 {
			out[c.id] = c.fl
		}
	}
}

// antiStarvation 保证「有剩余工作的任务不会因为席位被别的任务吃光而永远不动」。
//
// 席位够（capacity ≥ 任务数）时每人至少 1，从当前最大的那个身上借；
// 席位不够时按 rotate 轮转，保证每个任务迟早会被排到一次。
func antiStarvation(out map[TaskID]int, items []*allocEntry, capacity, rotate int) {
	if capacity <= 0 {
		return
	}
	var zero []TaskID
	for _, it := range items {
		if out[it.id] == 0 {
			zero = append(zero, it.id)
		}
	}
	if len(zero) == 0 {
		return
	}
	sort.Slice(zero, func(i, j int) bool { return zero[i] < zero[j] })

	if capacity < len(items) {
		// 席位比任务少：不看已有分配，直接轮转挑 capacity 个各给 1，
		// 避免「有的拿 2 个、有的永远 0 个」。
		for _, it := range items {
			out[it.id] = 0
		}
		start := rotate % len(items)
		for i := 0; i < capacity && i < len(items); i++ {
			out[items[(start+i)%len(items)].id] = 1
		}
		return
	}

	for _, id := range zero {
		var victim TaskID
		best := 0
		for _, it := range items {
			if v := out[it.id]; v > best {
				best, victim = v, it.id
			}
		}
		if best <= 1 {
			return
		}
		out[victim] = best - 1
		out[id] = 1
	}
}
