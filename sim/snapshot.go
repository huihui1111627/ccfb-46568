package sim

import "fmt"

// This file builds plain-data snapshots consumed by the HTTP API and the
// web UI. Nothing here mutates engine state.

// Snapshot is the full UI state for one tick.
type Snapshot struct {
	Tick       int64          `json:"tick"`
	MaxTicks   int64          `json:"maxTicks"`
	TickNS     int            `json:"tickNS"`
	Running    bool           `json:"running"`
	Scenario   string         `json:"scenario"`
	Profile    Profile        `json:"profile"`
	Devices    []DevDTO       `json:"devices"`
	Links      []LinkDTO      `json:"links"`
	Queues     []QueueDTO     `json:"queues"`
	PauseEdges []PauseEdgeDTO `json:"pauseEdges"`
	Cycles     [][]string     `json:"cycles"`
	Events     []Event        `json:"events"`
	Flows      []FlowDTO      `json:"flows"`
	Samples    []Sample       `json:"samples"`
	Totals     TotalsDTO      `json:"totals"`
	Detections []DetectionDTO `json:"detections"`
	Headroom   []HeadroomDTO  `json:"headroom"`
}

// DevDTO describes a device node.
type DevDTO struct {
	ID         int        `json:"id"`
	Name       string     `json:"name"`
	Kind       string     `json:"kind"`
	XY         [2]float64 `json:"xy"`
	PauseStorm bool       `json:"pauseStorm"`
	DrainRate  int        `json:"drainRate"`
}

// LinkDTO describes a wired link and its geometry.
type LinkDTO struct {
	A, B         PortRef `json:"-"`
	ADev         int     `json:"aDev"`
	APort        int     `json:"aPort"`
	BDev         int     `json:"bDev"`
	BPort        int     `json:"bPort"`
	RateGbps     int     `json:"rateGbps"`
	LengthM      int     `json:"lengthM"`
	PropTicks    int     `json:"propTicks"`
	BytesPerTick int     `json:"bytesPerTick"`
	Isolated     bool    `json:"isolated"`
	InFlightAB   int     `json:"inFlightAB"`
	InFlightBA   int     `json:"inFlightBA"`
}

// QueueDTO is one (port, priority) buffer view.
type QueueDTO struct {
	Dev          int     `json:"dev"`
	DevName      string  `json:"devName"`
	Port         int     `json:"port"`
	PortName     string  `json:"portName"`
	Side         string  `json:"side"` // "ingress" or "egress"
	Pri          int     `json:"pri"`
	Lossy        bool    `json:"lossy"`
	Bytes        int     `json:"bytes"`
	Limit        int     `json:"limit"`
	Headroom     int     `json:"headroom"`
	XOff         int     `json:"xoff"`
	XOn          int     `json:"xon"`
	FillPct      float64 `json:"fillPct"`
	Paused       bool    `json:"paused"`
	Blocked      bool    `json:"blocked"`
	PauseHold    int     `json:"pauseHold"`
	PauseTicks   int64   `json:"pauseTicks"`
	PauseSent    int64   `json:"pauseSent"`
	ResumeSent   int64   `json:"resumeSent"`
	PauseIgnored int64   `json:"pauseIgnored"`
	DropBytes    int64   `json:"dropBytes"`
	EnqBytes     int64   `json:"enqBytes"`
	MaxBytes     int     `json:"maxBytes"`
	MaxHoldTicks int     `json:"maxHoldTicks"`
	PauseOrigin  int     `json:"pauseOrigin"`
	Isolated     bool    `json:"isolated"`
	PeerDev      int     `json:"peerDev"`
	EgressHold   int     `json:"egressHold"`
}

// PauseEdgeDTO is one directed dependency: the source port is paused
// because the sink port (or its downstream chain) asked it to.
type PauseEdgeDTO struct {
	From    string `json:"from"` // "dev/port"
	To      string `json:"to"`
	FromDev int    `json:"fromDev"`
	ToDev   int    `json:"toDev"`
	Pri     int    `json:"pri"`
	Root    int    `json:"root"`
	Direct  bool   `json:"direct"` // direct PFC frame vs propagated chain
}

// FlowDTO is the per-flow traffic + collateral view.
type FlowDTO struct {
	ID                 int              `json:"id"`
	Name               string           `json:"name"`
	Src                int              `json:"src"`
	Dst                int              `json:"dst"`
	SrcName            string           `json:"srcName"`
	DstName            string           `json:"dstName"`
	Pri                int              `json:"pri"`
	RateGbps           float64          `json:"rateGbps"`
	TxBytes            int64            `json:"txBytes"`
	RxBytes            int64            `json:"rxBytes"`
	DropBytes          int64            `json:"dropBytes"`
	BlockedByteTicks   int64            `json:"blockedByteTicks"`
	InnocentBlockTicks int64            `json:"innocentBlockTicks"`
	InnocentByteTicks  int64            `json:"innocentByteTicks"`
	MaxQueuedBytes     int              `json:"maxQueuedBytes"`
	RootCauses         map[string]int64 `json:"rootCauses"`
}

// TotalsDTO summarizes the whole network.
type TotalsDTO struct {
	TxBytes           int64 `json:"txBytes"`
	RxBytes           int64 `json:"rxBytes"`
	LossyDrops        int64 `json:"lossyDrops"`
	LosslessDrops     int64 `json:"losslessDrops"`
	WatchdogDrops     int64 `json:"watchdogDrops"`
	InnocentByteTicks int64 `json:"innocentByteTicks"`
	PausedQueues      int   `json:"pausedQueues"`
	BlockedQueues     int   `json:"blockedQueues"`
	IsolatedPorts     int   `json:"isolatedPorts"`
}

// DetectionDTO records a watchdog or deadlock detection outcome.
type DetectionDTO struct {
	Kind       string `json:"kind"` // "watchdog" or "deadlock"
	Dev        int    `json:"dev"`
	Port       int    `json:"port"`
	Pri        int    `json:"pri"`
	PeerDev    int    `json:"peerDev"`
	DetectedAt int64  `json:"detectedAt"`
	ClearedAt  int64  `json:"cleared"` // -1 while active
	Root       int    `json:"root"`
	Detail     string `json:"detail"`
}

// HeadroomDTO explains the reservation of one lossless queue.
type HeadroomDTO struct {
	PortName  string `json:"portName"`
	RateGbps  int    `json:"rateGbps"`
	LengthM   int    `json:"lengthM"`
	PropTicks int    `json:"propTicks"`
	Headroom  int    `json:"headroom"`
	XOff      int    `json:"xoff"`
	Limit     int    `json:"limit"`
}

func portKey(dev, port int) string {
	return itoa(dev) + "/" + itoa(port)
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	neg := i < 0
	if neg {
		i = -i
	}
	var b [20]byte
	n := len(b)
	for i > 0 {
		n--
		b[n] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		n--
		b[n] = '-'
	}
	return string(b[n:])
}

// Snapshot builds the UI DTO for the current engine state.
func (e *Engine) Snapshot(running bool, scenario string) Snapshot {
	snap := Snapshot{
		Tick: e.Tick, MaxTicks: e.MaxTicks, TickNS: TickNS, Running: running,
		Scenario: scenario, Profile: e.Profile,
		Events:     append([]Event{}, e.Events...),
		Samples:    append([]Sample{}, e.Samples...),
		Cycles:     [][]string{},
		Detections: []DetectionDTO{},
		PauseEdges: []PauseEdgeDTO{},
	}

	for _, d := range e.Devices {
		kind := "switch"
		if d.Kind == KindServer {
			kind = "server"
		}
		snap.Devices = append(snap.Devices, DevDTO{
			ID: d.ID, Name: d.Name, Kind: kind, XY: d.XY,
			PauseStorm: d.PauseStorm, DrainRate: d.DrainRate,
		})
	}

	for _, ln := range e.Links {
		snap.Links = append(snap.Links, LinkDTO{
			A: ln.A, B: ln.B, ADev: ln.A.Dev, APort: ln.A.Port,
			BDev: ln.B.Dev, BPort: ln.B.Port,
			RateGbps: ln.RateGbps, LengthM: ln.LengthM,
			PropTicks: ln.PropTicks, BytesPerTick: ln.BytesPerTick,
			Isolated:   e.Devices[ln.A.Dev].Ports[ln.A.Port].Isolated,
			InFlightAB: len(ln.InFlightAtoB), InFlightBA: len(ln.InFlightBtoA),
		})
	}

	for _, d := range e.Devices {
		for _, p := range d.Ports {
			for side, qs := range map[string][NumPri]*Queue{
				"ingress": p.Ingress, "egress": p.Egress,
			} {
				for pri, q := range qs {
					fill := 0.0
					if q.Limit > 0 {
						fill = float64(q.Bytes) / float64(q.Limit) * 100
					}
					snap.Queues = append(snap.Queues, QueueDTO{
						Dev: d.ID, DevName: d.Name, Port: p.ID, PortName: p.Name,
						Side: side,
						Pri:  pri, Lossy: q.Lossy, Bytes: q.Bytes, Limit: q.Limit,
						Headroom: q.Headroom, XOff: q.XOff, XOn: q.XOn, FillPct: fill,
						Paused: q.Paused, Blocked: q.Blocked, PauseHold: q.PauseHold,
						PauseTicks: q.PauseTicks, PauseSent: q.PauseSent,
						ResumeSent: q.ResumeSent, PauseIgnored: q.PauseIgnored,
						DropBytes: q.DropBytes, EnqBytes: q.EnqBytes,
						MaxBytes: q.MaxBytes, MaxHoldTicks: q.MaxHoldTicks,
						PauseOrigin: q.PauseOrigin, Isolated: p.Isolated,
						PeerDev: p.PeerDev, EgressHold: p.EgressHold[pri],
					})
				}
			}
			if p.Link != nil && !p.Isolated {
				// headroom explanation emitted once per link (A side only)
				if p.Link.A.Dev == d.ID && p.Link.A.Port == p.ID {
					q := p.Ingress[P3]
					snap.Headroom = append(snap.Headroom, HeadroomDTO{
						PortName: p.Name, RateGbps: p.Link.RateGbps,
						LengthM: p.Link.LengthM, PropTicks: p.Link.PropTicks,
						Headroom: q.Headroom, XOff: q.XOff, Limit: q.Limit,
					})
				}
			}
		}
	}

	snap.PauseEdges, snap.Cycles = e.buildPauseGraph()
	snap.Flows = e.buildFlowDTOs()
	snap.Detections = append([]DetectionDTO{}, e.Detections...)

	tot := TotalsDTO{
		TxBytes: e.GlobalTxBytes, RxBytes: e.GlobalRxBytes,
		LossyDrops: e.GlobalLossyDrops, LosslessDrops: e.GlobalLosslessDrops,
		WatchdogDrops: e.GlobalWatchdogDrops, InnocentByteTicks: e.innocentBytes,
	}
	for _, d := range e.Devices {
		for _, p := range d.Ports {
			if p.Isolated {
				tot.IsolatedPorts++
			}
			for _, q := range p.Ingress {
				if q.Paused {
					tot.PausedQueues++
				}
				if q.Blocked {
					tot.BlockedQueues++
				}
			}
		}
	}
	snap.Totals = tot
	return snap
}

// buildPauseGraph constructs directed edges "my egress port -> the
// downstream port whose queue is halting me", one per currently blocked
// lossless egress. Two edge kinds are represented: direct PFC waits and
// fabric saturation (back-pressure) waits. Chained edges trace hop-by-hop
// propagation, and a directed cycle is the deadlock signature.
func (e *Engine) buildPauseGraph() ([]PauseEdgeDTO, [][]string) {
	edges, adj, nodeSet := e.dependencyGraph()
	cycles := findCycles(adj, nodeSet)
	return edges, cycles
}

// dependencyGraph returns the current "egress waits on downstream" edges as
// DTOs plus a raw adjacency map for cycle analysis. It is shared by the UI
// snapshot and the deadlock detector.
func (e *Engine) dependencyGraph() ([]PauseEdgeDTO, map[string][]string, map[string]bool) {
	edges := []PauseEdgeDTO{}
	adj := map[string][]string{}
	nodeSet := map[string]bool{}
	for _, d := range e.Devices {
		for _, p := range d.Ports {
			if p.PeerDev < 0 || p.Isolated {
				continue
			}
			for pri := P2; pri < NumPri; pri++ {
				paused := e.egressPaused(p, pri)
				// A saturation edge only counts once the egress has been
				// unable to drain for a meaningful interval; an egress that
				// merely has a frame in transit this instant must not look
				// like a dependency (that produced spurious cycles).
				saturated := p.SaturatedHold[pri] >= e.Profile.DeadlockTicks/2
				if !paused && !saturated {
					continue
				}
				from := portKey(d.ID, p.ID)
				to := portKey(p.PeerDev, p.PeerPort)
				root := e.neighborPauseRoot(p, pri)
				if root < 0 {
					root = p.PeerDev
				}
				edges = append(edges, PauseEdgeDTO{
					From: from, To: to, FromDev: d.ID, ToDev: p.PeerDev,
					Pri: pri, Root: root, Direct: paused,
				})
				adj[from] = append(adj[from], to)
				nodeSet[from], nodeSet[to] = true, true
			}
		}
	}
	return edges, adj, nodeSet
}

// MaxSaturation exposes the peak fabric-egress saturation hold per port and
// lossless priority; used by diagnostics and tests to tune deadlock timing.
func (e *Engine) MaxSaturation() map[string]int {
	out := map[string]int{}
	for _, d := range e.Devices {
		for _, p := range d.Ports {
			for pri := P2; pri < NumPri; pri++ {
				if p.SaturatedMaxHold[pri] > 0 {
					out[fmt.Sprintf("%s/p%d pri=%d", d.Name, p.ID, pri)] = p.SaturatedMaxHold[pri]
				}
			}
		}
	}
	return out
}

// hasDependencyCycle reports whether the current PFC/saturation dependency
// graph contains any directed cycle. Used by the deadlock detector to
// distinguish a true circular wait from ordinary (acyclic) overload.
func (e *Engine) hasDependencyCycle() bool {
	_, adj, nodes := e.dependencyGraph()
	return len(findCycles(adj, nodes)) > 0
}

// findCycles returns simple directed cycles as node-key lists.
func findCycles(adj map[string][]string, nodes map[string]bool) [][]string {
	const maxCycles = 12
	cycles := [][]string{}
	color := map[string]int{} // 0 white, 1 gray, 2 black
	var stack []string
	seen := map[string]bool{}
	var dfs func(u string)
	dfs = func(u string) {
		color[u] = 1
		stack = append(stack, u)
		for _, v := range adj[u] {
			if len(cycles) >= maxCycles {
				return
			}
			if color[v] == 1 {
				// extract cycle from stack
				start := 0
				for i, s := range stack {
					if s == v {
						start = i
						break
					}
				}
				cyc := append(append([]string{}, stack[start:]...), v)
				key := cycleKey(cyc)
				if !seen[key] {
					seen[key] = true
					cycles = append(cycles, cyc)
				}
			} else if color[v] == 0 {
				dfs(v)
			}
		}
		stack = stack[:len(stack)-1]
		color[u] = 2
	}
	// deterministic node order
	keys := make([]string, 0, len(nodes))
	for k := range nodes {
		keys = append(keys, k)
	}
	// simple insertion sort keeps imports light
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j-1] > keys[j]; j-- {
			keys[j-1], keys[j] = keys[j], keys[j-1]
		}
	}
	for _, k := range keys {
		if color[k] == 0 {
			dfs(k)
		}
		if len(cycles) >= maxCycles {
			break
		}
	}
	return cycles
}

func cycleKey(cyc []string) string {
	// rotate so the lexicographically smallest node leads; ignore closing dup
	body := cyc[:len(cyc)-1]
	minIdx := 0
	for i := 1; i < len(body); i++ {
		if body[i] < body[minIdx] {
			minIdx = i
		}
	}
	out := ""
	for i := range body {
		out += body[(minIdx+i)%len(body)] + ">"
	}
	return out
}

func (e *Engine) buildFlowDTOs() []FlowDTO {
	out := make([]FlowDTO, 0, len(e.FlowStat))
	for _, fm := range e.FlowStat {
		rc := map[string]int64{}
		for root, v := range fm.RootCauses {
			rc[e.Devices[root].Name] = v
		}
		out = append(out, FlowDTO{
			ID: fm.Spec.ID, Name: fm.Spec.Name, Src: fm.Spec.Src, Dst: fm.Spec.Dst,
			SrcName: e.Devices[fm.Spec.Src].Name, DstName: e.Devices[fm.Spec.Dst].Name,
			Pri: fm.Spec.Pri, RateGbps: fm.Spec.RateGbps,
			TxBytes: fm.TxBytes, RxBytes: fm.RxBytes, DropBytes: fm.DropBytes,
			BlockedByteTicks:   fm.BlockedByteTicks,
			InnocentBlockTicks: fm.InnocentBlockTicks,
			InnocentByteTicks:  fm.InnocentByteTicks,
			MaxQueuedBytes:     fm.MaxQueuedBytes, RootCauses: rc,
		})
	}
	return out
}
