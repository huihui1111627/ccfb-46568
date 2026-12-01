package sim

import (
	"fmt"
	"math/rand"
	"sort"
)

// Engine is the whole simulated network plus its run state.
type Engine struct {
	Devices  []*Device
	Links    []*Link
	Flows    []FlowSpec
	FlowStat []*FlowMetrics
	Profile  Profile
	Seed     int64
	Tick     int64
	MaxTicks int64
	RNG      *rand.Rand

	// global counters
	GlobalLosslessDrops int64 // true headroom violations (must stay zero)
	GlobalLossyDrops    int64
	GlobalWatchdogDrops int64 // deliberate discard at a masked storm NIC
	GlobalRxBytes       int64
	GlobalTxBytes       int64
	innocentBytes       int64 // cumulative innocent-collateral byte-ticks

	Events    []Event
	eventCap  int
	seq       int64
	pktSeq    int64
	refreshAt map[qref]int64 // next tick a held pause must be re-advertised
	cycleTick int64          // last tick a PFC dependency cycle was observed

	// ForceRoutes, when set, overrides BFS for specific (src,dst) pairs so a
	// scenario can engineer an exact buffer-dependency cycle.
	ForceRoutes map[routeKey]int

	// Detections is the durable log of watchdog/deadlock outcomes. Unlike
	// the rolling Events window it is never overwritten.
	Detections []DetectionDTO

	// time series sampled for the UI charts
	Samples []Sample
}

type qref struct{ dev, port, pri int }

// routeKey identifies one (source device, destination device) route.
type routeKey struct{ src, dst int }

// Sample is one periodically recorded global snapshot for charts.
type Sample struct {
	Tick            int64 `json:"tick"`
	RxBytes         int64 `json:"rxBytes"`
	TxBytes         int64 `json:"txBytes"`
	LossyDrops      int64 `json:"lossyDrops"`
	LosslessDrops   int64 `json:"losslessDrops"`
	PausedQueues    int   `json:"pausedQueues"`
	BlockedQueues   int   `json:"blockedQueues"`
	IsolatedPorts   int   `json:"isolatedPorts"`
	TotalQueueBytes int   `json:"totalQueueBytes"`
	InnocentBT      int64 `json:"innocentByteTicks"`
}

// NewEngine constructs an empty engine.
func NewEngine(seed int64, profile Profile, maxTicks int64) *Engine {
	return &Engine{
		Profile:   profile,
		Seed:      seed,
		MaxTicks:  maxTicks,
		RNG:       rand.New(rand.NewSource(seed)),
		Events:    make([]Event, 0, 512),
		eventCap:  400,
		refreshAt: make(map[qref]int64),
		cycleTick: -1,
	}
}

func (e *Engine) addSwitch(name string, x, y float64) *Device {
	d := &Device{
		ID: len(e.Devices), Name: name, Kind: KindSwitch,
		Routes: map[int]int{}, XY: [2]float64{x, y},
	}
	e.Devices = append(e.Devices, d)
	return d
}

func (e *Engine) addServer(name string, drainRate int, x, y float64) *Device {
	d := &Device{
		ID: len(e.Devices), Name: name, Kind: KindServer,
		Routes: map[int]int{}, DrainRate: drainRate, XY: [2]float64{x, y},
	}
	e.Devices = append(e.Devices, d)
	return d
}

func (d *Device) newPort() *Port {
	p := &Port{
		ID: len(d.Ports), Name: fmt.Sprintf("%s/p%d", d.Name, len(d.Ports)),
		Device: d, PeerDev: -1, PeerPort: -1, Up: true,
		IsolateAt: -1,
	}
	for pri := 0; pri < NumPri; pri++ {
		p.Ingress[pri] = newQueue(pri)
		p.Egress[pri] = newQueue(pri)
	}
	d.Ports = append(d.Ports, p)
	return p
}

func newQueue(pri int) *Queue {
	return &Queue{
		Pri: pri, Lossy: !IsLossless(pri), LastPauseSeen: -1,
		BlockedTick: -1, PauseOrigin: -1,
	}
}

// headroomBytes computes the guaranteed buffer that must still be accepted
// after XOff is hit. Two sources of in-flight bytes are covered:
//
//  1. every frame already serialized onto the wire when the neighbor
//     receives the pause frame — rate * one-way propagation delay;
//  2. frames that were mid-serialization (or queued just behind them) when
//     the pause frame was generated, which cannot be preempted.
//
// Longer links and faster rates leave more bytes in flight, so both
// increase the reservation. A 1.25 safety margin plus one full frame covers
// scheduler/quantum granularity.
func headroomBytes(rateGbps, lengthM int) int {
	bps := float64(rateGbps) * 1e9 / 8
	propSec := float64(lengthM) / 2e8   // signal ~2/3 c
	serSec := float64(PacketSize) / bps // one frame serialization
	hw := int(bps*(propSec+2*serSec)*1.25) + PacketSize
	// round up to whole frames
	return ((hw + PacketSize - 1) / PacketSize) * PacketSize
}

// link wires two devices with a full-duplex link, creating a fresh port on
// each side, and sizes every lossless ingress queue using the headroom
// guarantee.
func (e *Engine) link(a, b *Device, rateGbps, lengthM int) *Link {
	pa, pb := a.newPort(), b.newPort()
	return e.connect(pa, pb, rateGbps, lengthM)
}

// connect wires two existing ports with a full-duplex link.
func (e *Engine) connect(pa, pb *Port, rateGbps, lengthM int) *Link {
	a, b := pa.Device, pb.Device
	ap, bp := pa.ID, pb.ID
	bytesPerTick := rateGbps * 1e9 / 8 / (1e9 / TickNS) // rate*TickNS/8
	if bytesPerTick < 1 {
		bytesPerTick = 1
	}
	prop := (lengthM*TickNS)/200 + 1 // delay in ticks, minimum 1
	ln := &Link{
		A: PortRef{a.ID, ap}, B: PortRef{b.ID, bp},
		RateGbps: rateGbps, LengthM: lengthM, PropTicks: prop,
		BytesPerTick: bytesPerTick,
	}
	pa.PeerDev, pa.PeerPort, pa.Link = b.ID, bp, ln
	pb.PeerDev, pb.PeerPort, pb.Link = a.ID, ap, ln
	e.Links = append(e.Links, ln)

	hw := headroomBytes(rateGbps, lengthM)
	for _, p := range []*Port{pa, pb} {
		e.sizePortQueues(p, hw)
	}
	return ln
}

// sizePortQueues applies profile limits to both the ingress (PFC-aware,
// XOff + headroom) and egress (scheduling buffer) queues of a port.
func (e *Engine) sizePortQueues(p *Port, hw int) {
	for pri := 0; pri < NumPri; pri++ {
		iq := p.Ingress[pri]
		iq.Headroom = hw
		if iq.Lossy {
			iq.Limit = e.Profile.LossyCapBytes[pri]
			iq.XOff = iq.Limit
		} else {
			iq.XOff = e.Profile.XOffBytes[pri]
			iq.XOn = e.Profile.XOnBytes[pri]
			iq.Limit = iq.XOff + hw
		}
		// egress scheduling buffers share the profile's per-class sizing.
		eq := p.Egress[pri]
		if eq.Lossy {
			eq.Limit = e.Profile.LossyCapBytes[pri]
		} else {
			eq.Limit = e.Profile.XOffBytes[pri] + hw
		}
	}
}

// configureQueueBuffers (re)applies profile thresholds after construction;
// connect() already does it, this is used when the profile changes at reset.
func (e *Engine) configureQueueBuffers() {
	for _, d := range e.Devices {
		for _, p := range d.Ports {
			hw := 0
			if p.Link != nil {
				hw = headroomBytes(p.Link.RateGbps, p.Link.LengthM)
			}
			e.sizePortQueues(p, hw)
		}
	}
}

// recomputeRoutes runs BFS from every device over only the ports that are up
// (isolated ports are excluded), so deadlock isolation immediately produces
// alternative paths.
func (e *Engine) recomputeRoutes() {
	for _, src := range e.Devices {
		src.Routes = map[int]int{}
		type node struct{ dev, inPort int }
		visited := map[int]bool{src.ID: true}
		queue := []node{}
		// seed with neighbors reachable through up ports, recording the
		// source's egress port as the route.
		ports := append([]*Port(nil), src.Ports...)
		sort.Slice(ports, func(i, j int) bool { return ports[i].ID < ports[j].ID })
		for _, p := range ports {
			if !p.Up || p.Isolated || p.PeerDev < 0 {
				continue
			}
			if !visited[p.PeerDev] {
				visited[p.PeerDev] = true
				src.Routes[p.PeerDev] = p.ID
				queue = append(queue, node{p.PeerDev, p.PeerPort})
			}
		}
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			d := e.Devices[cur.dev]
			dp := d.Ports[cur.inPort]
			for _, p := range d.Ports {
				if p == dp || !p.Up || p.Isolated || p.PeerDev < 0 {
					continue
				}
				if !visited[p.PeerDev] {
					visited[p.PeerDev] = true
					src.Routes[p.PeerDev] = src.Routes[cur.dev]
					queue = append(queue, node{p.PeerDev, p.PeerPort})
				}
			}
		}
		// engineered overrides (e.g. deterministic ring deadlock)
		for k, portID := range e.ForceRoutes {
			if k.src == src.ID {
				src.Routes[k.dst] = portID
			}
		}
	}
}

// WatchdogDropCount returns deliberate discards at masked storm NICs.
func (e *Engine) WatchdogDropCount() int64 { return e.GlobalWatchdogDrops }

// InnocentTotal returns cumulative innocent-collateral byte-ticks.
func (e *Engine) InnocentTotal() int64 { return e.innocentBytes }

// initFlowStats builds the per-flow accounting slice.
func (e *Engine) initFlowStats() {
	e.FlowStat = make([]*FlowMetrics, len(e.Flows))
	for i, f := range e.Flows {
		e.FlowStat[i] = &FlowMetrics{
			Spec: f, RootCauses: map[int]int64{},
		}
	}
}

// drainRate converts a line-rate Gbps and a drain fraction into bytes/tick,
// with a floor of one frame's worth per tick so a slow host still drains.
func drainRate(lineGbps float64, fraction float64) int {
	r := int(lineGbps * fraction * float64(TickNS) / 8)
	if r < 1 {
		r = 1
	}
	return r
}

// ---------------------------------------------------------------------------
// Scenario factories. Every factory is deterministic for a given seed:
// randomness only jitters flow start times and inter-arrival gaps.
// ---------------------------------------------------------------------------

// ScenarioInfo describes a stock scenario for the UI.
type ScenarioInfo struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Desc string `json:"desc"`
}

// Scenarios lists all stock scenarios.
func Scenarios() []ScenarioInfo {
	return []ScenarioInfo{
		{"incast-storm", "网卡暂停风暴", "单交换机下多打一；接收端网卡故障持续发暂停，验证看门狗识别并忽略"},
		{"incast-slow", "慢服务器(正常PFC)", "接收端处理慢但行为正常，暂停周期性恢复，验证不误报且无损零丢包"},
		{"leafspine-innocent", "叶脊网无辜流量", "慢存储节点引发逐跳暂停，统计无关流量被牵连的字节-时间"},
		{"ring-deadlock", "环网死锁隔离", "环形拓扑+循环路由依赖形成PFC死锁，超时端口隔离并自动改路"},
		{"longlink-mixed", "长链路混合流量", "50m/100G链路放大headroom，无损与普通流量共口，验证普通流量不被暂停"},
	}
}

// BuildScenario constructs one of the stock scenarios fully wired and ready
// to run.
func BuildScenario(kind string, seed int64, profile Profile, ticks int64) (*Engine, error) {
	e := NewEngine(seed, profile, ticks)
	switch kind {
	case "incast-storm":
		buildIncastStorm(e)
	case "incast-slow":
		buildIncastSlow(e)
	case "leafspine-innocent":
		buildLeafSpine(e)
	case "ring-deadlock":
		buildRing(e)
	case "longlink-mixed":
		buildLongLink(e)
	default:
		return nil, fmt.Errorf("unknown scenario %q", kind)
	}
	e.configureQueueBuffers()
	e.recomputeRoutes()
	e.initFlowStats()
	return e, nil
}

// incast-storm: one switch, 5 senders -> 1 faulty receiver whose NIC
// continuously emits PFC pause on p3 regardless of occupancy.
func buildIncastStorm(e *Engine) {
	sw := e.addSwitch("SW1", 400, 200)
	const nSenders = 5
	senders := make([]*Device, nSenders)
	for i := range senders {
		senders[i] = e.addServer(fmt.Sprintf("h%d", i), 0,
			float64(80+i*150), 420)
	}
	rcv := e.addServer("hR", 0, 400, 60)
	rcv.PauseStorm = true
	for _, s := range senders {
		e.link(s, sw, 25, 5)
	}
	e.link(rcv, sw, 25, 5)

	base := int64(2000)
	for i, s := range senders {
		start := base + int64(e.RNG.Intn(400))
		e.addFlow(fmt.Sprintf("f%d", i), s.ID, rcv.ID, P3, 6, start, 0)
	}
	// a lossy flow on the same egress port must keep moving while p3 is
	// paused by the faulty NIC.
	e.addFlow("bg0", senders[0].ID, senders[1].ID, P0, 4, base, 0)
	// heavy lossy incast onto a healthy host: many senders oversubscribe the
	// one 25G egress, so lossy queues tail-drop while lossless p3 stays safe.
	for i, s := range senders {
		if i == 1 {
			continue
		}
		e.addFlow(fmt.Sprintf("be%d", i), s.ID, senders[1].ID, P1, 9,
			base+int64(e.RNG.Intn(200)), 0)
	}
}

// incast-slow: same shape but the receiver is merely slow (45% drain).
// Pause oscillates on/off; the watchdog must NOT fire.
func buildIncastSlow(e *Engine) {
	sw := e.addSwitch("SW1", 400, 200)
	const nSenders = 4
	senders := make([]*Device, nSenders)
	for i := range senders {
		senders[i] = e.addServer(fmt.Sprintf("h%d", i), 0,
			float64(120+i*180), 420)
	}
	slow := e.addServer("hSlow", 0, 400, 60)
	slow.DrainRate = drainRate(25, 0.45)
	for _, s := range senders {
		e.link(s, sw, 25, 5)
	}
	e.link(slow, sw, 25, 5)
	base := int64(2000)
	for i, s := range senders {
		e.addFlow(fmt.Sprintf("ll%d", i), s.ID, slow.ID, P2, 6,
			base+int64(e.RNG.Intn(300)), 0)
	}
	e.addFlow("bg1", senders[0].ID, senders[3].ID, P1, 4, base, 0)
}

// leafspine-innocent: 2 spines, 4 leaves, storage servers under leaves 0/1.
// A slow storage node pulls pause hop-by-hop up to the spine; unrelated
// east-west flows between leaves 2/3 share those uplinks and are charged as
// innocent traffic.
func buildLeafSpine(e *Engine) {
	sp0 := e.addSwitch("SP0", 300, 90)
	sp1 := e.addSwitch("SP1", 600, 90)
	leaves := make([]*Device, 4)
	for i := range leaves {
		leaves[i] = e.addSwitch(fmt.Sprintf("LF%d", i),
			float64(120+i*240), 280)
	}
	// full mesh leaf<->spine
	for _, lf := range leaves {
		e.link(lf, sp0, 100, 10)
		e.link(lf, sp1, 100, 10)
	}
	slowStore := e.addServer("store-slow", 0, 120, 470)
	slowStore.DrainRate = drainRate(25, 0.35)
	store2 := e.addServer("store2", 0, 360, 470)
	victims := make([]*Device, 2)
	for i := range victims {
		victims[i] = e.addServer(fmt.Sprintf("vm%d", i), 0,
			float64(600+i*180), 470)
	}
	for _, s := range []*Device{slowStore, store2} {
		e.link(s, leaves[0], 25, 5)
	}
	for i, s := range victims {
		e.link(s, leaves[2+i%2], 25, 5)
	}
	base := int64(3000)
	// heavy lossless incast toward the slow store -> persistent backpressure
	for i := 0; i < 4; i++ {
		src := store2
		if i >= 2 {
			src = victims[i-2]
		}
		e.addFlow(fmt.Sprintf("st%d", i), src.ID, slowStore.ID, P3, 7,
			base+int64(e.RNG.Intn(500)), 0)
	}
	// unrelated east-west lossless flows over the same uplinks
	e.addFlow("inn0", victims[0].ID, victims[1].ID, P2, 6, base+800, 0)
	e.addFlow("inn1", victims[1].ID, victims[0].ID, P2, 6, base+900, 0)
	// lossy background that must survive the p2/p3 pauses
	e.addFlow("be0", victims[0].ID, store2.ID, P0, 5, base, 0)
}

// ring-deadlock: 4 switches in a ring, one host per switch. Every flow is
// forced onto the clockwise path, so each ring link carries traffic that
// needs the *next* link's buffers — a textbook circular buffer dependency
// (PFC deadlock). The hosts drain at 60%, so NIC pauses oscillate and the
// watchdog stays quiet while the fabric deadlocks; isolation must break it.
func buildRing(e *Engine) {
	const n = 4
	sw := make([]*Device, n)
	hosts := make([]*Device, n)
	xs := []float64{200, 600, 600, 200}
	ys := []float64{120, 120, 380, 380}
	for i := 0; i < n; i++ {
		sw[i] = e.addSwitch(fmt.Sprintf("S%d", i), xs[i], ys[i])
		hosts[i] = e.addServer(fmt.Sprintf("h%d", i), 0,
			xs[i], ys[i]+150)
		hosts[i].DrainRate = drainRate(25, 0.6)
	}
	// ring link on port 0 of each switch: S(i) p0 -> S(i+1) p0 (clockwise).
	// The ring runs slower than the access links (5G vs 25G) so it is the
	// bottleneck and ring ingress queues fill first, forcing switch-to-
	// switch PFC rather than only access-link backpressure.
	ringPort := make([]int, n)
	for i := 0; i < n; i++ {
		j := (i + 1) % n
		pa, pb := sw[i].newPort(), sw[j].newPort()
		ringPort[i] = pa.ID
		e.connect(pa, pb, 5, 20)
	}
	for i := 0; i < n; i++ {
		e.link(hosts[i], sw[i], 25, 5)
	}
	// force every switch to route every *remote* ring host out its clockwise
	// ring port, regardless of BFS distance — this is what makes the buffer
	// dependency wrap all the way around the ring instead of short-cutting.
	e.ForceRoutes = map[routeKey]int{}
	for i := 0; i < n; i++ {
		for h := 0; h < n; h++ {
			if h == i {
				continue // local host reached via the host port
			}
			e.ForceRoutes[routeKey{sw[i].ID, hosts[h].ID}] = ringPort[i]
		}
	}
	base := int64(3000)
	// Each host opens two flows to both non-local remote hosts, at 4 Gbps.
	// Every clockwise ring link then carries >10 G of offered load, so each
	// switch's clockwise egress stays full and PFC backpressure closes a
	// full S0->S1->S2->S3->S0 circular wait.
	for i := 0; i < n; i++ {
		for k := 1; k < n; k++ {
			dst := (i + k) % n
			e.addFlow(fmt.Sprintf("r%d-%d", i, dst), hosts[i].ID, hosts[dst].ID,
				P3, 4.0, base+int64(e.RNG.Intn(300)), 0)
		}
	}
}

// longlink-mixed: two switches over a 50 m / 100 Gbps link; lossless and
// lossy flows share every egress. Headroom is visibly large; lossy flows
// tail-drop under congestion but never halt for PFC.
func buildLongLink(e *Engine) {
	sw0 := e.addSwitch("SW-A", 260, 220)
	sw1 := e.addSwitch("SW-B", 640, 220)
	e.link(sw0, sw1, 100, 50)
	srcs := make([]*Device, 3)
	dsts := make([]*Device, 3)
	for i := range srcs {
		srcs[i] = e.addServer(fmt.Sprintf("src%d", i), 0,
			float64(80+i*110), 420)
		dsts[i] = e.addServer(fmt.Sprintf("dst%d", i), 0,
			float64(560+i*110), 60)
		e.link(srcs[i], sw0, 25, 5)
		e.link(dsts[i], sw1, 25, 5)
	}
	dsts[0].DrainRate = drainRate(25, 0.4)
	base := int64(2000)
	e.addFlow("ll-a", srcs[0].ID, dsts[0].ID, P3, 8, base, 0)
	e.addFlow("ll-b", srcs[1].ID, dsts[1].ID, P2, 8, base+100, 0)
	e.addFlow("be-a", srcs[2].ID, dsts[2].ID, P0, 9, base+200, 0)
	e.addFlow("be-b", srcs[1].ID, dsts[0].ID, P1, 6, base+300, 0)
}

func (e *Engine) addFlow(name string, src, dst, pri int, gbps float64, start, end int64) {
	if end == 0 {
		end = e.MaxTicks
	}
	e.Flows = append(e.Flows, FlowSpec{
		ID: len(e.Flows), Name: name, Src: src, Dst: dst, Pri: pri,
		RateGbps: gbps, StartTick: start, EndTick: end,
	})
}
