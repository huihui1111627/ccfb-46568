// Package sim implements a deterministic, single-process simulation of a
// switched Ethernet network with IEEE 802.1Qbb priority flow control (PFC,
// "per-priority pause").
//
// Time advances in fixed-size ticks. Every component (servers, switch
// fabrics, port queues, links, in-flight frames) lives in this one process
// and is driven sequentially by one goroutine, so a given seed always
// produces the same trace.
package sim

// TickNS is the simulated time represented by one engine tick (50 ns).
const TickNS = 50

// PacketSize is the fixed data-frame size used by every traffic source.
// Fixed-size frames keep the simulation deterministic and make buffer
// accounting trivial (one credit == one frame).
const PacketSize = 1024

// PauseFrameSize is the on-wire size of a PFC MAC control frame.
const PauseFrameSize = 64

// Priorities and their traffic class.
const (
	P0          = 0 // lossy best effort
	P1          = 1 // lossy best effort
	P2          = 2 // lossless (PFC enabled)
	P3          = 3 // lossless (PFC enabled)
	NumPri      = 4
	NumLossless = 2
)

// IsLossless reports whether priority p has PFC enabled (never tail-dropped).
func IsLossless(p int) bool { return p == P2 || p == P3 }

// Profile holds every tunable buffer / detection threshold. Three stock
// profiles ("tight"/"balanced"/"loose") let the UI compare configurations.
type Profile struct {
	Name string `json:"name"`
	Desc string `json:"desc"`

	// XOffBytes: occupancy at which a lossless ingress queue sends PFC
	// pause upstream. XOnBytes: occupancy at which it resumes.
	XOffBytes map[int]int `json:"xoffBytes"`
	XOnBytes  map[int]int `json:"xonBytes"`

	// LossyCapBytes: hard cap of a lossy ingress queue; overflow is dropped.
	LossyCapBytes map[int]int `json:"lossyCapBytes"`

	// WatchdogTicks: a NIC (edge) port holding pause continuously for this
	// long is classified a pause-storming NIC and its pauses are ignored.
	WatchdogTicks int `json:"watchdogTicks"`
	// WatchdogQuietTicks: with no pause frames for this long a blocked NIC
	// is trusted again.
	WatchdogQuietTicks int `json:"watchdogQuietTicks"`

	// DeadlockTicks: any port held in paused state (egress side)
	// continuously past this limit is isolated as a deadlock victim.
	DeadlockTicks int `json:"deadlockTicks"`

	// PauseDurTicks: duration requested inside every emitted PFC frame.
	// Real hardware emits refresh frames; we simply hold the state and
	// refresh at half the duration.
	PauseDurTicks int `json:"pauseDurTicks"`
}

// DeviceKind distinguishes switches from servers.
type DeviceKind int

const (
	KindSwitch DeviceKind = iota
	KindServer
)

// Device is a switch or a server (its NIC).
type Device struct {
	ID    int
	Name  string
	Kind  DeviceKind
	Ports []*Port
	// switch-only: next-hop egress port toward each device ID
	Routes map[int]int
	// server-only: application drain rate in bytes/tick; 0 means line rate
	DrainRate int
	// PauseStorm models a faulty NIC that emits continuous PFC pause frames
	// regardless of its actual queue occupancy.
	PauseStorm bool
	// GenTokens accumulates fractional offered-load credits per flow source.
	GenTokens map[int]float64
	// DrainTokens accumulates fractional application-drain credits so slow
	// hosts can drain whole frames at a sub-line-rate average.
	DrainTokens float64
	XY          [2]float64 // layout position for the UI
}

// IsSwitch reports the device kind.
func (d *Device) IsSwitch() bool { return d.Kind == KindSwitch }

// Queue is one (port, priority) ingress buffer. Lossless queues also carry
// the precomputed headroom guarantee.
type Queue struct {
	Pri         int
	Bytes       int // current occupancy
	Limit       int // hard buffer limit (XOff + headroom for lossless)
	Headroom    int // bytes that must still be accepted after XOff
	XOff        int // pause threshold
	XOn         int // resume threshold
	Lossy       bool
	Paused      bool // current PFC state of this queue
	PauseHold   int  // consecutive ticks this queue has been paused
	LastOnTick  int64
	LastOffTick int64

	// watchdog state (edge/NIC queues only)
	Blocked       bool  // pauses from this queue are currently ignored
	BlockedTick   int64 // when the current block started, -1 if not blocked
	LastPauseSeen int64 // last tick a pause frame arrived from the neighbor
	MaxHoldTicks  int   // longest continuous pause ever observed here

	// PauseOrigin is the device that originated the pause chain currently
	// forcing this queue into paused state (-1 when not paused). Used to
	// build the dependency graph and innocent-traffic attribution.
	PauseOrigin int
	// Frames currently queued, oldest first.
	Frames []*Packet

	// metrics
	EnqBytes     int64
	DropBytes    int64
	PauseSent    int64 // pause frames emitted by this queue
	ResumeSent   int64
	PauseTicks   int64 // ticks spent in paused state
	PauseIgnored int64 // incoming pause frames dropped by the watchdog
	MaxBytes     int
}

// Port is one physical interface. It owns separate per-priority ingress
// buffers (frames arriving off the wire, where PFC thresholds live) and
// egress buffers (frames waiting to be serialized onto the wire).
type Port struct {
	ID        int
	Name      string
	Device    *Device
	PeerDev   int // -1 when disconnected
	PeerPort  int
	Link      *Link
	Ingress   [NumPri]*Queue
	Egress    [NumPri]*Queue
	Isolated  bool
	IsolateAt int64 // tick at which isolation took effect, -1 otherwise
	Up        bool

	// egress side: for each priority, how long this port's egress has been
	// continuously blocked because the downstream neighbor paused us
	EgressHold    [NumPri]int
	EgressMaxHold [NumPri]int
	// SaturatedHold counts how long a switch-to-switch egress has stayed
	// non-empty without draining — the signature of a routing deadlock
	// (circular buffer wait), where every ring port is full simultaneously.
	SaturatedHold    [NumPri]int
	SaturatedMaxHold [NumPri]int

	// DRR scheduling state
	Deficit [NumPri]int
	Quota   int
}

// Link is the full-duplex wire between two ports. Each direction has its own
// propagation delay, in-flight list and serialization state machine.
type Link struct {
	A, B         PortRef
	RateGbps     int
	LengthM      int
	PropTicks    int // one-way propagation delay in ticks
	BytesPerTick int // serialization capacity per tick, each direction
	InFlightAtoB []*InFlight
	InFlightBtoA []*InFlight
	TxAB         *txState // frame currently being serialized A -> B
	TxBA         *txState // frame currently being serialized B -> A
}

// txState is a frame mid-serialization. Hardware cannot preempt a frame once
// transmission starts, so PFC is only consulted when picking the next frame.
type txState struct {
	Pkt    *Packet
	Remain int
}

// PortRef identifies a port by (device, port) indices.
type PortRef struct{ Dev, Port int }

// InFlight is a frame (data or PFC control) currently on a wire.
type InFlight struct {
	From       PortRef
	To         PortRef
	Pri        int
	Bytes      int
	ArriveTick int64
	IsPause    bool
	PauseOn    bool // pause=true to halt, false to resume
	Origin     int  // device that originated the pause chain (-1 for data)
	FlowID     int  // source flow for data frames
	Seq        int64
}

// Packet is an enqueued data frame. OriginFlow enables innocent-traffic
// attribution: every queue-time byte can be charged to the flow it belongs
// to and the pause root cause that blocked it.
type Packet struct {
	Pri   int
	Bytes int
	Flow  int
	Seq   int64
}

// FlowSpec describes a host-to-host offered-load source.
type FlowSpec struct {
	ID         int
	Name       string
	Src        int // server device id
	Dst        int // server device id
	Pri        int
	RateGbps   float64 // offered load
	StartTick  int64
	EndTick    int64
	SlowDrain  bool    // dst NIC drains below line rate
	DrainRatio float64 // fraction of line rate when SlowDrain
}

// FlowMetrics is the per-flow accounting used by the "innocent traffic" view.
type FlowMetrics struct {
	Spec      FlowSpec
	TxBytes   int64 // handed to the source NIC
	RxBytes   int64 // delivered to the destination application
	DropBytes int64
	// queue-time attribution
	BlockedByteTicks int64 // total queued-byte * blocked-tick accumulation
	MaxQueuedBytes   int
	// ticks during which this flow had queued frames while the egress was
	// paused for a reason unrelated to this flow's own destination
	InnocentBlockTicks int64
	InnocentByteTicks  int64         // collateral queued-byte * blocked-tick total
	RootCauses         map[int]int64 // root device id -> blocked byte-ticks
}

// EventKind enumerates timeline events surfaced in the UI.
type EventKind string

const (
	EvPauseOn      EventKind = "pause_on"
	EvPauseOff     EventKind = "pause_off"
	EvWatchdogOn   EventKind = "watchdog_on"
	EvWatchdogOff  EventKind = "watchdog_off"
	EvIsolate      EventKind = "isolate"
	EvDrop         EventKind = "drop"
	EvLosslessDrop EventKind = "lossless_drop" // must never happen
	EvCycle        EventKind = "cycle"
)

// Event is one timestamped occurrence.
type Event struct {
	Tick     int64     `json:"tick"`
	Kind     EventKind `json:"kind"`
	Dev      int       `json:"dev"`
	Port     int       `json:"port"`
	Pri      int       `json:"pri"`
	PeerDev  int       `json:"peerDev"`
	Bytes    int64     `json:"bytes"`
	Duration int64     `json:"duration"`
	Root     int       `json:"root"`
	Detail   string    `json:"detail"`
}
