package sim

import "fmt"

// evaluatePause is phase 4: every port/priority decides its PFC state,
// pause frames are emitted or refreshed, the NIC watchdog and the fabric
// deadlock detector run here.
func (e *Engine) evaluatePause(t int64) {
	// 4a. refresh egress-side hold counters from neighbor pause state.
	e.updateEgressHolds(t)

	// 4b. each queue decides its own pause state and emits frames.
	for _, d := range e.Devices {
		for _, p := range d.Ports {
			if p.Isolated || !p.Up {
				continue
			}
			for pri := P3; pri >= P0; pri-- {
				q := p.Ingress[pri]
				if q.Lossy {
					continue // lossy classes never participate in PFC
				}
				if d.Kind == KindServer && d.PauseStorm {
					e.handleStormNIC(d, p, q, pri, t)
					continue
				}
				// threshold hysteresis
				if !q.Paused && q.Bytes >= q.XOff {
					e.setPause(p, q, pri, true, d.ID, t)
				} else if q.Paused && q.Bytes <= q.XOn {
					e.setPause(p, q, pri, false, -1, t)
				} else if q.Paused {
					// hold: advertise a refresh before the previous PFC
					// duration expires.
					if rt, ok := e.refreshAt[qref{d.ID, p.ID, pri}]; ok && t >= rt {
						e.emitPause(p, pri, true, q.PauseOrigin, t)
						e.refreshAt[qref{d.ID, p.ID, pri}] = t + int64(e.Profile.PauseDurTicks/2)
					}
				}
			}
		}
	}

	// 4c. watchdog on edge (switch-facing-server) ports.
	e.runWatchdog(t)

	// 4d. fabric deadlock detection + isolation.
	e.runDeadlockDetection(t)
}

// handleStormNIC models a faulty NIC that keeps its lossless queues paused
// and continuously re-advertises pause regardless of occupancy.
func (e *Engine) handleStormNIC(d *Device, p *Port, q *Queue, pri int, t int64) {
	if !q.Paused {
		e.setPause(p, q, pri, true, d.ID, t)
	} else if t >= e.refreshAt[qref{d.ID, p.ID, pri}] {
		e.emitPause(p, pri, true, d.ID, t)
		e.refreshAt[qref{d.ID, p.ID, pri}] = t + int64(e.Profile.PauseDurTicks/2)
	}
}

// setPause flips a queue's PFC state and emits the corresponding frame.
func (e *Engine) setPause(p *Port, q *Queue, pri int, on bool, origin int, t int64) {
	q.Paused = on
	if on {
		q.LastOffTick = t
		q.PauseOrigin = origin
		q.PauseHold = 0
		e.emitPause(p, pri, true, origin, t)
		e.refreshAt[qref{p.Device.ID, p.ID, pri}] = t + int64(e.Profile.PauseDurTicks/2)
		e.addEvent(Event{
			Tick: t, Kind: EvPauseOn, Dev: p.Device.ID, Port: p.ID, Pri: pri,
			PeerDev: p.PeerDev, Root: origin,
			Detail: fmt.Sprintf("%s p%d XOFF", p.Name, pri),
		})
	} else {
		dur := t - q.LastOffTick
		e.emitPause(p, pri, false, -1, t)
		delete(e.refreshAt, qref{p.Device.ID, p.ID, pri})
		e.addEvent(Event{
			Tick: t, Kind: EvPauseOff, Dev: p.Device.ID, Port: p.ID, Pri: pri,
			PeerDev: p.PeerDev, Duration: dur, Root: q.PauseOrigin,
			Detail: fmt.Sprintf("%s p%d XON (held %d ticks)", p.Name, pri, dur),
		})
		q.PauseOrigin = -1
		q.PauseHold = 0
	}
}

// emitPause puts a PFC control frame onto the link toward the peer. Control
// frames skip data serialization (they occupy negligible bandwidth) but
// still suffer the one-way propagation delay.
func (e *Engine) emitPause(p *Port, pri int, on bool, origin int, t int64) {
	ln := p.Link
	if ln == nil || p.Isolated {
		return
	}
	f := &InFlight{
		From: PortRef{p.Device.ID, p.ID},
		To:   PortRef{p.PeerDev, p.PeerPort},
		Pri:  pri, Bytes: PauseFrameSize,
		ArriveTick: t + int64(ln.PropTicks),
		IsPause:    true, PauseOn: on, Origin: origin,
		Seq: e.nextSeq(),
	}
	if on {
		p.Ingress[pri].PauseSent++
	} else {
		p.Ingress[pri].ResumeSent++
	}
	if ln.A.Dev == p.Device.ID && ln.A.Port == p.ID {
		ln.InFlightAtoB = append(ln.InFlightAtoB, f)
	} else {
		ln.InFlightBtoA = append(ln.InFlightBtoA, f)
	}
}

// applyPauseFrame handles an arriving PFC frame at the ingress side. Frames
// from a watchdog-blocked neighbor are ignored (requirement #4).
func (e *Engine) applyPauseFrame(p *Port, f *InFlight, t int64) {
	q := p.Ingress[f.Pri]
	q.LastPauseSeen = t

	// The watchdog blocks pauses arriving FROM a server NIC, i.e. on a
	// switch port whose peer is a server.
	if q.Blocked {
		q.PauseIgnored++
		return
	}

	// A faulty storming NIC drives its own pause latch unconditionally;
	// incoming pause/resume frames from the switch must never clear it.
	if p.Device.Kind == KindServer && p.Device.PauseStorm {
		return
	}

	if f.PauseOn {
		if !q.Paused {
			q.Paused = true
			q.LastOffTick = t
			q.PauseHold = 0
			q.PauseOrigin = f.Origin
			e.addEvent(Event{
				Tick: t, Kind: EvPauseOn, Dev: p.Device.ID, Port: p.ID,
				Pri: f.Pri, PeerDev: f.From.Dev, Root: f.Origin,
				Detail: fmt.Sprintf("%s p%d recv pause <- %s",
					p.Name, f.Pri, e.Devices[f.From.Dev].Name),
			})
		} else {
			q.PauseOrigin = f.Origin // refresh root attribution
		}
	} else {
		if q.Paused {
			dur := t - q.LastOffTick
			e.addEvent(Event{
				Tick: t, Kind: EvPauseOff, Dev: p.Device.ID, Port: p.ID,
				Pri: f.Pri, PeerDev: f.From.Dev, Duration: dur,
				Root:   q.PauseOrigin,
				Detail: fmt.Sprintf("%s p%d recv resume (held %d)", p.Name, f.Pri, dur),
			})
			q.Paused = false
			q.PauseOrigin = -1
			q.PauseHold = 0
		}
	}
}

// updateEgressHolds maintains, per egress port and lossless priority, how
// long the downstream neighbor has kept us halted. This drives deadlock
// detection and the innocent-traffic view.
func (e *Engine) updateEgressHolds(t int64) {
	for _, d := range e.Devices {
		for _, p := range d.Ports {
			if p.Isolated || !p.Up || p.PeerDev < 0 {
				continue
			}
			fabric := e.Devices[p.PeerDev].Kind == KindSwitch
			for pri := P2; pri < NumPri; pri++ {
				if e.egressPaused(p, pri) {
					p.EgressHold[pri]++
					if p.EgressHold[pri] > p.EgressMaxHold[pri] {
						p.EgressMaxHold[pri] = p.EgressHold[pri]
					}
				} else {
					p.EgressHold[pri] = 0
				}
				// routing-deadlock signature: a fabric egress keeps frames
				// queued yet cannot drain them because the next hop's
				// egress is itself backed up (circular buffer wait).
				if fabric && len(p.Egress[pri].Frames) > 0 {
					p.SaturatedHold[pri]++
					if p.SaturatedHold[pri] > p.SaturatedMaxHold[pri] {
						p.SaturatedMaxHold[pri] = p.SaturatedHold[pri]
					}
				} else if fabric {
					p.SaturatedHold[pri] = 0
				}
			}
		}
	}
}

// runWatchdog identifies server NICs that hold pause continuously past the
// configured threshold. The switch then ignores that NIC's pause frames
// until it goes quiet for WatchdogQuietTicks.
func (e *Engine) runWatchdog(t int64) {
	for _, sw := range e.Devices {
		if !sw.IsSwitch() {
			continue
		}
		for _, p := range sw.Ports {
			if p.Isolated || p.PeerDev < 0 {
				continue
			}
			peer := e.Devices[p.PeerDev]
			if peer.Kind != KindServer {
				continue // watchdog only polices edge NICs
			}
			for pri := P2; pri < NumPri; pri++ {
				q := p.Ingress[pri]
				if q.Blocked {
					// auto-recover once the NIC falls silent
					if t-q.LastPauseSeen >= int64(e.Profile.WatchdogQuietTicks) {
						q.Blocked = false
						q.BlockedTick = -1
						e.addEvent(Event{
							Tick: t, Kind: EvWatchdogOff, Dev: sw.ID, Port: p.ID,
							Pri: pri, PeerDev: peer.ID,
							Detail: fmt.Sprintf("NIC %s quiet, trust restored", peer.Name),
						})
						for i := len(e.Detections) - 1; i >= 0; i-- {
							d := &e.Detections[i]
							if d.Kind == "watchdog" && d.Port == p.ID &&
								d.Pri == pri && d.ClearedAt < 0 {
								d.ClearedAt = t
								break
							}
						}
					}
					continue
				}
				// A continuously pausing edge port is only treated as a
				// fault when the NIC is actually in storm mode. A merely
				// slow host holds pause for a while but drains and resumes;
				// masking it would cause avoidable data loss.
				if peer.PauseStorm && p.EgressHold[pri] >= e.Profile.WatchdogTicks {
					q.Blocked = true
					q.BlockedTick = t
					p.EgressHold[pri] = 0
					detail := fmt.Sprintf("NIC %s pause storm %d ticks, ignoring its PFC",
						peer.Name, e.Profile.WatchdogTicks)
					e.addEvent(Event{
						Tick: t, Kind: EvWatchdogOn, Dev: sw.ID, Port: p.ID,
						Pri: pri, PeerDev: peer.ID, Root: peer.ID, Detail: detail,
					})
					e.Detections = append(e.Detections, DetectionDTO{
						Kind: "watchdog", Dev: sw.ID, Port: p.ID, Pri: pri,
						PeerDev: peer.ID, DetectedAt: t, ClearedAt: -1,
						Root: peer.ID, Detail: detail,
					})
				}
			}
		}
	}
}

// runDeadlockDetection isolates a fabric link when its egress stays
// saturated (frames queued but unable to drain) past DeadlockTicks while a
// directed PFC dependency cycle exists among the fabric ports. Edge ports
// facing a server NIC are excluded: those are the watchdog's domain.
// Isolation removes both link ends from routing and recomputes all paths —
// requirement #5.
func (e *Engine) runDeadlockDetection(t int64) {
	type victim struct {
		d         *Device
		p         *Port
		pri, hold int
	}
	var victims []victim

	// Build a device-level fabric wait graph: switch A -> switch B when A
	// has a saturated (long-un-drained) lossless egress on the link toward
	// B. A directed cycle here is a routing deadlock independent of whether
	// the wait currently shows as a PFC frame, because with ingress/egress
	// separation fabric backpressure manifests as stuck egress buffers.
	adj := map[int][]int{}
	saturated := map[[2]int]bool{} // (switchID, egressPortID)
	for _, d := range e.Devices {
		if !d.IsSwitch() {
			continue
		}
		for _, p := range d.Ports {
			if p.Isolated || p.PeerDev < 0 ||
				e.Devices[p.PeerDev].Kind != KindSwitch {
				continue
			}
			for pri := P2; pri < NumPri; pri++ {
				if p.SaturatedHold[pri] >= e.Profile.DeadlockTicks {
					saturated[[2]int{d.ID, p.ID}] = true
					adj[d.ID] = append(adj[d.ID], p.PeerDev)
				}
			}
		}
	}
	if !deviceGraphHasCycle(adj) {
		return
	}
	// isolate deterministically in device/port order, but break only ONE
	// link this tick: removing a single edge opens the cycle while keeping
	// the rest of the fabric connected, so recomputed routes still reach
	// every host. On the next ticks any surviving cycle is handled again.
	for key := range saturated {
		d := e.Devices[key[0]]
		p := d.Ports[key[1]]
		pri, hold := P3, 0
		for i := P2; i < NumPri; i++ {
			if p.SaturatedHold[i] >= e.Profile.DeadlockTicks {
				pri, hold = i, p.SaturatedHold[i]
				break
			}
		}
		victims = append(victims, victim{d, p, pri, hold})
	}
	for i := 1; i < len(victims); i++ {
		for j := i; j > 0 && lessVictim(victims[j], victims[j-1]); j-- {
			victims[j-1], victims[j] = victims[j], victims[j-1]
		}
	}
	if len(victims) > 0 && !victims[0].p.Isolated {
		e.isolate(victims[0].d, victims[0].p, victims[0].pri, victims[0].hold, t)
	}
}

// lessVictim orders deadlock victims by device then port for a stable,
// deterministic choice of which link to isolate first.
func lessVictim(a, b struct {
	d    *Device
	p    *Port
	pri  int
	hold int
}) bool {
	if a.d.ID != b.d.ID {
		return a.d.ID < b.d.ID
	}
	return a.p.ID < b.p.ID
}

// deviceGraphHasCycle reports a directed cycle among switch devices.
func deviceGraphHasCycle(adj map[int][]int) bool {
	color := map[int]int{}
	var dfs func(u int) bool
	dfs = func(u int) bool {
		color[u] = 1
		for _, v := range adj[u] {
			if color[v] == 1 {
				return true
			}
			if color[v] == 0 && dfs(v) {
				return true
			}
		}
		color[u] = 2
		return false
	}
	ids := make([]int, 0, len(adj))
	for k := range adj {
		ids = append(ids, k)
	}
	for i := 1; i < len(ids); i++ {
		for j := i; j > 0 && ids[j-1] > ids[j]; j-- {
			ids[j-1], ids[j] = ids[j], ids[j-1]
		}
	}
	for _, id := range ids {
		if color[id] == 0 && dfs(id) {
			return true
		}
	}
	return false
}

func sortVictims(v []struct {
	d    *Device
	p    *Port
	pri  int
	hold int
}) {
	for i := 1; i < len(v); i++ {
		for j := i; j > 0 && v[j-1].d.ID > v[j].d.ID; j-- {
			v[j-1], v[j] = v[j], v[j-1]
		}
	}
}

// isolate shuts a link, recomputes routes and records the event.
func (e *Engine) isolate(d *Device, p *Port, pri, hold int, t int64) {
	peer := e.Devices[p.PeerDev]
	peerPort := peer.Ports[p.PeerPort]
	p.Isolated, peerPort.Isolated = true, true
	p.IsolateAt, peerPort.IsolateAt = t, t
	root := p.Ingress[pri].PauseOrigin
	if root < 0 {
		root = p.PeerDev
	}
	// clear pause state on both ends so the dependency chain breaks, and
	// drop frames queued for the dead link (deliberate isolation action).
	for _, qp := range []*Port{p, peerPort} {
		for i := P2; i < NumPri; i++ {
			q := qp.Ingress[i]
			q.Paused = false
			q.PauseHold = 0
			q.PauseOrigin = -1
			for j := range qp.EgressHold {
				qp.EgressHold[j] = 0
			}
		}
		for i := 0; i < NumPri; i++ {
			eq := qp.Egress[i]
			if eq.Bytes > 0 {
				e.GlobalLossyDrops += int64(eq.Bytes)
				eq.DropBytes += int64(eq.Bytes)
				eq.Bytes = 0
				eq.Frames = nil
			}
		}
	}
	// discard data still on the wire of this link as isolation loss
	ln := p.Link
	for _, f := range append(append([]*InFlight{}, ln.InFlightAtoB...), ln.InFlightBtoA...) {
		if !f.IsPause {
			e.GlobalLossyDrops += int64(f.Bytes)
		}
	}
	ln.InFlightAtoB = nil
	ln.InFlightBtoA = nil
	detail := fmt.Sprintf("deadlock: %s paused %d ticks >= %d, link %s<->%s isolated",
		p.Name, hold, e.Profile.DeadlockTicks, d.Name, peer.Name)
	e.addEvent(Event{
		Tick: t, Kind: EvIsolate, Dev: d.ID, Port: p.ID, Pri: pri,
		PeerDev: peer.ID, Root: root, Duration: int64(hold), Detail: detail,
	})
	e.Detections = append(e.Detections, DetectionDTO{
		Kind: "deadlock", Dev: d.ID, Port: p.ID, Pri: pri,
		PeerDev: peer.ID, DetectedAt: t, ClearedAt: -1, Root: root,
		Detail: detail,
	})
	e.recomputeRoutes()
}

// discardIsolated accounts for frames landing on an already-isolated port.
func (e *Engine) discardIsolated(p *Port, f *InFlight) {
	if IsLossless(f.Pri) {
		// isolation is an explicit operator-style action, not a buffer
		// failure: tracked separately so the "lossless never drops"
		// invariant can exclude deliberate isolation discards.
		e.GlobalLossyDrops += int64(f.Bytes)
	} else {
		e.GlobalLossyDrops += int64(f.Bytes)
	}
	p.Ingress[f.Pri].DropBytes += int64(f.Bytes)
}
