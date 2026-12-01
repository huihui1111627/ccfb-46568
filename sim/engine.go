package sim

// Run advances the simulation to completion (or until MaxTicks).
func (e *Engine) Run() {
	for e.Tick < e.MaxTicks {
		e.Step()
	}
}

// Step advances the simulation by exactly one tick. The phase order is
// fixed and every device/port is visited in index order, so a given seed
// always produces an identical trace.
func (e *Engine) Step() {
	t := e.Tick

	// 1. traffic sources: servers offer new frames to their NICs.
	e.generate(t)

	// 2. wire propagation: frames whose delay has elapsed land at ingress.
	e.deliverInFlight(t)

	// 3. switch fabrics move ingress frames to the egress queues of the
	//    next-hop port (on the same device, zero wire delay).
	e.forward(t)

	// 4. PFC bookkeeping: thresholds, refresh frames, NIC storms, watchdog,
	//    deadlock isolation.
	e.evaluatePause(t)

	// 5. egress scheduling: DRR across priorities, honoring only lossless
	//    pause state; lossy queues are never blocked by PFC.
	e.transmit(t)

	// 6. server applications drain received frames from NIC buffers.
	e.drainServers(t)

	// 7. metrics + sampling.
	e.accumulate(t)
	if t%200 == 0 {
		e.sample(t)
	}

	e.Tick++
}

// ---------------------------------------------------------------- phase 1

// generate implements each flow's offered load with a token bucket so
// fractional Gbps rates work on integer byte counters.
func (e *Engine) generate(t int64) {
	for i := range e.Flows {
		f := &e.Flows[i]
		if t < f.StartTick || t >= f.EndTick {
			continue
		}
		src := e.Devices[f.Src]
		if src.GenTokens == nil {
			src.GenTokens = map[int]float64{}
		}
		src.GenTokens[f.ID] += f.RateGbps * float64(TickNS) / 8.0
		for src.GenTokens[f.ID] >= float64(PacketSize) {
			// tiny deterministic jitter: skip a credit on a seeded roll so
			// simultaneous senders do not phase-lock perfectly
			if e.RNG.Intn(64) == 0 {
				src.GenTokens[f.ID] -= float64(PacketSize)
				continue
			}
			q := src.Ports[0].Egress[f.Pri]
			pkt := &Packet{Pri: f.Pri, Bytes: PacketSize, Flow: f.ID, Seq: e.nextPktSeq()}
			if q.Bytes+pkt.Bytes > q.Limit {
				if IsLossless(f.Pri) {
					// source backpressure: keep the credit and retry next
					// tick. A lossless frame is never dropped at the NIC.
					break
				}
				// lossy source overflow: tail drop
				q.DropBytes += int64(PacketSize)
				e.GlobalLossyDrops += int64(PacketSize)
				e.FlowStat[f.ID].DropBytes += int64(PacketSize)
				src.GenTokens[f.ID] -= float64(PacketSize)
				continue
			}
			q.Frames = append(q.Frames, pkt)
			q.Bytes += PacketSize
			q.EnqBytes += PacketSize
			if q.Bytes > q.MaxBytes {
				q.MaxBytes = q.Bytes
			}
			e.FlowStat[f.ID].TxBytes += int64(PacketSize)
			e.GlobalTxBytes += int64(PacketSize)
			src.GenTokens[f.ID] -= float64(PacketSize)
		}
	}
}

// enqueue admits a frame into an ingress queue. Lossless queues never
// reject: the headroom guarantee means a frame already on the wire always
// fits; source-side NIC queues instead apply light source backpressure by
// dropping generator credits (counted, and asserted never to occur in the
// lossless self-tests). Lossy queues tail-drop past their cap.
func (e *Engine) enqueue(p *Port, q *Queue, pkt *Packet) bool {
	if q.Lossy && q.Bytes+pkt.Bytes > q.Limit {
		q.DropBytes += int64(pkt.Bytes)
		e.GlobalLossyDrops += int64(pkt.Bytes)
		e.addEvent(Event{
			Tick: e.Tick, Kind: EvDrop, Dev: p.Device.ID, Port: p.ID,
			Pri: q.Pri, Bytes: int64(pkt.Bytes),
			Detail: "lossy tail-drop",
		})
		return false
	}
	if !q.Lossy && q.Bytes+pkt.Bytes > q.Limit {
		// A storming NIC whose pause frames the watchdog now ignores keeps
		// filling but never drains; overflow here is the deliberate cost of
		// protecting the fabric, NOT a headroom/design violation.
		if p.Device.Kind == KindServer && p.Device.PauseStorm {
			q.DropBytes += int64(pkt.Bytes)
			e.GlobalWatchdogDrops += int64(pkt.Bytes)
			e.addEvent(Event{
				Tick: e.Tick, Kind: EvDrop, Dev: p.Device.ID, Port: p.ID,
				Pri: q.Pri, Bytes: int64(pkt.Bytes),
				Detail: "storm-NIC overflow after watchdog mask",
			})
			return false
		}
		// headroom violation: in a correctly sized network this cannot
		// happen. Count it loudly so tests fail if it does.
		q.DropBytes += int64(pkt.Bytes)
		e.GlobalLosslessDrops += int64(pkt.Bytes)
		e.recordLosslessDrop(p.Device, p.ID, q.Pri, pkt)
		return false
	}
	q.Bytes += pkt.Bytes
	q.EnqBytes += int64(pkt.Bytes)
	if q.Bytes > q.MaxBytes {
		q.MaxBytes = q.Bytes
	}
	q.Frames = append(q.Frames, pkt)
	return true
}

func (e *Engine) recordLosslessDrop(d *Device, port, pri int, pkt *Packet) {
	e.addEvent(Event{
		Tick: e.Tick, Kind: EvLosslessDrop, Dev: d.ID, Port: port, Pri: pri,
		Bytes: int64(pkt.Bytes), Detail: "headroom violated",
	})
}

// ---------------------------------------------------------------- phase 2

// deliverInFlight moves due frames from every link direction into the
// ingress queue of the receiving port. PFC control frames bypass buffers.
func (e *Engine) deliverInFlight(t int64) {
	for _, ln := range e.Links {
		ln.InFlightAtoB = e.deliverOneDir(ln.InFlightAtoB, ln.B, t)
		ln.InFlightBtoA = e.deliverOneDir(ln.InFlightBtoA, ln.A, t)
	}
}

func (e *Engine) deliverOneDir(items []*InFlight, dst PortRef, t int64) []*InFlight {
	kept := items[:0]
	for _, f := range items {
		if f.ArriveTick > t {
			kept = append(kept, f)
			continue
		}
		dev := e.Devices[dst.Dev]
		port := dev.Ports[dst.Port]
		if port.Isolated || !port.Up {
			// isolated link: data is discarded as an isolation action,
			// pause frames simply vanish.
			if !f.IsPause {
				e.discardIsolated(port, f)
			}
			continue
		}
		if f.IsPause {
			e.applyPauseFrame(port, f, t)
			continue
		}
		q := port.Ingress[f.Pri]
		pkt := &Packet{Pri: f.Pri, Bytes: f.Bytes, Flow: f.FlowID, Seq: f.Seq}
		e.enqueue(port, q, pkt)
	}
	return kept
}

// ---------------------------------------------------------------- phase 3

// forward runs every switch fabric: ingress frames are routed to the
// egress port toward their destination and re-enqueued there. On a switch
// all queues live on the same device, so this is pure pointer movement.
func (e *Engine) forward(t int64) {
	for _, d := range e.Devices {
		if !d.IsSwitch() {
			continue
		}
		for _, ip := range d.Ports {
			if ip.Isolated {
				continue
			}
			for pri := 0; pri < NumPri; pri++ {
				q := ip.Ingress[pri]
				for len(q.Frames) > 0 {
					pkt := q.Frames[0]
					dstDev := e.flowDst(pkt.Flow)
					egressID, ok := d.Routes[dstDev]
					if !ok {
						// destination partitioned by isolation: lossless
						// frames keep waiting in place; lossy are dropped.
						if q.Lossy {
							e.dropFromIngress(ip, q, pkt, t, "no route after isolation")
							continue
						}
						break
					}
					ep := d.Ports[egressID]
					if ep.Isolated {
						if q.Lossy {
							e.dropFromIngress(ip, q, pkt, t, "egress isolated")
							continue
						}
						break
					}
					eq := ep.Egress[pri]
					if q.Lossy && eq.Bytes+pkt.Bytes > eq.Limit {
						e.dropFromIngress(ip, q, pkt, t, "egress lossy tail-drop")
						continue
					}
					if !q.Lossy && eq.Bytes+pkt.Bytes > eq.Limit {
						break // egress full: leave in ingress, backpressure via PFC
					}
					// move ingress -> egress
					q.Frames = q.Frames[1:]
					q.Bytes -= pkt.Bytes
					eq.Frames = append(eq.Frames, pkt)
					eq.Bytes += pkt.Bytes
					eq.EnqBytes += int64(pkt.Bytes)
					if eq.Bytes > eq.MaxBytes {
						eq.MaxBytes = eq.Bytes
					}
				}
			}
		}
	}
}

func (e *Engine) flowDst(flowID int) int {
	if flowID < 0 || flowID >= len(e.Flows) {
		return -1
	}
	return e.Flows[flowID].Dst
}

// dropFromIngress removes and accounts for a lossy frame at switch fabric.
func (e *Engine) dropFromIngress(ip *Port, q *Queue, pkt *Packet, t int64, reason string) {
	q.Frames = q.Frames[1:]
	q.Bytes -= pkt.Bytes
	q.DropBytes += int64(pkt.Bytes)
	e.GlobalLossyDrops += int64(pkt.Bytes)
	if pkt.Flow >= 0 && pkt.Flow < len(e.FlowStat) {
		e.FlowStat[pkt.Flow].DropBytes += int64(pkt.Bytes)
	}
	e.addEvent(Event{
		Tick: t, Kind: EvDrop, Dev: ip.Device.ID, Port: ip.ID,
		Pri: q.Pri, Bytes: int64(pkt.Bytes), Detail: reason,
	})
}

// ---------------------------------------------------------------- phase 5

// transmit performs per-egress scheduling with DRR across priorities and a
// non-preemptible serialization state machine on each link direction.
//
// A priority is eligible only when it has frames AND (lossy: always;
// lossless: the downstream neighbor is not pausing us). This is requirement
// #2: lossy traffic keeps flowing while lossless priorities are halted.
// Frames smaller than a tick's serialization capacity still occupy the wire
// for whole ticks, matching real store-and-forward behavior.
func (e *Engine) transmit(t int64) {
	for _, d := range e.Devices {
		for _, p := range d.Ports {
			if p.Isolated || !p.Up || p.PeerDev < 0 || p.Link == nil {
				continue
			}
			ln := p.Link
			reverse := e.isReverseDir(p)
			tx := e.txStateFor(p)
			// 1. keep serializing the frame already on the wire — hardware
			//    cannot preempt it even if a pause frame arrives meanwhile.
			if tx != nil {
				tx.Remain -= ln.BytesPerTick
				if tx.Remain <= 0 {
					e.finishSerialization(p, tx, reverse, t)
					*e.txSlotFor(p) = nil
				}
				continue
			}
			// 2. wire idle: DRR selects the next frame.
			for pri := 0; pri < NumPri; pri++ {
				p.Deficit[pri] += PacketSize
			}
			picked := -1
			for pri := 0; pri < NumPri; pri++ {
				q := p.Egress[pri]
				if len(q.Frames) == 0 || p.Deficit[pri] < PacketSize {
					continue
				}
				if !q.Lossy && e.egressPaused(p, pri) {
					continue
				}
				picked = pri
				break
			}
			if picked < 0 {
				for pri := 0; pri < NumPri; pri++ {
					if len(p.Egress[pri].Frames) == 0 {
						p.Deficit[pri] = 0
					}
				}
				continue
			}
			q := p.Egress[picked]
			pkt := q.Frames[0]
			q.Frames = q.Frames[1:]
			q.Bytes -= pkt.Bytes
			p.Deficit[picked] -= PacketSize
			*e.txSlotFor(p) = &txState{Pkt: pkt, Remain: pkt.Bytes - ln.BytesPerTick}
			if (*e.txSlotFor(p)).Remain <= 0 {
				e.finishSerialization(p, *e.txSlotFor(p), reverse, t)
				*e.txSlotFor(p) = nil
			}
		}
	}
}

// isReverseDir reports whether this egress port uses the B->A link slot.
func (e *Engine) isReverseDir(p *Port) bool {
	ln := p.Link
	return !(ln.A.Dev == p.Device.ID && ln.A.Port == p.ID)
}

// txStateFor returns the current serialization state (nil when idle).
func (e *Engine) txStateFor(p *Port) *txState {
	slot := e.txSlotFor(p)
	return *slot
}

// txSlotFor returns a pointer to the serialization slot for this port.
func (e *Engine) txSlotFor(p *Port) **txState {
	ln := p.Link
	if ln.A.Dev == p.Device.ID && ln.A.Port == p.ID {
		return &ln.TxAB
	}
	return &ln.TxBA
}

// finishSerialization hands a fully serialized frame to the propagation
// stage of the link.
func (e *Engine) finishSerialization(p *Port, tx *txState, reverse bool, t int64) {
	ln := p.Link
	pkt := tx.Pkt
	f := &InFlight{
		From: PortRef{p.Device.ID, p.ID},
		To:   PortRef{p.PeerDev, p.PeerPort},
		Pri:  pkt.Pri, Bytes: pkt.Bytes,
		ArriveTick: t + 1 + int64(ln.PropTicks),
		FlowID:     pkt.Flow, Seq: pkt.Seq,
	}
	if !reverse {
		ln.InFlightAtoB = append(ln.InFlightAtoB, f)
	} else {
		ln.InFlightBtoA = append(ln.InFlightBtoA, f)
	}
}

// egressPaused reports whether the neighbor reachable through this port is
// currently holding this priority paused. The neighbor's pause state lives
// on the *neighbor's* ingress queue of the connected port. When the local
// watchdog has marked this port's neighbor untrusted (Blocked), its pause
// frames are ignored and the egress keeps transmitting.
func (e *Engine) egressPaused(p *Port, pri int) bool {
	if p.Ingress[pri].Blocked {
		return false
	}
	ln := p.Link
	if ln == nil {
		return false
	}
	var dst PortRef
	if ln.A.Dev == p.Device.ID && ln.A.Port == p.ID {
		dst = ln.B
	} else {
		dst = ln.A
	}
	nq := e.Devices[dst.Dev].Ports[dst.Port].Ingress[pri]
	return nq.Paused
}

// ---------------------------------------------------------------- phase 6

// drainServers removes received frames from each NIC at the configured
// application rate. A token bucket models fractional (sub-line-rate) drain
// so a slow host still consumes whole frames at the right average; healthy
// hosts (DrainRate 0) drain at line rate.
func (e *Engine) drainServers(t int64) {
	for _, d := range e.Devices {
		if d.IsSwitch() {
			continue
		}
		p := d.Ports[0]
		if p.Isolated {
			continue
		}
		// tokens granted this tick: line rate, or the configured slow rate
		grant := p.Link.BytesPerTick
		if d.DrainRate > 0 {
			grant = d.DrainRate
		}
		d.DrainTokens += float64(grant)
		// cap token hoarding so a slow host cannot build infinite credit
		if max := float64(PacketSize * 4); d.DrainTokens > max {
			d.DrainTokens = max
		}
		for d.DrainTokens >= float64(PacketSize) {
			moved := false
			for pri := 0; pri < NumPri; pri++ {
				q := p.Ingress[pri]
				if len(q.Frames) == 0 || d.DrainTokens < float64(PacketSize) {
					continue
				}
				pkt := q.Frames[0]
				q.Frames = q.Frames[1:]
				q.Bytes -= pkt.Bytes
				d.DrainTokens -= float64(pkt.Bytes)
				e.FlowStat[pkt.Flow].RxBytes += int64(pkt.Bytes)
				e.GlobalRxBytes += int64(pkt.Bytes)
				moved = true
			}
			if !moved {
				break
			}
		}
	}
}

// ---------------------------------------------------------------- misc

func (e *Engine) nextPktSeq() int64 { e.pktSeq++; return e.pktSeq }

func (e *Engine) nextSeq() int64 { e.seq++; return e.seq }

func (e *Engine) addEvent(ev Event) {
	if len(e.Events) >= e.eventCap {
		// retain the most recent events; the UI only shows a tail window.
		e.Events = e.Events[1:]
	}
	e.Events = append(e.Events, ev)
}
