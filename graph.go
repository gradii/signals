package signals

import "unsafe"

type nodeFlags uint16

const (
	flagNone         nodeFlags = 0
	flagDirty        nodeFlags = 1 << 0
	flagDisposed     nodeFlags = 1 << 1
	flagLive         nodeFlags = 1 << 2
	flagUnset        nodeFlags = 1 << 3
	flagAllowWrites  nodeFlags = 1 << 4
	flagAlwaysLive   nodeFlags = 1 << 5
	flagComparable   nodeFlags = 1 << 6
	flagInQueue      nodeFlags = 1 << 7
	flagRecomputing  nodeFlags = 1 << 8
	flagIsConsumer   nodeFlags = 1 << 9
	flagPolling      nodeFlags = 1 << 10
	flagCycleErrored nodeFlags = 1 << 11
	flagMustPoll       nodeFlags = 1 << 12
	flagManualNotify   nodeFlags = 1 << 13
	flagDefaultEffect  nodeFlags = 1 << 14
	flagPrefixDiverged nodeFlags = 1 << 15
)

type valueState uint8

const (
	stateUnset valueState = iota
	stateComputing
	stateValue
	stateErrored
)

const (
	inlineLinkPoolSize = 2
	cyclePanicMsg      = "signals: Detected cycle in computations."
)

func (rt *Runtime) setActiveConsumer(next *consumerNode) *consumerNode {
	prev := rt.activeConsumer
	rt.activeConsumer = next
	return prev
}

// pauseReactiveContext clears both activeConsumer (dependency tracking) and executingWatch
// (Runtime.OnCleanup scope). Unlike Untrack/UntrackDo—which intentionally keep executingWatch
// active so rt.OnCleanup works inside rt.UntrackDo blocks within an Effect—node-level callbacks
// (EqualFn, LinkedSignalOptions.Set, DestroyRef, SetScheduler, drainInbox, cleanups) must
// disable both so they neither leak dependencies nor hijack a caller Effect's OnCleanup.
func (rt *Runtime) pauseReactiveContext() (*consumerNode, *Watch) {
	prevConsumer := rt.activeConsumer
	prevWatch := rt.executingWatch
	rt.activeConsumer = nil
	rt.executingWatch = nil
	return prevConsumer, prevWatch
}

func (rt *Runtime) resumeReactiveContext(prevConsumer *consumerNode, prevWatch *Watch) {
	rt.executingWatch = prevWatch
	rt.activeConsumer = prevConsumer
}

func (rt *Runtime) producerUpdatesAllowed() bool {
	return rt.inComputedDepth == 0 && (rt.activeConsumer == nil || rt.activeConsumer.hasFlag(flagAllowWrites))
}

func (rt *Runtime) assertWritesAllowed() {
	if rt.inNotificationPhase {
		panic("signals: cannot write to signals during notification phase")
	}
	if rt.inComputedDepth > 0 {
		panic("signals: cannot write to signals within a computed derivation")
	}
	if !rt.producerUpdatesAllowed() {
		panic("signals: cannot write to signals within a read-only watch")
	}
}

func (rt *Runtime) producerIncrementEpoch() {
	rt.graphEpoch++
}

type dependencyLink struct {
	dep        *producerNode
	sub        *consumerNode
	depVersion uint64

	// Singly-linked forward dependency list owned by sub (producersHead .. producersTail),
	// or free-list pointer when sitting in sub.freeLinks.
	nextDep *dependencyLink

	// Doubly-linked reverse live-consumer list on dep (consumersHead .. consumersTail).
	// Populated ONLY while sub is Live so unreferenced Non-Live nodes and destroyed watchers are GC'd.
	prevSub *dependencyLink
	nextSub *dependencyLink
}

func (l *dependencyLink) isInLive() bool {
	return l.prevSub != nil || (l.dep != nil && l.dep.consumersHead == l)
}

type consumerHooks interface {
	recomputeValue()
	markedDirty()
}

// producerNode is the 56-byte upstream half of a reactive graph node.
type producerNode struct {
	rt            *Runtime
	version       uint64
	debugName     string
	consumersHead *dependencyLink
	consumersTail *dependencyLink
	flags         nodeFlags
	state         valueState
	inlineUsed    uint8
	_             uint32
}

// consumerNode is the 200-byte downstream half of a reactive graph node (Computed, LinkedSignal, Watch/Effect).
// producerNode MUST remain at offset 0 (enforced at compile time below).
type consumerNode struct {
	producerNode
	lastCleanEpoch uint64

	producersHead *dependencyLink
	producersTail *dependencyLink

	inlineLinks [inlineLinkPoolSize]dependencyLink
	freeLinks   *dependencyLink

	hooks consumerHooks
}

// Compile-time guarantee that consumerNode embeds producerNode at byte offset 0.
const _ = -uint(unsafe.Offsetof(consumerNode{}.producerNode))

func (p *producerNode) initProducer(rt *Runtime, debugName string, flags nodeFlags) {
	p.rt = rt
	p.debugName = debugName
	p.flags = flags
}

func (p *producerNode) hasFlag(f nodeFlags) bool {
	return p.flags&f != 0
}

func (p *producerNode) addFlag(f nodeFlags) {
	p.flags |= f
}

func (p *producerNode) removeFlag(f nodeFlags) {
	p.flags &^= f
}

func (p *producerNode) asConsumer() *consumerNode {
	if p.flags&flagIsConsumer == 0 {
		return nil
	}
	return (*consumerNode)(unsafe.Pointer(p))
}

func (c *consumerNode) initConsumer(rt *Runtime, debugName string, flags nodeFlags, hooks consumerHooks) {
	c.initProducer(rt, debugName, flags|flagIsConsumer)
	c.hooks = hooks
}

func (c *consumerNode) isLive() bool {
	return c.flags&flagAlwaysLive != 0 || c.consumersHead != nil
}

func (c *consumerNode) markClean() {
	c.removeFlag(flagDirty | flagMustPoll)
	c.lastCleanEpoch = c.rt.graphEpoch
}

func (c *consumerNode) allocLink(dep *producerNode, ver uint64, next *dependencyLink) *dependencyLink {
	var link *dependencyLink
	if c.freeLinks != nil {
		link = c.freeLinks
		c.freeLinks = link.nextDep
	} else if int(c.inlineUsed) < len(c.inlineLinks) {
		link = &c.inlineLinks[c.inlineUsed]
		c.inlineUsed++
	} else {
		link = &dependencyLink{}
	}
	link.dep = dep
	link.sub = c
	link.depVersion = ver
	link.nextDep = next
	link.prevSub = nil
	link.nextSub = nil
	return link
}

func (c *consumerNode) recycleLink(link *dependencyLink) {
	link.dep = nil
	link.sub = nil
	link.depVersion = 0
	link.prevSub = nil
	link.nextSub = nil
	link.nextDep = c.freeLinks
	c.freeLinks = link
}

func (rt *Runtime) consumerBeforeComputation(c *consumerNode) *consumerNode {
	if c != nil {
		c.producersTail = nil
		c.removeFlag(flagPrefixDiverged)
		c.addFlag(flagRecomputing)
	}
	return rt.setActiveConsumer(c)
}

func (rt *Runtime) consumerAfterComputation(c *consumerNode, prev *consumerNode) {
	rt.setActiveConsumer(prev)
	if c == nil {
		return
	}
	c.removeFlag(flagRecomputing | flagPrefixDiverged)

	tail := c.producersTail
	var toRemove *dependencyLink
	if tail != nil {
		toRemove = tail.nextDep
		tail.nextDep = nil
	} else {
		toRemove = c.producersHead
		c.producersHead = nil
	}

	if toRemove == nil {
		return
	}

	if c.isLive() {
		for cur := toRemove; cur != nil; cur = cur.nextDep {
			if cur.isInLive() {
				producerRemoveLiveConsumerLink(cur)
			}
		}
	}

	for cur := toRemove; cur != nil; {
		next := cur.nextDep
		c.recycleLink(cur)
		cur = next
	}
}

func consumerHasPrefixDep(consumer *consumerNode, prevLink *dependencyLink, p *producerNode) bool {
	for cur := consumer.producersHead; cur != nil; cur = cur.nextDep {
		if cur.dep == p {
			return true
		}
		if cur == prevLink {
			break
		}
	}
	return false
}

func producerAccessed(p *producerNode) {
	rt := p.rt
	if rt.inNotificationPhase {
		panic("signals: cannot read signals during notification phase")
	}

	consumer := rt.activeConsumer
	if consumer == nil {
		return
	}
	if p.asConsumer() == consumer {
		panic(cyclePanicMsg)
	}
	if consumer.hasFlag(flagDisposed) {
		return
	}

	prevLink := consumer.producersTail
	if prevLink != nil && prevLink.dep == p {
		return
	}

	var nextLink *dependencyLink
	if consumer.hasFlag(flagRecomputing) {
		if prevLink != nil {
			nextLink = prevLink.nextDep
		} else {
			nextLink = consumer.producersHead
		}
		if nextLink != nil && nextLink.dep == p {
			if consumer.hasFlag(flagPrefixDiverged) && prevLink != nil && consumerHasPrefixDep(consumer, prevLink, p) {
				prevLink.nextDep = nextLink.nextDep
				if nextLink.isInLive() {
					producerRemoveLiveConsumerLink(nextLink)
				}
				consumer.recycleLink(nextLink)
				return
			}
			consumer.producersTail = nextLink
			nextLink.depVersion = p.version
			return
		}
	}

	if prevLink != nil && consumerHasPrefixDep(consumer, prevLink, p) {
		return
	}

	if nextLink != nil {
		consumer.addFlag(flagPrefixDiverged)
	}
	newLink := consumer.allocLink(p, p.version, nextLink)
	consumer.producersTail = newLink
	if prevLink != nil {
		prevLink.nextDep = newLink
	} else {
		consumer.producersHead = newLink
	}

	if consumer.isLive() {
		producerAddLiveConsumer(p, newLink)
	}
}

func producerUpdateValueVersion(c *consumerNode) {
	rt := c.rt
	if rt.inNotificationPhase {
		panic("signals: cannot read signals during notification phase")
	}
	if c.hasFlag(flagDisposed) {
		return
	}

	if c.flags&(flagDirty|flagUnset|flagMustPoll) == 0 {
		if c.flags&flagCycleErrored == 0 && (c.flags&flagLive != 0 || c.lastCleanEpoch == rt.graphEpoch) {
			return
		}
	}

	if c.hasFlag(flagPolling) {
		panic(cyclePanicMsg)
	}

	if !c.hasFlag(flagUnset) && !c.hasFlag(flagCycleErrored) && !consumerPollProducersForChange(c) {
		c.markClean()
		return
	}

	c.hooks.recomputeValue()
	c.markClean()
}

func consumerPollProducersForChange(c *consumerNode) bool {
	c.addFlag(flagPolling)
	completed := false
	defer func() {
		c.removeFlag(flagPolling)
		if !completed && !c.hasFlag(flagAlwaysLive) {
			c.addFlag(flagMustPoll)
			c.removeFlag(flagDirty)
		}
	}()

	for link := c.producersHead; link != nil; link = link.nextDep {
		prod := link.dep
		seenVersion := link.depVersion

		if seenVersion != prod.version {
			completed = true
			return true
		}

		if up := prod.asConsumer(); up != nil {
			producerUpdateValueVersion(up)
			if seenVersion != prod.version {
				completed = true
				return true
			}
		}
	}
	completed = true
	return false
}

func nextNotifyConsumerLink(p *producerNode, link, prev *dependencyLink) *dependencyLink {
	if link.dep == p && link.isInLive() {
		return link.nextSub
	}
	if prev != nil && prev.dep == p && prev.isInLive() {
		return prev.nextSub
	}
	return p.consumersHead
}

func producerNotifyConsumers(p *producerNode) {
	if p.consumersHead == nil {
		return
	}

	rt := p.rt
	prev := rt.inNotificationPhase
	rt.inNotificationPhase = true
	var curLink, curPrev *dependencyLink
	completed := false
	defer func() {
		if !completed && curLink != nil {
			for link := nextNotifyConsumerLink(p, curLink, curPrev); link != nil; link = link.nextSub {
				if sub := link.sub; sub != nil && !sub.hasFlag(flagDirty) && !sub.hasFlag(flagDisposed) {
					consumerMarkDirtyRecover(sub)
				}
			}
		}
		rt.inNotificationPhase = prev
	}()

	for link := p.consumersHead; link != nil; {
		curLink = link
		curPrev = link.prevSub
		sub := link.sub
		if sub != nil && !sub.hasFlag(flagDirty) && !sub.hasFlag(flagDisposed) {
			consumerMarkDirty(sub)
			link = nextNotifyConsumerLink(p, curLink, curPrev)
			continue
		}
		link = link.nextSub
	}
	completed = true
}

func consumerMarkDirtyRecover(c *consumerNode) {
	if c.hasFlag(flagDisposed) {
		return
	}
	if c.hasFlag(flagDefaultEffect) {
		c.addFlag(flagDirty)
		if w, ok := c.hooks.(*Watch); ok {
			enqueueDefaultEffect(w)
		}
		return
	}
	if c.hasFlag(flagAlwaysLive) {
		return
	}
	if c.hasFlag(flagMustPoll) {
		return
	}
	c.addFlag(flagMustPoll)
	for link := c.consumersHead; link != nil; link = link.nextSub {
		if sub := link.sub; sub != nil && !sub.hasFlag(flagDirty) && !sub.hasFlag(flagDisposed) {
			consumerMarkDirtyRecover(sub)
		}
	}
}

func consumerMarkDirty(c *consumerNode) {
	if c.hasFlag(flagDisposed) {
		return
	}
	c.addFlag(flagDirty)
	completed := false
	defer func() {
		if !completed {
			c.removeFlag(flagDirty)
			if !c.hasFlag(flagAlwaysLive) {
				c.addFlag(flagMustPoll)
			}
		}
	}()
	producerNotifyConsumers(&c.producerNode)
	if c.hooks != nil {
		c.hooks.markedDirty()
	}
	completed = true
}

func clearUpstreamDirtyFirewall(c *consumerNode) {
	for link := c.producersHead; link != nil; link = link.nextDep {
		if up := link.dep.asConsumer(); up != nil && !up.hasFlag(flagAlwaysLive) {
			if up.hasFlag(flagDirty) {
				up.removeFlag(flagDirty)
				up.addFlag(flagMustPoll)
				clearUpstreamDirtyFirewall(up)
			}
		}
	}
}

func producerAddLiveConsumer(prod *producerNode, link *dependencyLink) {
	if link.isInLive() {
		return
	}
	upConsumer := prod.asConsumer()
	wasLive := upConsumer != nil && upConsumer.isLive()

	tail := prod.consumersTail
	link.nextSub = nil
	link.prevSub = tail
	if tail != nil {
		tail.nextSub = link
	} else {
		prod.consumersHead = link
		prod.addFlag(flagLive)
	}
	prod.consumersTail = link

	if upConsumer != nil && !wasLive {
		upConsumer.addFlag(flagLive)
		for upLink := upConsumer.producersHead; upLink != nil; upLink = upLink.nextDep {
			producerAddLiveConsumer(upLink.dep, upLink)
		}
	}
}

func producerRemoveLiveConsumerLink(link *dependencyLink) {
	if !link.isInLive() {
		return
	}
	prod := link.dep
	nextSub := link.nextSub
	prevSub := link.prevSub
	link.nextSub = nil
	link.prevSub = nil

	if nextSub != nil {
		nextSub.prevSub = prevSub
	} else {
		prod.consumersTail = prevSub
	}
	if prevSub != nil {
		prevSub.nextSub = nextSub
	} else {
		prod.consumersHead = nextSub
		if nextSub == nil && !prod.hasFlag(flagAlwaysLive) {
			prod.removeFlag(flagLive)
		}
		if upConsumer := prod.asConsumer(); upConsumer != nil && !upConsumer.isLive() {
			for upLink := upConsumer.producersHead; upLink != nil; upLink = upLink.nextDep {
				if upLink.isInLive() {
					producerRemoveLiveConsumerLink(upLink)
				}
			}
		}
	}
}

func consumerDestroy(c *consumerNode) {
	if c.hasFlag(flagDisposed) {
		return
	}
	c.addFlag(flagDisposed)

	for link := c.producersHead; link != nil; link = link.nextDep {
		if link.isInLive() {
			producerRemoveLiveConsumerLink(link)
		}
	}

	for link := c.producersHead; link != nil; {
		next := link.nextDep
		link.dep = nil
		link.sub = nil
		link.nextDep = nil
		link.prevSub = nil
		link.nextSub = nil
		link = next
	}
	c.producersHead = nil
	c.producersTail = nil
	c.freeLinks = nil
	c.consumersHead = nil
	c.consumersTail = nil
	c.hooks = nil
	clear(c.inlineLinks[:])
}
