//go:build race || sigdebug

package signals

import "unsafe"

// Full-defense debug/race replacement for graph.go:
// - Verifies goroutine ownership directly on producerAccessed;
// - Enforces 5-layer write guards (notification phase, Resource params, Computed+Untrack, read-only hooks, read-only Watch);
// - Enforces 4-layer lifecycle/side-effect guards across notification phase, read-only hooks, Resource params, and Computed+Untrack;
// - Verifies live-subscriber integrity during push notifications.

type nodeFlags uint8

const (
	flagNone        nodeFlags = 0
	flagDirty       nodeFlags = 1 << 0
	flagDisposed    nodeFlags = 1 << 1
	flagComparable  nodeFlags = 1 << 2
	flagFloat       nodeFlags = 1 << 3
	flagIsConsumer  nodeFlags = 1 << 4
	flagRecomputing nodeFlags = 1 << 5
	flagAlwaysLive  nodeFlags = 1 << 6
	flagAllowWrites nodeFlags = 1 << 7
)

type valueState uint8

const (
	stateUnset valueState = iota
	stateComputing
	stateValue
	stateErrored
)

const inlineLinkPoolSize = 2

func (rt *Runtime) setActiveConsumer(next *consumerNode) *consumerNode {
	prev := rt.activeConsumer
	rt.activeConsumer = next
	return prev
}

func (rt *Runtime) producerUpdatesAllowed() bool {
	return rt.activeConsumer == nil || rt.activeConsumer.hasFlag(flagAllowWrites)
}

func (rt *Runtime) assertWritesAllowed() {
	if rt.inNotificationPhase {
		rt.panicContract("signals: cannot write to signals during notification phase")
	}
	if rt.debug.readOnlyHook {
		rt.panicContract("signals: cannot write to signals inside " + rt.debug.hookScope)
	}
	if rt.debug.inResourceParamsDepth > 0 {
		rt.panicContract("signals: cannot write to signals inside Resource params")
	}
	if rt.debug.computedDepth > 0 {
		rt.panicContract("signals: cannot write to signals within a computed derivation")
	}
	if !rt.producerUpdatesAllowed() {
		if rt.activeConsumer != nil && rt.activeConsumer.hasFlag(flagAlwaysLive) {
			rt.panicContract("signals: cannot write to signals within a read-only watch")
		}
		rt.panicContract("signals: cannot write to signals within a computed derivation")
	}
}

func (rt *Runtime) assertSideEffectsAllowed(opName, paramsMsg, computedMsg string) {
	if rt.inNotificationPhase {
		rt.panicContract("signals: cannot call " + opName + " during notification phase")
	}
	if rt.debug.readOnlyHook {
		rt.panicContract("signals: illegal " + opName + " call inside " + rt.debug.hookScope)
	}
	if rt.debug.inResourceParamsDepth > 0 {
		rt.panicContract(paramsMsg)
	}
	if rt.debug.computedDepth > 0 {
		rt.panicContract(computedMsg)
	}
	if c := rt.activeConsumer; c != nil && !c.hasFlag(flagAlwaysLive) {
		rt.panicContract(computedMsg)
	}
}

func (rt *Runtime) producerIncrementEpoch() {
	rt.graphEpoch++
}

type dependencyLink struct {
	dep        *producerNode
	sub        *consumerNode
	depVersion uint64

	nextDep *dependencyLink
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

type producerNode struct {
	rt            *Runtime
	version       uint64
	debugName     string
	consumersHead *dependencyLink
	consumersTail *dependencyLink
	flags         nodeFlags
	state         valueState
	inlineUsed    uint8
	wflags        uint8
	lastTrackID   uint32
}

type consumerNode struct {
	producerNode
	lastCleanEpoch uint64

	producersHead *dependencyLink
	producersTail *dependencyLink

	inlineLinks [inlineLinkPoolSize]dependencyLink
	freeLinks   *dependencyLink

	hooks consumerHooks
}

const _ = -uint(unsafe.Offsetof(consumerNode{}.producerNode))

func (p *producerNode) initProducer(rt *Runtime, debugName string, flags nodeFlags) {
	p.rt = rt
	p.debugName = debugName
	p.flags = flags
}

func (p *producerNode) hasFlag(f nodeFlags) bool    { return p.flags&f != 0 }
func (p *producerNode) addFlag(f nodeFlags)         { p.flags |= f }
func (p *producerNode) removeFlag(f nodeFlags)      { p.flags &^= f }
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

func (c *consumerNode) mustRecompute() bool {
	return c.state == stateUnset || c.state == stateComputing
}

func (c *consumerNode) markClean() {
	c.removeFlag(flagDirty)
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

func (rt *Runtime) consumerBeforeComputation(c *consumerNode) (*consumerNode, uint32) {
	prevTrackID := rt.activeTrackID
	if c != nil {
		c.producersTail = nil
		c.addFlag(flagRecomputing)
		rt.nextTrackID++
		if rt.nextTrackID == 0 {
			rt.nextTrackID = 1
			rt.trackIDWrapped = true
		}
		rt.activeTrackID = rt.nextTrackID
	} else {
		rt.activeTrackID = 0
	}
	return rt.setActiveConsumer(c), prevTrackID
}

func (rt *Runtime) consumerAfterComputation(c *consumerNode, prev *consumerNode, prevTrackID uint32) {
	rt.activeTrackID = prevTrackID
	rt.setActiveConsumer(prev)
	if c == nil {
		return
	}
	c.removeFlag(flagRecomputing)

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
	rt.checkGoroutine("Signal.Get", p.debugName)
	if rt.inNotificationPhase {
		rt.panicContract("signals: cannot read signals during notification phase")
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

	trackID := rt.activeTrackID
	if prevLink != nil {
		alreadyTracked := false
		if !rt.trackIDWrapped && p.lastTrackID == trackID {
			alreadyTracked = true
		} else if rt.trackIDWrapped || p.lastTrackID > trackID {
			alreadyTracked = consumerHasPrefixDep(consumer, prevLink, p)
			if alreadyTracked {
				p.lastTrackID = trackID
			}
		}
		if alreadyTracked {
			if consumer.hasFlag(flagRecomputing) {
				if next := prevLink.nextDep; next != nil && next.dep == p {
					prevLink.nextDep = next.nextDep
					if next.isInLive() {
						producerRemoveLiveConsumerLink(next)
					}
					consumer.recycleLink(next)
				}
			}
			return
		}
	}
	p.lastTrackID = trackID

	var nextLink *dependencyLink
	if consumer.hasFlag(flagRecomputing) {
		if prevLink != nil {
			nextLink = prevLink.nextDep
		} else {
			nextLink = consumer.producersHead
		}
		if nextLink != nil && nextLink.dep == p {
			consumer.producersTail = nextLink
			nextLink.depVersion = p.version
			return
		}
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
		rt.panicContract("signals: cannot read signals during notification phase")
	}
	if c.hasFlag(flagDisposed) {
		return
	}

	if !c.hasFlag(flagDirty) && !c.mustRecompute() {
		if c.isLive() || c.lastCleanEpoch == rt.graphEpoch {
			return
		}
	}

	if !c.mustRecompute() && !consumerPollProducersForChange(c) {
		c.markClean()
		return
	}

	c.hooks.recomputeValue()
	c.markClean()
}

func consumerPollProducersForChange(c *consumerNode) bool {
	for link := c.producersHead; link != nil; link = link.nextDep {
		prod := link.dep
		seenVersion := link.depVersion

		if seenVersion != prod.version {
			return true
		}

		if up := prod.asConsumer(); up != nil {
			producerUpdateValueVersion(up)
			if seenVersion != prod.version {
				return true
			}
		}
	}
	return false
}

func producerNotifyConsumers(p *producerNode) {
	if p.consumersHead == nil {
		return
	}

	rt := p.rt
	prev := rt.inNotificationPhase
	rt.inNotificationPhase = true
	defer func() {
		rt.inNotificationPhase = prev
	}()

	for link := p.consumersHead; link != nil; link = link.nextSub {
		sub := link.sub
		if sub == nil {
			rt.panicContract("signals: corrupted live subscriber link (nil consumer) during notification phase")
		}
		if !sub.hasFlag(flagDirty) && !sub.hasFlag(flagDisposed) {
			consumerMarkDirty(sub)
		}
	}
}

func consumerMarkDirty(c *consumerNode) {
	if c.hasFlag(flagDisposed) {
		return
	}
	c.addFlag(flagDirty)
	producerNotifyConsumers(&c.producerNode)
	if c.hooks != nil {
		c.hooks.markedDirty()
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
	}
	prod.consumersTail = link

	if upConsumer != nil && !wasLive {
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
