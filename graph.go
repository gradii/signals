package signals

import (
	"iter"
	"unsafe"
)

type nodeFlags uint16

const (
	flagNone        nodeFlags = 0
	flagDirty       nodeFlags = 1 << 0
	flagDisposed    nodeFlags = 1 << 1
	flagLive        nodeFlags = 1 << 2
	flagUnset       nodeFlags = 1 << 3
	flagAllowWrites nodeFlags = 1 << 4
	flagAlwaysLive  nodeFlags = 1 << 5
	flagComparable  nodeFlags = 1 << 6
	flagInQueue     nodeFlags = 1 << 7
	flagRecomputing nodeFlags = 1 << 8
	flagIsConsumer  nodeFlags = 1 << 9
	flagPolling     nodeFlags = 1 << 10
)

type valueState uint8

const (
	stateUnset valueState = iota
	stateComputing
	stateValue
	stateErrored
)

const inlineLinkPoolSize = 2

var (
	activeConsumer      *consumerNode
	inNotificationPhase bool
	graphEpoch          uint64 = 1
)

func setActiveConsumer(next *consumerNode) *consumerNode {
	prev := activeConsumer
	activeConsumer = next
	return prev
}

func producerUpdatesAllowed() bool {
	return activeConsumer == nil || activeConsumer.hasFlag(flagAllowWrites)
}

func assertWritesAllowed() {
	if !producerUpdatesAllowed() {
		panic("signals: cannot write to signals within a computed derivation")
	}
}

func producerIncrementEpoch() {
	graphEpoch++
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

// producerNode is the 48-byte upstream half of a reactive graph node.
type producerNode struct {
	version       uint64
	debugName     string
	consumersHead *dependencyLink
	consumersTail *dependencyLink
	flags         nodeFlags
	state         valueState
	inlineUsed    uint8
	_             uint32
}

// consumerNode is the 192-byte downstream half of a reactive graph node (Computed, LinkedSignal, Watch/Effect).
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

func (p *producerNode) initProducer(debugName string, flags nodeFlags) {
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

func (p *producerNode) liveSubs() iter.Seq[*consumerNode] {
	return func(yield func(*consumerNode) bool) {
		var snapshot []*consumerNode
		for link := p.consumersHead; link != nil; link = link.nextSub {
			snapshot = append(snapshot, link.sub)
		}
		for _, sub := range snapshot {
			if !yield(sub) {
				return
			}
		}
	}
}

func (c *consumerNode) initConsumer(debugName string, flags nodeFlags, hooks consumerHooks) {
	c.initProducer(debugName, flags|flagIsConsumer)
	c.hooks = hooks
}

func (c *consumerNode) isLive() bool {
	return c.flags&flagAlwaysLive != 0 || c.consumersHead != nil
}

func (c *consumerNode) markClean() {
	c.removeFlag(flagDirty)
	c.lastCleanEpoch = graphEpoch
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

func (c *consumerNode) deps() iter.Seq[*producerNode] {
	return func(yield func(*producerNode) bool) {
		var snapshot []*producerNode
		for link := c.producersHead; link != nil; link = link.nextDep {
			snapshot = append(snapshot, link.dep)
		}
		for _, dep := range snapshot {
			if !yield(dep) {
				return
			}
		}
	}
}

func consumerBeforeComputation(c *consumerNode) *consumerNode {
	if c != nil {
		c.producersTail = nil
		c.addFlag(flagRecomputing)
	}
	return setActiveConsumer(c)
}

func consumerAfterComputation(c *consumerNode, prev *consumerNode) {
	setActiveConsumer(prev)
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

func producerAccessed(p *producerNode) {
	if inNotificationPhase {
		panic("signals: cannot read signals during notification phase")
	}

	consumer := activeConsumer
	if consumer == nil {
		return
	}
	if p.asConsumer() == consumer {
		panic("signals: Detected cycle in computations.")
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
			consumer.producersTail = nextLink
			nextLink.depVersion = p.version
			return
		}
	}

	if prevLink != nil {
		for cur := consumer.producersHead; ; cur = cur.nextDep {
			if cur.dep == p {
				return
			}
			if cur == prevLink || cur.nextDep == nil {
				break
			}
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
	if c.hasFlag(flagDisposed) {
		return
	}

	if c.flags&(flagDirty|flagUnset) == 0 {
		if c.flags&flagLive != 0 || c.lastCleanEpoch == graphEpoch {
			return
		}
	}

	if c.hasFlag(flagPolling) {
		panic("signals: Detected cycle in computations.")
	}

	if !c.hasFlag(flagUnset) && !consumerPollProducersForChange(c) {
		c.markClean()
		return
	}

	c.hooks.recomputeValue()
	c.markClean()
}

func consumerPollProducersForChange(c *consumerNode) bool {
	c.addFlag(flagPolling)
	defer c.removeFlag(flagPolling)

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

	prev := inNotificationPhase
	inNotificationPhase = true
	defer func() {
		inNotificationPhase = prev
	}()

	for link := p.consumersHead; link != nil; link = link.nextSub {
		sub := link.sub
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
