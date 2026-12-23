package collator

// These are the typed cells reachable from Block and ShardState in block.tlb.
// Fixed fields without constraints can be skipped together. A ^Cell consumes
// a reference slot only, whereas ^Any (a message body) is a typed reference.
func (c *candidateCursor) value(kind candidateShape, width uint) bool {
	switch kind {
	case shapeBlock:
		return c.read(32) == 0x11ef55aa && c.skip(32) && c.ref(shapeInfo) &&
			c.ref(shapeFlow) && c.opaque() && c.ref(shapeExtra)
	case shapeInfo:
		return c.blockInfo()
	case shapeExtRef:
		return c.skip(608)
	case shapeMergedRefs:
		return c.ref(shapeExtRef) && c.ref(shapeExtRef)
	case shapeFlow:
		tag := c.read(32)
		return (tag == 0xb8e48dfb || tag == 0x3ebf98b7) && c.ref(shapeFourCurrencies) &&
			c.currency() && (tag == 0xb8e48dfb || c.currency()) && c.ref(shapeFourCurrencies)
	case shapeFourCurrencies:
		return c.currency() && c.currency() && c.currency() && c.currency()
	case shapeExtra:
		return c.read(32) == 0x4a33f6fd &&
			c.descriptor(shapeIncoming, "inbound message descriptors") &&
			c.descriptor(shapeOutgoing, "outbound message descriptors") &&
			c.descriptor(shapeAccountBlocks, "account blocks") &&
			c.skip(512) && c.maybeRef(shapeMCExtra)
	case shapeIncoming:
		return c.dict(dictIn, 256)
	case shapeOutgoing:
		return c.dict(dictOut, 256)
	case shapeAccountBlocks:
		return c.dict(dictBlocks, 256)
	case shapeMCExtra:
		if c.read(16) != 0xcca5 {
			return false
		}
		key := c.bit()
		return c.dict(dictShards, 32) && c.dict(dictShardFees, 96) && c.ref(shapeMCExtraAux) && (!key || c.config())
	case shapeMCExtraAux:
		return c.dict(dictSignatures, 16) && c.maybeRef(shapeInMsg) && c.maybeRef(shapeInMsg)
	case shapeCertificate:
		return c.read(4) == 4 && c.read(32) == 0x8e81278a && c.skip(320) && c.signature()
	case shapeInMsg:
		return c.inMsg()
	case shapeTransaction:
		return c.read(4) == 7 && c.skip(691) && c.ref(shapeTxMessages) && c.currency() &&
			c.ref(shapeHashUpdate) && c.ref(shapeTxDescr)
	case shapeTxMessages:
		return c.maybeRef(shapeMessage) && c.dict(dictMessages, 15)
	case shapeHashUpdate:
		return c.read(8) == 0x72 && c.skip(512)
	case shapeTxDescr:
		return c.txDescr()
	case shapeCompute:
		return c.varUint7() && c.varUint7() && (!c.bit() || c.varUint3()) &&
			c.skip(40) && c.optional(32) && c.skip(544)
	case shapeAction:
		return c.skip(3) && c.statusChange() && c.optionalGrams() && c.optionalGrams() &&
			c.skip(32) && c.optional(32) && c.skip(320) && c.storageUsed()
	case shapeState, shapeUnsplit:
		tag := c.read(32)
		if tag == 0x5f327da5 && kind == shapeState {
			return c.ref(shapeUnsplit) && c.ref(shapeUnsplit)
		}
		return tag == 0x9023afe2 && c.skip(32) && c.shardIdent() && c.skip(192) &&
			c.ref(shapeQueue) && c.skip(1) && c.ref(shapeAccounts) && c.ref(shapeStats) && c.maybeRef(shapeMCState)
	case shapeQueue:
		return c.dict(dictQueue, 352) && c.dict(dictProcessed, 96) &&
			(!c.bit() || (c.read(4) == 0 && c.dict(dictDispatch, 256) && c.optional(48)))
	case shapeAccounts:
		return c.dict(dictAccounts, 256)
	case shapeStats:
		return c.skip(128) && c.currency() && c.currency() && c.dict(dictLibraries, 256) && c.optional(608)
	case shapeAccount:
		return c.account()
	case shapeMCState:
		return c.read(16) == 0xcc26 && c.dict(dictShards, 32) && c.config() && c.ref(shapeMCStateAux) && c.currency()
	case shapeMCStateAux:
		flags := c.read(16)
		if flags > 1 || !c.skip(65) || !c.dict(dictOldBlocks, 32) || !c.skip(1) || !c.optional(608) {
			return false
		}
		if flags == 0 {
			return true
		}
		switch c.read(8) {
		case 0x17:
			return c.dict(dictCreators, 256)
		case 0x34:
			return c.dict(dictCreatorsAug, 256)
		}
		return false
	case shapeShardTree:
		if c.bit() {
			return c.ref(shapeShardTree) && c.ref(shapeShardTree)
		}
		tag := c.read(4)
		if !c.skip(709) || c.read(3) != 0 || !c.skip(160) || !c.optional(65) {
			return false
		}
		return (tag == 0xb && c.currency() && c.currency()) || (tag == 0xa && c.ref(shapeTwoCurrencies))
	case shapeTwoCurrencies:
		return c.currency() && c.currency()
	case shapeEnvelope:
		return c.envelope()
	case shapeMessage:
		return c.message()
	case shapeStateInit:
		return c.stateInit()
	case shapeAny:
		return c.SkipBitsAndRefs(c.BitsLeft(), c.RefsNum()) == nil
	default:
		return c.edge(kind, width)
	}
}

func (c *candidateCursor) descriptor(kind candidateShape, name string) bool {
	if !c.ref(kind) {
		c.v.section = name
		return false
	}
	return true
}

func (c *candidateCursor) blockInfo() bool {
	if c.read(32) != 0x9bc7a987 || !c.skip(32) {
		return false
	}
	shard, merged := c.bit(), c.bit()
	if !c.skip(5) {
		return false
	}
	vert, flags := c.read(1), c.read(8)
	if flags > 3 || c.read(32) == 0 || c.read(32) < vert || !c.shardIdent() || !c.skip(288) {
		return false
	}
	if flags&1 != 0 && (c.read(8) != 0xc4 || !c.skip(96)) {
		return false
	}
	prev := shapeExtRef
	if merged {
		prev = shapeMergedRefs
	}
	return (!shard || c.ref(shapeExtRef)) && c.ref(prev) && (vert == 0 || c.ref(shapeExtRef))
}

func (c *candidateCursor) signature() bool {
	switch c.read(4) {
	case 5:
		return c.skip(512)
	case 15:
		return c.ref(shapeCertificate) && c.read(4) == 5 && c.skip(512)
	}
	return false
}

func (c *candidateCursor) shardIdent() bool    { return c.read(8) <= 60 && c.skip(96) }
func (c *candidateCursor) config() bool        { return c.skip(256) && c.child(dictConfig, 32) }
func (c *candidateCursor) currency() bool      { return c.grams() && c.dict(dictCurrencies, 32) }
func (c *candidateCursor) grams() bool         { return c.skip(c.read(4) * 8) }
func (c *candidateCursor) optionalGrams() bool { return !c.bit() || c.grams() }
func (c *candidateCursor) storageUsed() bool   { return c.varUint7() && c.varUint7() }

func (c *candidateCursor) varUint7() bool {
	n := c.read(3)
	return n < 7 && c.skip(n*8)
}

func (c *candidateCursor) varUint3() bool {
	n := c.read(2)
	return n < 3 && c.skip(n*8)
}

func (c *candidateCursor) account() bool {
	if !c.bit() {
		return true
	}
	if !c.internalAddr() || !c.storageUsed() {
		return false
	}
	extra := c.read(3)
	if extra > 1 || (extra == 1 && !c.skip(256)) || !c.skip(32) || !c.optionalGrams() || !c.skip(64) || !c.currency() {
		return false
	}
	if c.bit() {
		return c.stateInit()
	}
	return c.optional(256)
}

func (c *candidateCursor) stateInit() bool {
	return c.optional(5) && c.optional(2) && (!c.bit() || c.opaque()) && (!c.bit() || c.opaque()) && (!c.bit() || c.opaque())
}

func (c *candidateCursor) statusChange() bool { return c.optional(1) }
func (c *candidateCursor) storagePhase() bool {
	return c.grams() && c.optionalGrams() && c.statusChange()
}
func (c *candidateCursor) creditPhase() bool { return c.optionalGrams() && c.currency() }

func (c *candidateCursor) computePhase() bool {
	if !c.bit() {
		return c.read(2) != 3 || !c.bit()
	}
	return c.skip(3) && c.grams() && c.ref(shapeCompute)
}

func (c *candidateCursor) bouncePhase() bool {
	if c.bit() {
		return c.storageUsed() && c.grams() && c.grams()
	}
	return !c.bit() || (c.storageUsed() && c.grams())
}

func (c *candidateCursor) txDescr() bool {
	switch c.read(4) {
	case 0: // ordinary
		return c.skip(1) && (!c.bit() || c.storagePhase()) && (!c.bit() || c.creditPhase()) &&
			c.computePhase() && c.maybeRef(shapeAction) && c.skip(1) && (!c.bit() || c.bouncePhase()) && c.skip(1)
	case 1: // storage
		return c.storagePhase()
	case 2, 3: // tick, tock
		return c.storagePhase() && c.computePhase() && c.maybeRef(shapeAction) && c.skip(2)
	case 4: // split prepare
		return c.skip(524) && (!c.bit() || c.storagePhase()) && c.computePhase() && c.maybeRef(shapeAction) && c.skip(2)
	case 5: // split install
		return c.skip(524) && c.ref(shapeTransaction) && c.skip(1)
	case 6: // merge prepare
		return c.skip(524) && c.storagePhase() && c.skip(1)
	case 7: // merge install
		return c.skip(524) && c.ref(shapeTransaction) && (!c.bit() || c.storagePhase()) &&
			(!c.bit() || c.creditPhase()) && c.computePhase() && c.maybeRef(shapeAction) && c.skip(2)
	}
	return false
}
