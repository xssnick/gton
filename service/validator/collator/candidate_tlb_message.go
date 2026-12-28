package collator

func (c *candidateCursor) internalAddr() bool {
	if !c.bit() {
		return false
	}
	variable := c.bit()
	if c.bit() {
		depth := c.read(5)
		if depth == 0 || depth > 30 || !c.skip(depth) {
			return false
		}
	}
	if variable {
		return c.skip(32 + c.read(9))
	}
	return c.skip(264)
}

func (c *candidateCursor) externalAddr() bool {
	return !c.bit() && (!c.bit() || c.skip(c.read(9)))
}

func (c *candidateCursor) intermediateAddr() bool {
	if !c.bit() {
		return c.read(7) <= 96
	}
	if c.bit() {
		return c.skip(96)
	}
	return c.skip(72)
}

func (c *candidateCursor) envelope() bool {
	tag := c.read(4)
	if (tag != 4 && tag != 5) || !c.intermediateAddr() || !c.intermediateAddr() || !c.grams() || !c.ref(shapeMessage) {
		return false
	}
	return tag == 4 || (c.optional(64) && (!c.bit() || (c.read(4) == 0 && c.skip(32) && c.internalAddr() && c.skip(64))))
}

func (c *candidateCursor) commonMsgInfo() bool {
	if !c.bit() {
		return c.skip(3) && c.internalAddr() && c.internalAddr() && c.currency() &&
			c.grams() && c.grams() && c.skip(96)
	}
	if !c.bit() {
		return c.externalAddr() && c.internalAddr() && c.grams()
	}
	return c.internalAddr() && c.externalAddr() && c.skip(96)
}

func (c *candidateCursor) message() bool {
	if !c.commonMsgInfo() {
		return false
	}
	if c.bit() {
		if c.bit() {
			if !c.ref(shapeStateInit) {
				return false
			}
		} else if !c.stateInit() {
			return false
		}
	}
	if c.bit() {
		return c.ref(shapeAny)
	}
	return c.SkipBitsAndRefs(c.BitsLeft(), c.RefsNum()) == nil
}

func (c *candidateCursor) inMsg() bool {
	switch c.read(3) {
	case 0:
		return c.ref(shapeMessage) && c.ref(shapeTransaction)
	case 1:
		switch c.read(2) {
		case 0:
			return c.ref(shapeEnvelope) && c.ref(shapeTransaction) && c.grams()
		case 1:
			return c.ref(shapeEnvelope) && c.ref(shapeEnvelope)
		}
	case 2:
		return c.ref(shapeMessage) && c.ref(shapeTransaction) && c.grams() && c.opaque()
	case 3, 4:
		return c.ref(shapeEnvelope) && c.ref(shapeTransaction) && c.grams()
	case 5:
		return c.ref(shapeEnvelope) && c.ref(shapeEnvelope) && c.grams()
	case 6:
		return c.ref(shapeEnvelope) && c.skip(64) && c.grams()
	case 7:
		return c.ref(shapeEnvelope) && c.skip(64) && c.grams() && c.opaque()
	}
	return false
}

func (c *candidateCursor) outMsg() bool {
	switch c.read(3) {
	case 0:
		return c.ref(shapeMessage) && c.ref(shapeTransaction)
	case 1:
		return c.ref(shapeEnvelope) && c.ref(shapeTransaction)
	case 2:
		return c.ref(shapeEnvelope) && c.ref(shapeTransaction) && c.ref(shapeInMsg)
	case 3, 4, 7:
		return c.ref(shapeEnvelope) && c.ref(shapeInMsg)
	case 5:
		switch c.read(2) {
		case 0:
			return c.ref(shapeEnvelope) && c.ref(shapeTransaction)
		case 1:
			return c.ref(shapeEnvelope) && c.ref(shapeInMsg)
		}
	case 6:
		if c.bit() {
			return c.skip(416)
		}
		return c.ref(shapeEnvelope) && c.skip(63)
	}
	return false
}
