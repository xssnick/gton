package msgpool

import (
	"hash/maphash"
	"math/bits"
)

// messageIndex indexes an immutable snapshot of message pointers.
// Each slot holds a fingerprint and a 1-based position, never a pointer
// into the messages. We know the final size, never delete and leave at
// least a third of each table empty. Always compare the entire identity.
type messageIndex struct {
	entries []*InternalMessage
	keys    []int
	envs    []int
	orders  []int
}

var messageSlotSeed = maphash.MakeSeed()

func newMessageIndex(entries []*InternalMessage, withOrder bool) messageIndex {
	n := len(entries)
	if n == 0 {
		return messageIndex{}
	}

	size := 1 << bits.Len(uint(n+n/2))
	count := 2
	if withOrder {
		count++
	}

	slots := make([]int, count*size)
	return messageIndex{
		entries: entries,
		keys:    slots[:size:size],
		envs:    slots[size : 2*size : 2*size],
		orders:  slots[2*size:],
	}
}

// Use the spare high bits of a slot as a fingerprint. Probe collisions
// seldom need a pointer chase through the queue. A fingerprint is only a
// filter: a hit always checks the full identity. add=0 is read-only.
func (m *messageIndex) probe(slots []int, hash, add int, matches func(*InternalMessage) bool) *InternalMessage {
	if len(slots) == 0 {
		return nil
	}

	mask := len(slots) - 1
	for i := hash & mask; ; i = (i + 1) & mask {
		v := slots[i]
		if v == 0 {
			if add != 0 {
				slots[i] = hash&^mask | add
			}
			return nil
		}
		if (v^hash)&^mask == 0 {
			msg := m.entries[(v&mask)-1]
			if matches(msg) {
				return msg
			}
		}
	}
}

func (m *messageIndex) key(key *QueueKey, hash, add int) *InternalMessage {
	return m.probe(m.keys, hash, add, func(msg *InternalMessage) bool { return msg.Key == *key })
}

func (m *messageIndex) env(env *[32]byte, hash, add int) *InternalMessage {
	return m.probe(m.envs, hash, add, func(msg *InternalMessage) bool { return msg.EnvHash == *env })
}

func (m *messageIndex) order(key *branchOrderKey, hash, add int) *InternalMessage {
	return m.probe(m.orders, hash, add, func(msg *InternalMessage) bool {
		return msg.EnqueuedLT == key.lt && msg.Key.MsgHash() == key.hash
	})
}

func keyHash(key *QueueKey) int         { return int(maphash.Bytes(messageSlotSeed, key[:])) }
func envHash(env *[32]byte) int         { return int(maphash.Bytes(messageSlotSeed, env[:])) }
func orderHash(key *branchOrderKey) int { return int(maphash.Comparable(messageSlotSeed, *key)) }

// Every removal resolved to a unique live holder of all three identities.
func (m *messageIndex) contains(msg *InternalMessage) bool {
	return m.key(&msg.Key, keyHash(&msg.Key), 0) == msg
}

// insert is only called while constructing an index. A duplicate invalidates
// the entire index, so a partially inserted entry can never be observed.
func (m *messageIndex) insert(i int) bool {
	msg := m.entries[i]
	order := orderKey(msg)
	return m.key(&msg.Key, keyHash(&msg.Key), i+1) == nil &&
		m.env(&msg.EnvHash, envHash(&msg.EnvHash), i+1) == nil &&
		m.order(&order, orderHash(&order), i+1) == nil
}
