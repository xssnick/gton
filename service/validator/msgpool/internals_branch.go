package msgpool

import (
	"container/heap"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

// Branch is one validator session's speculative internal-message lineage.
// Message payloads remain owned by msgpool and are shared read-only. Branch
// state contains only pointer snapshots, immutable candidate deltas and their
// indexes; feed updates never acquire its lock or mutate it.
type Branch struct {
	destination ShardIdent
	state       *destinationState
	routing     *internalsSnapshot

	mu         sync.Mutex
	closed     bool
	sources    map[branchSourceKey]*branchSource
	candidates map[[32]byte]*branchCandidate
	children   map[[32]byte]map[[32]byte]struct{}
}

type branchSourceKey struct {
	source  ShardIdent
	visible SourceRef
}

type branchSource struct {
	entries []*InternalMessage
}

type branchBase struct {
	sources []CandidateSource
	index   messageIndex
}

type branchCandidate struct {
	id     [32]byte
	seqno  uint32
	parent *branchCandidate
	base   *branchBase
	delta  branchDelta
}

type branchDelta struct {
	raw        *InternalsDelta
	insertions messageIndex
	removals   messageIndex
}

type branchOrderKey struct {
	lt   uint64
	hash [32]byte
}

func newBranch(destination ShardIdent, state *destinationState, routing *internalsSnapshot) *Branch {
	return &Branch{
		destination: destination,
		state:       state,
		routing:     routing,
		sources:     make(map[branchSourceKey]*branchSource),
		candidates:  make(map[[32]byte]*branchCandidate),
		children:    make(map[[32]byte]map[[32]byte]struct{}),
	}
}

func (b *Branch) seedSource(source ShardIdent, visible SourceRef, messages []*InternalMessage) error {
	if _, err := validateSorted(messages, b.destination, false); err != nil {
		return err
	}
	if err := validateSource(messages, source, visible.Seqno); err != nil {
		return err
	}

	key := branchSourceKey{source: source, visible: visible}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	if current := b.sources[key]; current != nil {
		if equalBranchMessages(current.entries, messages) {
			return nil
		}
		return fmt.Errorf("%w: source %d:%016x conflicts at position %d",
			ErrCutStale, source.Workchain, source.Shard, visible.Seqno)
	}
	b.sources[key] = &branchSource{entries: messages}

	return nil
}

// PinSource snapshots one exact committed run into the lease without parsing
// state. ErrCutNotReady and ErrCutStale tell the caller to wait or explicitly
// install the authenticated state view with SeedSourceFromStateRoot.
func (b *Branch) PinSource(source ShardIdent, visible SourceRef) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}

	_, err := b.pinSourceLocked(source, visible)
	return err
}

// SourcePinnable reports whether PinSource would succeed for this exact
// position, without pinning anything. It is the admission form of PinSource's
// own precondition: a run this branch already holds is always pinnable, and
// otherwise the committed state must hold that exact reference.
//
// Collation asks before it commits to a masterchain view. A view whose
// registered neighbour tops this node has not ingested yet would force the
// from-state seed walk at the slot, or be refused outright on a build that may
// not seed, so the pick prefers a view whose whole neighbour set is already
// there and only falls back to one that is not.
func (b *Branch) SourcePinnable(source ShardIdent, visible SourceRef) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return false
	}
	if b.sources[branchSourceKey{source: source, visible: visible}] != nil {
		return true
	}
	b.state.mu.Lock()
	defer b.state.mu.Unlock()
	_, err := b.state.sourceRunAtLocked(source, visible)

	return err == nil
}

// SeedSourceFromStateRoot derives and installs one exact source snapshot with
// the branch's pinned destination router and returns its immutable messages.
// Unlike Internals.SeedsFromStateRoot, it cannot be redirected by a newer
// global split/merge topology.
//
// The pinned router holds the branch's destination alone, so the walk is the
// one narrowed to it: key-prefix subtrees and entries bound elsewhere are
// dropped before they are loaded or decoded. It counts no queue total, for the
// reason given on routedSeedsForDestination.
func (b *Branch) SeedSourceFromStateRoot(
	source ShardIdent,
	visible SourceRef,
	stateRoot *cell.Cell,
) ([]*InternalMessage, error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, ErrClosed
	}
	routing := b.routing
	b.mu.Unlock()

	messages, err := routedSeedsForDestination(stateRoot, source, visible, routing, b.destination)
	if err != nil {
		return nil, err
	}
	if err = b.seedSource(source, visible, messages); err != nil {
		return nil, err
	}

	return messages, nil
}

// DeltaFromBlockRoot derives one candidate's queue delta using the routing
// rule pinned when the branch opened. A concurrent split, merge or rotation
// therefore cannot change the destination projection halfway through a
// session.
func (b *Branch) DeltaFromBlockRoot(
	source ShardIdent,
	ref SourceRef,
	root *cell.Cell,
	startLT uint64,
) (*InternalsDelta, error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, ErrClosed
	}
	routing := b.routing
	b.mu.Unlock()

	routed, err := routedDeltasFromBlockRoot(root, startLT, source, ref, routing)
	if err != nil {
		return nil, err
	}
	if len(routed) != 1 || routed[0].Destination != b.destination {
		return nil, errors.New("msgpool: branch routing snapshot is invalid")
	}

	return routed[0].Delta, nil
}

// AddCandidate appends one immutable candidate node to this session lineage.
// Root candidates pin their committed predecessor queues once; children only
// allocate indexes proportional to their own delta, never to queue length.
func (b *Branch) AddCandidate(request CandidateRequest) error {
	_, err := b.addCandidate(request, false)

	return err
}

// AddOrReusePromotedCandidate is AddCandidate for a block-derived local
// install that may race its predecessor's promotion from candidate to applied
// state. It additionally accepts only the narrow linear Parent=P/Base=P
// representation change, with the same seqno and complete delta. The returned
// ownership tells a surrounding transaction whether it may roll this call back.
func (b *Branch) AddOrReusePromotedCandidate(request CandidateRequest) (CandidateInstall, error) {
	return b.addCandidate(request, true)
}

// ReusePromotedCandidate verifies an already installed candidate without
// materializing a new applied-base snapshot. It accepts the same exact or
// linear Parent=P/Base=P forms as AddOrReusePromotedCandidate and reports
// ErrCandidateNotFound when the caller must prepare the base and install it.
//
// It deliberately does not run the delta prologue AddCandidate runs. This
// installs nothing: it either recognizes the request as content-identical to a
// node already in the branch — which was validated when it was installed, and
// whose equality is decided over the whole delta — or it hands the request
// straight to AddOrReusePromotedCandidate, which validates it there. Doing so here
// as well would build the same index twice on the way to one install.
func (b *Branch) ReusePromotedCandidate(request CandidateRequest) error {
	if request.Delta == nil {
		return errors.New("msgpool: candidate delta is required")
	}
	if request.ID == ([32]byte{}) {
		return errors.New("msgpool: candidate id is zero")
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	existing := b.candidates[request.ID]
	if existing == nil {
		return fmt.Errorf("%w: candidate %x", ErrCandidateNotFound, request.ID[:8])
	}
	if branchCandidateMatches(existing, request) ||
		b.branchCandidateMatchesPromotedBase(existing, request) {
		return nil
	}

	return fmt.Errorf("%w: candidate %x conflicts with its recorded content", ErrCutStale, request.ID[:8])
}

func (b *Branch) addCandidate(
	request CandidateRequest,
	allowPromotedBase bool,
) (CandidateInstall, error) {
	if request.Delta == nil {
		return 0, errors.New("msgpool: candidate delta is required")
	}
	if request.ID == ([32]byte{}) {
		return 0, errors.New("msgpool: candidate id is zero")
	}

	additions, err := validateSorted(request.Delta.Added, b.destination, true)
	if err != nil {
		return 0, err
	}
	if err := validateSource(request.Delta.Added, b.destination, request.Seqno); err != nil {
		return 0, err
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, ErrClosed
	}
	if existing := b.candidates[request.ID]; existing != nil {
		if branchCandidateMatches(existing, request) ||
			(allowPromotedBase && b.branchCandidateMatchesPromotedBase(existing, request)) {
			return CandidateInstallReused, nil
		}
		return 0, fmt.Errorf("%w: candidate %x conflicts with its recorded content", ErrCutStale, request.ID[:8])
	}
	candidate := &branchCandidate{id: request.ID, seqno: request.Seqno}
	if request.Parent == nil {
		if err := validateCandidateBaseTopology(b.destination, request.Base, request.Seqno); err != nil {
			return 0, err
		}
		base, err := b.snapshotBaseLocked(request.Base)
		if err != nil {
			return 0, err
		}
		candidate.base = base
	} else {
		if len(request.Base) != 0 {
			return 0, errors.New("msgpool: continued candidate must not redefine its base")
		}
		parent := b.candidates[*request.Parent]
		if parent == nil {
			return 0, fmt.Errorf("%w: candidate parent %x is unknown", ErrCutStale, request.Parent[:8])
		}
		if request.Seqno != parent.seqno+1 {
			return 0, fmt.Errorf("%w: candidate seqno %d does not follow parent %d",
				ErrCutStale, request.Seqno, parent.seqno)
		}
		candidate.parent = parent
		candidate.base = parent.base
	}

	delta, err := b.indexDeltaLocked(candidate.parent, candidate.base, request.Delta, additions)
	if err != nil {
		return 0, fmt.Errorf("%w: candidate %d delta: %v", ErrCutStale, request.Seqno, err)
	}
	candidate.delta = delta
	b.candidates[candidate.id] = candidate
	if candidate.parent != nil {
		children := b.children[candidate.parent.id]
		if children == nil {
			children = make(map[[32]byte]struct{})
			b.children[candidate.parent.id] = children
		}
		children[candidate.id] = struct{}{}
	}

	return CandidateInstallAdded, nil
}

// HasCandidate reports whether this lineage already holds the candidate node.
// It exists for the speculative first slot, whose acquisition re-derives a
// foreign lineage on every attempt: a node that is already present must be
// skipped rather than re-added, because the fork that installed it first may
// have recorded a different parent shape and AddCandidate would then report a
// conflict for content that is in fact the same block.
func (b *Branch) HasCandidate(id [32]byte) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.candidates[id] != nil
}

// Cut merges a branch tip with exact committed neighbor snapshots. Every
// cursor walks immutable pointer slices lazily, so Limit bounds ordinary work
// without materializing the whole candidate queue.
func (b *Branch) Cut(request CutRequest) (*Cut, error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, ErrClosed
	}

	cursors := make([]*branchCursor, 0, len(request.Sources)+1)
	replaced := map[ShardIdent]struct{}{}
	if request.CandidateTip != nil {
		tip := b.candidates[*request.CandidateTip]
		if tip == nil {
			b.mu.Unlock()
			return nil, fmt.Errorf("%w: unknown candidate %x", ErrCutStale, request.CandidateTip[:8])
		}
		for _, source := range request.CandidateSources {
			replaced[source] = struct{}{}
		}
		for _, source := range tip.base.sources {
			_, admitted := request.Sources[source.Source]
			for index := 0; !admitted && index < len(request.CandidateSources); index++ {
				admitted = request.CandidateSources[index] == source.Source
			}
			if !admitted {
				b.mu.Unlock()
				return nil, fmt.Errorf("%w: candidate base source %d:%016x is not admitted by the collation topology",
					ErrCutStale, source.Source.Workchain, source.Source.Shard)
			}
			replaced[source.Source] = struct{}{}
		}
		cursors = lineageCursors(tip, cursors)
	}
	for source, selection := range request.Sources {
		if _, skip := replaced[source]; skip {
			continue
		}
		view, err := b.pinSourceLocked(source, selection.Visible)
		if err != nil {
			b.mu.Unlock()
			return nil, err
		}
		entries := view.entries
		if selection.CurrentIn != nil {
			entries = make([]*InternalMessage, 0, len(view.entries))
			for _, message := range view.entries {
				if selection.CurrentIn.ContainsPrefix(message.Current) {
					entries = append(entries, message)
				}
			}
		}
		cursors = append(cursors, &branchCursor{entries: entries})
	}
	b.mu.Unlock()

	limit := request.Limit
	if limit <= 0 {
		limit = int(^uint(0) >> 1)
	}

	return mergeBranchCursors(cursors, limit), nil
}

// Retain keeps tip, its ancestors and every descendant built on tip. nil clears
// all speculative and pinned source state. It is the window-transition
// ownership boundary: forks which diverged before the selected tip are stale,
// while descendants of that exact tip may still belong to live pipelined
// builds.
func (b *Branch) Retain(tip *[32]byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	if tip == nil {
		clear(b.candidates)
		clear(b.children)
		clear(b.sources)
		return nil
	}
	candidate := b.candidates[*tip]
	if candidate == nil {
		return fmt.Errorf("%w: unknown candidate %x", ErrCutStale, tip[:8])
	}
	keep := make(map[[32]byte]struct{})
	for at := candidate; at != nil; at = at.parent {
		keep[at.id] = struct{}{}
	}
	pending := [][32]byte{candidate.id}
	for len(pending) > 0 {
		last := len(pending) - 1
		id := pending[last]
		pending = pending[:last]
		for child := range b.children[id] {
			if _, retained := keep[child]; retained {
				continue
			}
			keep[child] = struct{}{}
			pending = append(pending, child)
		}
	}
	for id := range b.candidates {
		if _, retained := keep[id]; !retained {
			delete(b.candidates, id)
		}
	}
	clear(b.children)
	for _, current := range b.candidates {
		if current.parent == nil {
			continue
		}
		children := b.children[current.parent.id]
		if children == nil {
			children = make(map[[32]byte]struct{})
			b.children[current.parent.id] = children
		}
		children[current.id] = struct{}{}
	}
	keepSources := make(map[branchSourceKey]struct{}, len(candidate.base.sources))
	for _, source := range candidate.base.sources {
		keepSources[branchSourceKey{source: source.Source, visible: source.Visible}] = struct{}{}
	}
	for key := range b.sources {
		if _, retained := keepSources[key]; !retained {
			delete(b.sources, key)
		}
	}

	return nil
}

// RebaseCommitted re-roots tip's lineage at its newest strict ancestor whose
// exact position the destination has already applied: that ancestor's child
// becomes a root based on the ancestor's queue, and the ancestor and everything
// below it are forgotten. Retain keeps every ancestor, so a session whose
// windows keep opening on its own candidates would otherwise hold its whole
// history and walk it on every lookup.
//
// The new base is materialized from the lineage itself rather than pinned from
// the applied run, so every retained tip still cuts the same message pointers in
// the same order. tip always stays a node, because a pipelined successor may
// still install on it by Parent. Retained nodes are replaced rather than edited:
// a Cut in progress walks the old ones without the lock.
func (b *Branch) RebaseCommitted(tip [32]byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	candidate := b.candidates[tip]
	if candidate == nil {
		return fmt.Errorf("%w: unknown candidate %x", ErrCutStale, tip[:8])
	}

	// Only whether the position was applied matters, not whether a cut could
	// still be reconstructed there, so the walk asks the run's history directly
	// instead of sourceRunAtLocked, which would count a stale cut for every
	// ancestor behind the floor.
	b.state.mu.Lock()
	run := b.state.runs[b.destination]
	if run == nil {
		b.state.mu.Unlock()
		return nil
	}
	child, committed := candidate, candidate.parent
	for committed != nil && !run.hasRef(SourceRef{Seqno: committed.seqno, RootHash: committed.id}) {
		child, committed = committed, committed.parent
	}
	b.state.mu.Unlock()
	if committed == nil {
		return nil
	}

	base, err := newBranchBase(
		[]CandidateSource{{
			Source:  b.destination,
			Visible: SourceRef{Seqno: committed.seqno, RootHash: committed.id},
		}},
		mergeBranchCursors(lineageCursors(committed, nil), int(^uint(0)>>1)).Messages,
	)
	if err != nil {
		return err
	}

	root := &branchCandidate{id: child.id, seqno: child.seqno, base: base, delta: child.delta}
	b.candidates[root.id] = root
	pending := []*branchCandidate{root}
	for len(pending) > 0 {
		last := len(pending) - 1
		parent := pending[last]
		pending = pending[:last]
		for id := range b.children[parent.id] {
			current := b.candidates[id]
			copied := &branchCandidate{id: id, seqno: current.seqno, parent: parent, base: base, delta: current.delta}
			b.candidates[id] = copied
			pending = append(pending, copied)
		}
	}
	for at := committed; at != nil; at = at.parent {
		delete(b.candidates, at.id)
		delete(b.children, at.id)
	}
	for _, source := range child.base.sources {
		delete(b.sources, branchSourceKey{source: source.Source, visible: source.Visible})
	}

	return nil
}

// DropCandidate removes id and its descendants. Missing ids are idempotent.
func (b *Branch) DropCandidate(id [32]byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.dropTreeLocked(id)
}

// Close releases every pointer snapshot held by the lease. It is idempotent
// and deliberately independent of the current topology.
func (b *Branch) Close() {
	b.mu.Lock()
	b.closed = true
	b.sources = nil
	b.candidates = nil
	b.children = nil
	b.routing = nil
	b.state = nil
	b.mu.Unlock()
}

func (b *Branch) snapshotBaseLocked(sources []CandidateSource) (*branchBase, error) {
	streams := make([][]*InternalMessage, len(sources))
	for index, source := range sources {
		view, err := b.pinSourceLocked(source.Source, source.Visible)
		if err != nil {
			return nil, err
		}
		streams[index] = view.entries
	}
	entries := streams[0]
	if len(streams) == 2 {
		entries = mergeBranchEntries(streams[0], streams[1])
	}

	return newBranchBase(append([]CandidateSource(nil), sources...), entries)
}

func newBranchBase(sources []CandidateSource, entries []*InternalMessage) (*branchBase, error) {
	base := &branchBase{
		sources: sources,
		index:   newMessageIndex(entries, true),
	}
	for i := range entries {
		if !base.index.insert(i) {
			return nil, fmt.Errorf("%w: candidate base contains duplicate queue identity", ErrCutStale)
		}
	}

	return base, nil
}

func (b *Branch) pinSourceLocked(source ShardIdent, visible SourceRef) (*branchSource, error) {
	key := branchSourceKey{source: source, visible: visible}
	if view := b.sources[key]; view != nil {
		return view, nil
	}
	b.state.mu.Lock()
	run, err := b.state.sourceRunAtLocked(source, visible)
	if err != nil {
		b.state.mu.Unlock()
		return nil, err
	}
	entries := make([]*InternalMessage, 0, run.live())
	for index := range run.entries {
		if run.entries[index].visibleAt(visible.Seqno) {
			entries = append(entries, run.entries[index].msg)
		}
	}
	b.state.mu.Unlock()
	view := &branchSource{entries: entries}
	b.sources[key] = view

	return view, nil
}

func (b *Branch) indexDeltaLocked(
	parent *branchCandidate,
	base *branchBase,
	delta *InternalsDelta,
	additions messageIndex,
) (branchDelta, error) {
	indexed := branchDelta{
		raw:        delta,
		insertions: additions,
		removals:   newMessageIndex(make([]*InternalMessage, len(delta.RemovedKeys)+len(delta.RemovedEnvHashes)), true),
	}
	for i, key := range delta.RemovedKeys {
		message := b.lookupKey(parent, base, key)
		indexed.removals.entries[i] = message
		if message == nil || !indexed.removals.insert(i) {
			return branchDelta{}, errors.New("removal of an absent queue key")
		}
	}
	for i, env := range delta.RemovedEnvHashes {
		message := b.lookupEnv(parent, base, env)
		pos := i + len(delta.RemovedKeys)
		indexed.removals.entries[pos] = message
		if message == nil || !indexed.removals.insert(pos) {
			return branchDelta{}, errors.New("removal of an absent envelope")
		}
	}
	for _, message := range delta.Added {
		order := orderKey(message)
		if current := b.lookupKey(parent, base, message.Key); current != nil && !indexed.removals.contains(current) {
			return branchDelta{}, errors.New("addition repeats a live queue key")
		}
		if current := b.lookupEnv(parent, base, message.EnvHash); current != nil && !indexed.removals.contains(current) {
			return branchDelta{}, errors.New("addition repeats a live envelope")
		}
		if current := b.lookupOrder(parent, base, order); current != nil && !indexed.removals.contains(current) {
			return branchDelta{}, errors.New("addition repeats a live canonical order key")
		}
	}

	return indexed, nil
}

func (b *Branch) lookupKey(tip *branchCandidate, base *branchBase, key QueueKey) *InternalMessage {
	h := keyHash(&key)
	for at := tip; at != nil; at = at.parent {
		if message := at.delta.insertions.key(&key, h, 0); message != nil {
			return message
		}
		if at.delta.removals.key(&key, h, 0) != nil {
			return nil
		}
	}
	return base.index.key(&key, h, 0)
}

func (b *Branch) lookupEnv(tip *branchCandidate, base *branchBase, hash [32]byte) *InternalMessage {
	h := envHash(&hash)
	for at := tip; at != nil; at = at.parent {
		if message := at.delta.insertions.env(&hash, h, 0); message != nil {
			return message
		}
		if at.delta.removals.env(&hash, h, 0) != nil {
			return nil
		}
	}
	return base.index.env(&hash, h, 0)
}

func (b *Branch) lookupOrder(tip *branchCandidate, base *branchBase, key branchOrderKey) *InternalMessage {
	h := orderHash(&key)
	for at := tip; at != nil; at = at.parent {
		if message := at.delta.insertions.order(&key, h, 0); message != nil {
			return message
		}
		if at.delta.removals.order(&key, h, 0) != nil {
			return nil
		}
	}
	return base.index.order(&key, h, 0)
}

func (b *Branch) dropTreeLocked(root [32]byte) {
	pending := [][32]byte{root}
	for len(pending) > 0 {
		last := len(pending) - 1
		id := pending[last]
		pending = pending[:last]
		candidate := b.candidates[id]
		if candidate == nil {
			continue
		}
		for child := range b.children[id] {
			pending = append(pending, child)
		}
		delete(b.children, id)
		delete(b.candidates, id)
		if candidate.parent != nil {
			delete(b.children[candidate.parent.id], id)
		}
	}
}

func branchCandidateMatches(candidate *branchCandidate, request CandidateRequest) bool {
	if candidate.seqno != request.Seqno || (candidate.parent != nil) != (request.Parent != nil) {
		return false
	}
	if candidate.parent != nil && candidate.parent.id != *request.Parent {
		return false
	}
	if candidate.parent == nil {
		if len(candidate.base.sources) != len(request.Base) {
			return false
		}
		for index := range request.Base {
			if candidate.base.sources[index] != request.Base[index] {
				return false
			}
		}
	}
	return equalInternalsDelta(candidate.delta.raw, request.Delta)
}

func (b *Branch) branchCandidateMatchesPromotedBase(
	candidate *branchCandidate,
	request CandidateRequest,
) bool {
	if candidate.seqno != request.Seqno || !equalInternalsDelta(candidate.delta.raw, request.Delta) {
		return false
	}
	if candidate.parent != nil && request.Parent == nil {
		return len(request.Base) == 1 && candidateSourceNamesParent(request.Base[0], b.destination, SourceRef{
			Seqno:    candidate.parent.seqno,
			RootHash: candidate.parent.id,
		})
	}
	if candidate.parent == nil && request.Parent != nil && len(request.Base) == 0 {
		// The parent need not be a node any more: RebaseCommitted forgets a
		// committed parent once its child is based on it. The matching seqno
		// already places the parent one position below the candidate.
		return len(candidate.base.sources) == 1 &&
			candidateSourceNamesParent(candidate.base.sources[0], b.destination, SourceRef{
				Seqno:    request.Seqno - 1,
				RootHash: *request.Parent,
			})
	}

	return false
}

func candidateSourceNamesParent(source CandidateSource, destination ShardIdent, parent SourceRef) bool {
	return source.Source == destination && source.Visible == parent
}

// lineageCursors appends the cursors of tip's candidate queue: its base and
// every non-empty delta addition, each filtered to what is still live at tip.
func lineageCursors(tip *branchCandidate, cursors []*branchCursor) []*branchCursor {
	gone, lastRemovedLT := lineageRemovals(tip)
	cursors = append(cursors, &branchCursor{entries: tip.base.index.entries, gone: gone, lastRemovedLT: lastRemovedLT})
	for at := tip; at != nil; at = at.parent {
		if len(at.delta.insertions.entries) == 0 {
			continue
		}
		cursors = append(cursors, &branchCursor{entries: at.delta.insertions.entries, gone: gone, lastRemovedLT: lastRemovedLT})
	}

	return cursors
}

// lineageRemovals decides once per call what lookupOrder at tip decides per message,
// so a cursor pays one pointer probe instead of a walk of the lineage. Every
// removal resolved to the very message holding its identity, and a new holder
// of that identity can only appear after it, so a message is live exactly when
// its last event from root to tip is not a removal. Within one delta a removal
// precedes an addition, as lookupOrder's precedence has it. A lineage without
// removals keeps everything and needs no check at all.
func lineageRemovals(tip *branchCandidate) (map[*InternalMessage]struct{}, uint64) {
	depth, removed := 0, 0
	for at := tip; at != nil; at = at.parent {
		depth++
		removed += len(at.delta.removals.entries)
	}
	if removed == 0 {
		return nil, 0
	}

	lineage := make([]*branchCandidate, 0, depth)
	for at := tip; at != nil; at = at.parent {
		lineage = append(lineage, at)
	}
	var last uint64
	gone := make(map[*InternalMessage]struct{}, removed)
	for index := len(lineage) - 1; index >= 0; index-- {
		for _, message := range lineage[index].delta.removals.entries {
			last = max(last, message.EnqueuedLT)
			gone[message] = struct{}{}
		}
		for _, message := range lineage[index].delta.insertions.entries {
			delete(gone, message)
		}
	}

	return gone, last
}

// mergeBranchCursors drains cursors in canonical order until limit messages are
// taken. A positive limit keeps the merge heap as the cut's immutable
// continuation instead of materializing the rest of the queue up front.
func mergeBranchCursors(cursors []*branchCursor, limit int) *Cut {
	ready := cursors[:0]

	// All filtered cursors share the tip's removal set. Subtract it
	// only once. Unrelated pinned sources have no filter.
	total, removed := 0, 0
	for _, cursor := range cursors {
		total += len(cursor.entries)
		removed = max(removed, len(cursor.gone))
		if cursor.advance() {
			ready = append(ready, cursor)
		}
	}
	pager := &branchCutPager{merge: branchCursorHeap(ready)}
	heap.Init(&pager.merge)
	if limit <= 0 {
		limit = int(^uint(0) >> 1)
	}

	messages := make([]*InternalMessage, 0, min(limit, total-removed))
	messages, more := pager.next(messages, limit)
	result := &Cut{Messages: messages, More: more}
	if more {
		result.pager = pager
	}

	return result
}

// branchCutPager owns a merge already positioned after the preceding page.
// Its cursors point only at immutable branch snapshots, so Retain, rebase and
// feed advancement cannot change a later page of an in-flight cut.
type branchCutPager struct {
	merge branchCursorHeap
}

func (p *branchCutPager) next(messages []*InternalMessage, limit int) ([]*InternalMessage, bool) {
	// Append into the cut's own slice. A page must never expose an
	// underlying snapshot, even when a single source can be copied in bulk.
	// Strictly interleaved streams rarely have a run to copy. After
	// a failed probe, let the ordinary merge take the next few items.
	singles := 0
	for len(p.merge) > 0 && limit > 0 {
		top := p.merge[0]
		n := 1
		if top.gone == nil && (len(p.merge) == 1 || singles == 0) {
			n = p.merge.frontRun(limit)
			if n == 1 {
				singles = 8
			}
		}

		if n == 1 {
			messages = append(messages, top.current)
			singles = max(0, singles-1)
		} else {
			start := top.index - 1
			top.index = start + n
			messages = append(messages, top.entries[start:top.index]...)
		}
		limit -= n

		if top.advance() {
			p.merge.fixRoot()
		} else {
			heap.Pop(&p.merge)
		}
	}

	return messages, p.merge.Len() > 0
}

func orderKey(message *InternalMessage) branchOrderKey {
	return branchOrderKey{lt: message.EnqueuedLT, hash: message.Key.MsgHash()}
}

func mergeBranchEntries(left, right []*InternalMessage) []*InternalMessage {
	merged := make([]*InternalMessage, 0, len(left)+len(right))
	for len(left) > 0 && len(right) > 0 {
		if CompareLtHash(left[0], right[0]) <= 0 {
			merged = append(merged, left[0])
			left = left[1:]
		} else {
			merged = append(merged, right[0])
			right = right[1:]
		}
	}
	merged = append(merged, left...)
	merged = append(merged, right...)
	return merged
}

func equalBranchMessages(left, right []*InternalMessage) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		a, b := left[index], right[index]
		if a.Key != b.Key || a.EnqueuedLT != b.EnqueuedLT || a.QueueLT != b.QueueLT ||
			a.EnvHash != b.EnvHash || a.Source != b.Source || a.SourceSeqno != b.SourceSeqno ||
			a.EnvelopeCell.HashKey() != b.EnvelopeCell.HashKey() || a.Root.HashKey() != b.Root.HashKey() {
			return false
		}
	}
	return true
}

type branchCursor struct {
	entries       []*InternalMessage
	gone          map[*InternalMessage]struct{}
	lastRemovedLT uint64
	index         int
	current       *InternalMessage
}

func (c *branchCursor) advance() bool {
	for c.index < len(c.entries) {
		message := c.entries[c.index]
		c.index++
		if c.gone != nil {
			// Every cursor is in ascending (lt,hash) order. Once it
			// passes the final removal, its tail is an unfiltered run.
			if message.EnqueuedLT > c.lastRemovedLT {
				c.gone = nil
			} else if _, removed := c.gone[message]; removed {
				continue
			}
		}
		c.current = message
		return true
	}
	c.current = nil
	return false
}

type branchCursorHeap []*branchCursor

func (h branchCursorHeap) Len() int           { return len(h) }
func (h branchCursorHeap) Less(i, j int) bool { return CompareLtHash(h[i].current, h[j].current) < 0 }
func (h branchCursorHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *branchCursorHeap) Push(value any)    { *h = append(*h, value.(*branchCursor)) }
func (h *branchCursorHeap) Pop() any {
	old := *h
	last := len(old) - 1
	value := old[last]
	old[last] = nil
	*h = old[:last]
	return value
}

// The second smallest cursor is a child of the heap root. Copy only
// entries strictly before it, so the heap alone decides between equal ones.
// Avoid a binary search for short or interleaved runs.
func (h branchCursorHeap) frontRun(limit int) int {
	top := h[0]
	start := top.index - 1
	n := min(limit, len(top.entries)-start)
	if len(h) == 1 {
		return n
	}
	if n < 8 {
		return 1
	}

	next := h[1].current
	if len(h) > 2 && h.Less(2, 1) {
		next = h[2].current
	}
	batch := top.entries[start : start+n]
	if CompareLtHash(batch[7], next) >= 0 {
		return 1
	}
	if CompareLtHash(batch[n-1], next) < 0 {
		return n
	}

	tail, _ := slices.BinarySearchFunc(batch[8:], next, CompareLtHash)
	return 8 + tail
}

// Only the root advanced. It cannot move up. Move each smaller child
// into the hole, then place the advanced cursor once, preserving the
// left child's precedence on ties just like container/heap.
func (h branchCursorHeap) fixRoot() {
	if len(h) < 2 {
		return
	}

	root := h[0]
	i := 0
	for i < len(h)/2 {
		child := i*2 + 1
		if child+1 < len(h) && h.Less(child+1, child) {
			child++
		}
		if CompareLtHash(h[child].current, root.current) >= 0 {
			break
		}
		h[i] = h[child]
		i = child
	}
	h[i] = root
}
