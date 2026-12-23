package liteserver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/xssnick/gton/service/blockproof"
	"github.com/xssnick/gton/service/storage"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// testCompactStateUpdates makes the shared test block builders emit compact
// state updates instead of MERKLE_UPDATE cells, and assertStateUpdateProofRef
// expect them. The compact-format tests of this file set it and reset it with
// a defer. It is package state read by builders every other test shares, so
// no test of package liteserver may call t.Parallel while it exists.
var testCompactStateUpdates bool

// testCompactMerkleUpdateCell is a compact update header over a whole new
// state. Its old_compact is a placeholder: the handlers read the header and
// never apply the update.
func testCompactMerkleUpdateCell(t *testing.T, oldRoot *cell.Cell, newRoot *cell.Cell) *cell.Cell {
	t.Helper()

	right, err := cell.CreateMerkleProof(newRoot)
	if err != nil {
		t.Fatalf("build compact update right side: %v", err)
	}

	return cell.BeginCell().
		MustStoreUInt(4, 8).
		MustStoreSlice(oldRoot.Hash(0), 256).
		MustStoreSlice(newRoot.Hash(0), 256).
		MustStoreUInt(uint64(oldRoot.Depth(0)), 16).
		MustStoreUInt(uint64(newRoot.Depth(0)), 16).
		MustStoreRef(cell.BeginCell().MustStoreUInt(0, 2).EndCell()).
		MustStoreRef(right).
		EndCell()
}

// assertStateUpdateProofRef checks that a block proof body keeps what a
// verifier needs to read the new state hash from the state update.
func assertStateUpdateProofRef(t *testing.T, body *cell.Cell) {
	t.Helper()

	if !testCompactStateUpdates {
		assertRefType(t, body, 2, cell.MerkleUpdateCellType)
	} else {
		assertRefType(t, body, 2, cell.OrdinaryCellType)

		update, err := body.PeekRef(2)
		if err != nil {
			t.Fatalf("peek state update: %v", err)
		}
		assertRefType(t, update, 1, cell.MerkleProofCellType)

		right, err := update.PeekRef(1)
		if err != nil {
			t.Fatalf("peek state update right child: %v", err)
		}
		assertRefType(t, right, 0, cell.PrunedCellType)
	}

	update, err := body.Virtualize(0).PeekRef(2)
	if err != nil {
		t.Fatalf("peek virtualized state update: %v", err)
	}
	header, err := cell.UnpackMerkleUpdateHeader(update)
	if err != nil {
		t.Fatalf("unpack state update header from proof: %v", err)
	}
	if header.Compact != testCompactStateUpdates {
		t.Fatalf("state update compact = %v, want %v", header.Compact, testCompactStateUpdates)
	}
}

// TestHandlersServeCompactStateUpdateBlocks reruns the handler tests whose
// blocks come from the shared builders, with compact state updates.
func TestHandlersServeCompactStateUpdateBlocks(t *testing.T) {
	testCompactStateUpdates = true
	defer func() { testCompactStateUpdates = false }()

	for _, tc := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"AccountStateReturnsAccountCellAndProofRoots", TestAccountStateReturnsAccountCellAndProofRoots},
		{"AccountStateUsesLocalShardAliasWithSameHash", TestAccountStateUsesLocalShardAliasWithSameHash},
		{"AccountStateWithLiveStoreCachesBlockFragments", TestAccountStateWithLiveStoreCachesBlockFragments},
		{"AccountStateWithMasterReferenceResolvesBasechainShard", TestAccountStateWithMasterReferenceResolvesBasechainShard},
		{"BlockFragmentsSkipsBlockMetaOnSuccessfulLoad", TestBlockFragmentsSkipsBlockMetaOnSuccessfulLoad},
		{"BlockHeaderProofBOCVirtualizesNonZeroLevelSourceRoot", TestBlockHeaderProofBOCVirtualizesNonZeroLevelSourceRoot},
		{"ExternalMessageLimitsFromBaseConfigUsesPreloadedSizeLimits", TestExternalMessageLimitsFromBaseConfigUsesPreloadedSizeLimits},
		{"GetBlockProofBackToKeyThenForwardIncludesSignatures", TestGetBlockProofBackToKeyThenForwardIncludesSignatures},
		{"GetBlockProofForwardDestProofUsesVirtualizedStoredProofRoot", TestGetBlockProofForwardDestProofUsesVirtualizedStoredProofRoot},
		{"GetBlockProofForwardFromMissingZeroStateUsesCppError", TestGetBlockProofForwardFromMissingZeroStateUsesCppError},
		{"GetBlockProofForwardIncludesSignaturesFromFullProof", TestGetBlockProofForwardIncludesSignaturesFromFullProof},
		{"GetBlockProofForwardRejectsMissingEmbeddedSignatures", TestGetBlockProofForwardRejectsMissingEmbeddedSignatures},
		{"GetBlockProofModeTargets", TestGetBlockProofModeTargets},
		{"GetShardBlockProofBuildsMasterToShardLink", TestGetShardBlockProofBuildsMasterToShardLink},
		{"GetShardBlockProofResolvesSeqOnlyMasterRef", TestGetShardBlockProofResolvesSeqOnlyMasterRef},
		{"HandleBlockOutMsgQueueSize", TestHandleBlockOutMsgQueueSize},
		{"HandleConfigParamsModeIncludesCapabilitiesParam", TestHandleConfigParamsModeIncludesCapabilitiesParam},
		{"HandleConfigParamsNeedPrevBlocksAddsCapabilitiesAndProof", TestHandleConfigParamsNeedPrevBlocksAddsCapabilitiesAndProof},
		{"HandleConfigParamsNeedPrevBlocksSkipsCurrentHundredBlock", TestHandleConfigParamsNeedPrevBlocksSkipsCurrentHundredBlock},
		{"HandleConfigParamsReturnsTwoProofRoots", TestHandleConfigParamsReturnsTwoProofRoots},
		{"HandleConfigParamsStateInfoFlagsIncludeRequestedStateRoots", TestHandleConfigParamsStateInfoFlagsIncludeRequestedStateRoots},
		{"HandleConfigParamsStateInfoFlagsNeedConfigInfoPath", TestHandleConfigParamsStateInfoFlagsNeedConfigInfoPath},
		{"HandleDispatchQueueInfoEmptyQueue", TestHandleDispatchQueueInfoEmptyQueue},
		{"HandleDispatchQueueMessagesEmptyQueueWithBOC", TestHandleDispatchQueueMessagesEmptyQueueWithBOC},
		{"HandleGetLibrariesSortsDedupsAndLimits", TestHandleGetLibrariesSortsDedupsAndLimits},
		{"HandleGetLibrariesWithProofModeTwoOmitsLibraryData", TestHandleGetLibrariesWithProofModeTwoOmitsLibraryData},
		{"HandleGetShardInfoReturnsDescriptorFromMasterState", TestHandleGetShardInfoReturnsDescriptorFromMasterState},
		{"HandleGetStateReturnsSerializedState", TestHandleGetStateReturnsSerializedState},
		{"HandleOutMsgQueueSizesUsesCurrentMasterAndShardStates", TestHandleOutMsgQueueSizesUsesCurrentMasterAndShardStates},
		{"HandleSendMessageForwardsExternalBOC", TestHandleSendMessageForwardsExternalBOC},
		{"HandleSendMessageRejectsUnacceptedExternalMessage", TestHandleSendMessageRejectsUnacceptedExternalMessage},
		{"HandleSendMessageWithLiveStoreCachesBlockFragments", TestHandleSendMessageWithLiveStoreCachesBlockFragments},
		{"HandleStateZeroStateDoesNotFallbackToBlockState", TestHandleStateZeroStateDoesNotFallbackToBlockState},
		{"LiveBlockFragmentsCachesAccountProofAndStates", TestLiveBlockFragmentsCachesAccountProofAndStates},
		{"LiveStoreBlockDataDeduplicatesColdMiss", TestLiveStoreBlockDataDeduplicatesColdMiss},
		{"LiveStoreBlockRootAcceptsTrustedStoredRootWithMode31BOC", TestLiveStoreBlockRootAcceptsTrustedStoredRootWithMode31BOC},
		{"LiveStoreCurrentAccountBlocksUsesStoredCurrentInit", TestLiveStoreCurrentAccountBlocksUsesStoredCurrentInit},
		{"LiveStoreCurrentMasterchainInfoRefreshesLiveMetaUTime", TestLiveStoreCurrentMasterchainInfoRefreshesLiveMetaUTime},
		{"LiveStoreCurrentMasterchainInfoUsesLiveMetaUTime", TestLiveStoreCurrentMasterchainInfoUsesLiveMetaUTime},
		{"LiveStoreCurrentMasterchainInfoUsesStoredCurrentInit", TestLiveStoreCurrentMasterchainInfoUsesStoredCurrentInit},
		{"LiveStoreCurrentShardMetaUsesInclusionMasterRef", TestLiveStoreCurrentShardMetaUsesInclusionMasterRef},
		{"LiveStoreDoesNotReadFutureMasterBlockFromBacking", TestLiveStoreDoesNotReadFutureMasterBlockFromBacking},
		{"LiveStoreDoesNotTrimUnflushedLiveState", TestLiveStoreDoesNotTrimUnflushedLiveState},
		{"LiveStoreKeepsRecentStateCellsUntilBlockTrimmed", TestLiveStoreKeepsRecentStateCellsUntilBlockTrimmed},
		{"LiveStoreLookupLTAndUnixTimeUseLiveMetaBeforeStorage", TestLiveStoreLookupLTAndUnixTimeUseLiveMetaBeforeStorage},
		{"LiveStorePublishedArtifactsAreAuthoritative", TestLiveStorePublishedArtifactsAreAuthoritative},
		{"LiveStoreStateMethodsUseCurrentStateBeforeStorage", TestLiveStoreStateMethodsUseCurrentStateBeforeStorage},
		{"LiveStoreStoredCurrentInitRequiresReadableBlocks", TestLiveStoreStoredCurrentInitRequiresReadableBlocks},
		{"LiveStoreTrimsCheckpointFlushedHistoricalState", TestLiveStoreTrimsCheckpointFlushedHistoricalState},
		{"LiveStoreWaitUsesStoredCurrentInit", TestLiveStoreWaitUsesStoredCurrentInit},
		{"LoadStateRootUsesStateHashFromMeta", TestLoadStateRootUsesStateHashFromMeta},
		{"LoadStateRootWithBlockRootRejectsMetaMismatch", TestLoadStateRootWithBlockRootRejectsMetaMismatch},
		{"LookupBlockBySeqnoReturnsBlockHeader", TestLookupBlockBySeqnoReturnsBlockHeader},
		{"LookupBlockWithProofBuildsShardLinks", TestLookupBlockWithProofBuildsShardLinks},
		{"LookupBlockWithProofIncludesMasterStateHeader", TestLookupBlockWithProofIncludesMasterStateHeader},
		{"LookupBlockWithProofIncludesPrevHeaderForLTLookup", TestLookupBlockWithProofIncludesPrevHeaderForLTLookup},
		{"RunSmcMethodExecutesAccountLibraryReferenceCodeWithoutProof", TestRunSmcMethodExecutesAccountLibraryReferenceCodeWithoutProof},
		{"RunSmcMethodExecutesGetMethodAndReturnsProofs", TestRunSmcMethodExecutesGetMethodAndReturnsProofs},
		{"RunSmcMethodExecutesLibraryReferenceCode", TestRunSmcMethodExecutesLibraryReferenceCode},
		{"RunSmcMethodReturnsContractNotInitializedForMissingAccount", TestRunSmcMethodReturnsContractNotInitializedForMissingAccount},
		{"RunSmcMethodWithLiveStoreCachesBlockFragments", TestRunSmcMethodWithLiveStoreCachesBlockFragments},
		{"StoredMasterProofAcceptsStoredMasterLinkWithSignatures", TestStoredMasterProofAcceptsStoredMasterLinkWithSignatures},
		{"StoredMasterProofExportsKeyBlockLinkFromFullProof", TestStoredMasterProofExportsKeyBlockLinkFromFullProof},
		{"StoredMasterProofUsesStoredLinkWhenFullProofIsAbsent", TestStoredMasterProofUsesStoredLinkWhenFullProofIsAbsent},
		{"WaitMasterchainSeqnoPrefixWaitsForReadableLiveCurrent", TestWaitMasterchainSeqnoPrefixWaitsForReadableLiveCurrent},
	} {
		t.Run(tc.name, tc.run)
	}
}

func testEachStateUpdateFormat(t *testing.T, run func(t *testing.T)) {
	for _, format := range []struct {
		name    string
		compact bool
	}{{"classic", false}, {"compact", true}} {
		t.Run(format.name, func(t *testing.T) {
			testCompactStateUpdates = format.compact
			defer func() { testCompactStateUpdates = false }()

			run(t)
		})
	}
}

func TestGetBlockHeaderModeOneKeepsStateUpdateHeader(t *testing.T) {
	testEachStateUpdateFormat(t, func(t *testing.T) {
		stateRoot := cell.BeginCell().MustStoreUInt(0xbb, 8).MustStoreRef(cell.BeginCell().MustStoreUInt(1, 8).EndCell()).EndCell()
		id, root := testBlockForState(t, masterchainID, masterchainShard, 7, stateRoot)
		data := testBlockBOC(root)
		srv := testServer(&fakeStore{
			blocks: map[storage.BlockRootHash][]byte{storage.BlockKey(id): data},
		})

		resp := srv.handleQuery(context.Background(), ton.GetBlockHeader{ID: blockproof.CloneBlockID(id), Mode: 1})
		header, ok := resp.(ton.BlockHeader)
		if !ok {
			t.Fatalf("response type = %T, want ton.BlockHeader: %+v", resp, resp)
		}
		body := mustUnwrapProof(t, header.HeaderProof, id.RootHash)
		assertStateUpdateProofRef(t, body)

		update, err := body.Virtualize(0).PeekRef(2)
		if err != nil {
			t.Fatal(err)
		}
		updateHeader, err := cell.UnpackMerkleUpdateHeader(update)
		if err != nil {
			t.Fatal(err)
		}
		if err = updateHeader.CheckNewRoot(stateRoot); err != nil {
			t.Fatalf("state hash from header proof: %v", err)
		}

		resp = srv.handleQuery(context.Background(), ton.GetBlockHeader{ID: blockproof.CloneBlockID(id), Mode: 0})
		header, ok = resp.(ton.BlockHeader)
		if !ok {
			t.Fatalf("response type = %T, want ton.BlockHeader: %+v", resp, resp)
		}
		assertRefType(t, mustUnwrapProof(t, header.HeaderProof, id.RootHash), 2, cell.PrunedCellType)

		resp = srv.handleQuery(context.Background(), ton.GetBlockData{ID: blockproof.CloneBlockID(id)})
		block, ok := resp.(ton.BlockData)
		if !ok {
			t.Fatalf("response type = %T, want ton.BlockData: %+v", resp, resp)
		}
		if string(block.Payload) != string(data) {
			t.Fatal("getBlock does not return the stored bytes")
		}
	})
}

// testBackwardLinkFixture is a masterchain block 7 whose state lists block 6,
// with the proof link of block 7 stored the way the node stores it.
type testBackwardLinkFixture struct {
	from      ton.BlockIDExt
	fromRoot  *cell.Cell
	fromState *cell.Cell
	to        ton.BlockIDExt
	store     *fakeStore
}

func newTestBackwardLinkFixture(t *testing.T, proofRoot func(id ton.BlockIDExt, root *cell.Cell) *cell.Cell) testBackwardLinkFixture {
	t.Helper()

	toState := testMasterStateWithOldBlocks(t, ton.BlockIDExt{Workchain: masterchainID, Shard: masterchainShard, SeqNo: 6}, nil)
	to, toRoot := testMasterBlockForStateWithPrevKey(t, 6, 0, false, toState, nil)

	fromState := testMasterStateWithOldBlocks(t, ton.BlockIDExt{Workchain: masterchainID, Shard: masterchainShard, SeqNo: 7},
		[]testOldMasterBlock{{id: to, isKey: false, endLT: 700}})
	custom := testMcBlockExtraWithConfig(t, map[int32]*cell.Cell{
		int32(tlb.ConfigParamCatchainConfig):    cell.BeginCell().EndCell(),
		int32(tlb.ConfigParamCurrentValidators): cell.BeginCell().EndCell(),
	})
	from, fromRoot := testMasterBlockForStateWithPrevKey(t, 7, 0, false, fromState, custom)

	return testBackwardLinkFixture{
		from:      from,
		fromRoot:  fromRoot,
		fromState: fromState,
		to:        to,
		store: &fakeStore{
			blocks: map[storage.BlockRootHash][]byte{
				storage.BlockKey(to): testBlockBOC(toRoot),
			},
			proofs: map[fakeProofKey][]byte{
				fakeProofKeyForBlock(storage.ServedProofBlock, from): testBlockProofEnvelopeWithRootBOC(t, from, proofRoot(from, fromRoot), testBlockProofSignatures(t)),
			},
			blockStates: map[storage.BlockRootHash]*storage.BlockState{
				storage.BlockKey(from): {Block: from, StateRootHash: fromState.Hash(0), Cell: fromState},
			},
			metas: map[storage.BlockRootHash]*storage.BlockMeta{
				storage.BlockKey(from): {ID: from, StateRootHash: fromState.Hash(0), Flags: storage.BlockMetaHasProofBlock},
				storage.BlockKey(to):   {ID: to, StateRootHash: toState.Hash(0)},
			},
		},
	}
}

func TestBlockLinkBackwardOverStoredProofOfBothFormats(t *testing.T) {
	testEachStateUpdateFormat(t, func(t *testing.T) {
		fixture := newTestBackwardLinkFixture(t, func(id ton.BlockIDExt, root *cell.Cell) *cell.Cell {
			proof, err := blockproof.BroadcastProofRoot(id, root)
			if err != nil {
				t.Fatalf("build stored proof: %v", err)
			}
			return proof
		})

		link, err := blockproof.BlockLinkBackward(context.Background(), fixture.store, fixture.from, fixture.to)
		if err != nil {
			t.Fatalf("backward link: %v", err)
		}

		// The client side: block::check_block_header_proof reads the state
		// hash from the first proof and checks the second proof against it.
		body := mustUnwrapProof(t, link.Proof, fixture.from.RootHash)
		assertStateUpdateProofRef(t, body)
		update, err := body.Virtualize(0).PeekRef(2)
		if err != nil {
			t.Fatal(err)
		}
		header, err := cell.UnpackMerkleUpdateHeader(update)
		if err != nil {
			t.Fatal(err)
		}
		stateBody := mustUnwrapProof(t, link.StateProof, header.NewHash[:])
		old, err := blockproof.OldMasterBlockIDFromState(stateBody, fixture.to.SeqNo)
		if err != nil {
			t.Fatalf("read old masterchain block from state proof: %v", err)
		}
		if !blockproof.BlockIDEqual(old, fixture.to) {
			t.Fatalf("proved block = %s, want %s", storage.FormatBlockRef(old), storage.FormatBlockRef(fixture.to))
		}

		// A state other than the one the block produces must not be proved.
		otherState := testMasterStateWithOldBlocks(t, ton.BlockIDExt{Workchain: masterchainID, Shard: masterchainShard, SeqNo: 8},
			[]testOldMasterBlock{{id: fixture.to, isKey: false, endLT: 700}})
		fixture.store.blockStates[storage.BlockKey(fixture.from)].Cell = otherState
		fixture.store.blockStates[storage.BlockKey(fixture.from)].StateRootHash = otherState.Hash(0)
		fixture.store.metas[storage.BlockKey(fixture.from)].StateRootHash = otherState.Hash(0)
		if _, err = blockproof.BlockLinkBackward(context.Background(), fixture.store, fixture.from, fixture.to); !errors.Is(err, cell.ErrMerkleUpdateRootMismatch) {
			t.Fatalf("backward link over a foreign state: err = %v, want ErrMerkleUpdateRootMismatch", err)
		}
	})
}

func TestBlockLinkBackwardRejectsStoredCompactProofWithoutRightChild(t *testing.T) {
	testCompactStateUpdates = true
	defer func() { testCompactStateUpdates = false }()

	fixture := newTestBackwardLinkFixture(t, func(_ ton.BlockIDExt, root *cell.Cell) *cell.Cell {
		// The update cell is revealed, its right MERKLE_PROOF child is not.
		proof, err := blockproof.CreateUsageProof(root, func(root *cell.Cell) error {
			loader, err := blockproof.VisitBlockRoot(root)
			if err != nil {
				return err
			}
			info, err := loader.PeekRefCellAt(0)
			if err != nil {
				return err
			}
			if err = blockproof.VisitCellRecursive(info); err != nil {
				return err
			}
			update, err := loader.PeekRefCellAt(2)
			if err != nil {
				return err
			}
			return blockproof.VisitCell(update)
		})
		if err != nil {
			t.Fatalf("build stored proof: %v", err)
		}
		return proof
	})

	if _, err := blockproof.BlockLinkBackward(context.Background(), fixture.store, fixture.from, fixture.to); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("backward link over a proof without the right child: err = %v, want ErrMerkleUpdateInvalid", err)
	}
}

// TestHandlersServeModeTwentyThreeBlock stores a block the way a version 19
// collator produces it: BlockInfo.flags bit 1 set, a compact state update, and
// file bytes without per-cell hashes.
func TestHandlersServeModeTwentyThreeBlock(t *testing.T) {
	testCompactStateUpdates = true
	defer func() { testCompactStateUpdates = false }()

	accountID := bytes.Repeat([]byte{0x33}, 32)
	stateID := ton.BlockIDExt{Workchain: masterchainID, Shard: masterchainShard, SeqNo: 9}
	stateRoot, wantAccount := testShardStateWithAccount(t, stateID, accountID)

	var header tlb.BlockHeader
	header.Version = 1
	header.Flags = 2
	header.Shard = tlb.ShardIdent{PrefixBits: 0, WorkchainID: masterchainID, ShardPrefix: uint64(1) << 63}
	header.SeqNo = 9
	header.StartLt = 1
	header.EndLt = 100
	header.GenUtime = 1000
	header.MinRefMcSeqno = 9
	header.PrevRef = tlb.BlkPrevInfo{Prev1: tlb.ExtBlkRef{
		EndLt:    1,
		SeqNo:    8,
		RootHash: bytes.Repeat([]byte{0x03}, 32),
		FileHash: bytes.Repeat([]byte{0x04}, 32),
	}}
	root := testBlockRootWithHeaderAndState(t, header, stateRoot, nil)

	data, err := cell.ToBlockBOC(root, 0)
	if err != nil {
		t.Fatalf("serialize block: %v", err)
	}
	if want := root.ToBOCWithOptions(cell.BOCSerializeOptions{WithCRC32C: true, WithIndex: true, WithCacheBits: true}); !bytes.Equal(data, want) {
		t.Fatal("flag 2 block is not serialized without per-cell hashes")
	}
	fileHash, err := cell.ComputeFileHash(root)
	if err != nil {
		t.Fatalf("compute file hash: %v", err)
	}
	if fileHash != sha256.Sum256(data) {
		t.Fatal("file hash is not the hash of the flag-driven bytes")
	}
	id := testBlockIDForData(masterchainID, masterchainShard, 9, root, data)

	srv := testServer(&fakeStore{
		blocks: map[storage.BlockRootHash][]byte{storage.BlockKey(id): data},
		blockStates: map[storage.BlockRootHash]*storage.BlockState{
			storage.BlockKey(id): {Block: id, StateRootHash: stateRoot.Hash(0), Cell: stateRoot},
		},
	})

	resp := srv.handleQuery(context.Background(), ton.GetBlockData{ID: blockproof.CloneBlockID(id)})
	block, ok := resp.(ton.BlockData)
	if !ok {
		t.Fatalf("response type = %T, want ton.BlockData: %+v", resp, resp)
	}
	if !bytes.Equal(block.Payload, data) {
		t.Fatal("getBlock does not return the stored bytes")
	}

	resp = srv.handleQuery(context.Background(), ton.GetBlockHeader{ID: blockproof.CloneBlockID(id), Mode: 1})
	blockHeader, ok := resp.(ton.BlockHeader)
	if !ok {
		t.Fatalf("response type = %T, want ton.BlockHeader: %+v", resp, resp)
	}
	assertStateUpdateProofRef(t, mustUnwrapProof(t, blockHeader.HeaderProof, id.RootHash))

	resp = srv.handleQuery(context.Background(), ton.GetAccountState{
		ID:      blockproof.CloneBlockID(id),
		Account: ton.AccountID{Workchain: masterchainID, ID: accountID},
	})
	accountState, ok := resp.(ton.AccountState)
	if !ok {
		t.Fatalf("response type = %T, want ton.AccountState: %+v", resp, resp)
	}
	if len(accountState.Proof) != 2 {
		t.Fatalf("proof roots = %d, want 2", len(accountState.Proof))
	}
	blockProofBody, err := cell.UnwrapProof(accountState.Proof[0], id.RootHash)
	if err != nil {
		t.Fatalf("unwrap block proof: %v", err)
	}
	assertStateUpdateProofRef(t, blockProofBody)
	if accountState.State.HashKey() != wantAccount.HashKey() {
		t.Fatal("returned account state hash mismatch")
	}
}
