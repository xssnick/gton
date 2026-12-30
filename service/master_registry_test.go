package service

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/xssnick/gton/service/registry"
	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/adnl"
	adnladdr "github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

type overlayRegistryNetwork struct {
	identity registry.Identity
	sent     chan []byte
}

func (n *overlayRegistryNetwork) LocalRegistryIdentities() []registry.Identity {
	return []registry.Identity{n.identity}
}

func (n *overlayRegistryNetwork) SendExternalMessage(ctx context.Context, data []byte, _ *address.Address) error {
	select {
	case n.sent <- data:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func testRegistryMasterRoot(t *testing.T, block ton.BlockIDExt, contract, id [32]byte, roles uint32) *cell.Cell {
	t.Helper()
	encode := func(v any) *cell.Cell {
		c, err := tlb.ToCell(v)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}

	nodes := cell.NewDict(256)
	node := encode(&tlb.ValidatorRegistryNode{Roles: roles})
	if err := nodes.Set(cell.BeginCell().MustStoreSlice(id[:], 256).EndCell(), node); err != nil {
		t.Fatal(err)
	}
	data := encode(&tlb.ValidatorRegistryStorageV2{Nodes: nodes, Extra: cell.BeginCell().EndCell()})
	account := encode(&tlb.AccountState{
		IsValid: true, Address: address.NewAddress(0, 255, contract[:]),
		StorageInfo: tlb.StorageInfo{
			StorageUsed:  tlb.StorageUsed{CellsUsed: big.NewInt(0), BitsUsed: big.NewInt(0)},
			StorageExtra: tlb.StorageExtraNone{},
		},
		AccountStorage: tlb.AccountStorage{
			Status: tlb.AccountStatusActive, Balance: tlb.ZeroCoins,
			StateInit: &tlb.StateInit{Code: cell.BeginCell().EndCell(), Data: data},
		},
	})
	accounts, err := tlb.NewShardAccountsAugDict()
	if err != nil {
		t.Fatal(err)
	}
	entry := encode(&tlb.ShardAccount{Account: account, LastTransHash: make([]byte, 32)})
	if err = accounts.Set(cell.BeginCell().MustStoreSlice(contract[:], 256).EndCell(), entry); err != nil {
		t.Fatal(err)
	}

	param := encode(&tlb.ValidatorRegistryConfigV2{
		ContractAddress: contract[:], NodeUpdatePeriod: 120, VotingPrice: tlb.ZeroCoins,
	})
	params := cell.NewDict(32)
	if err = params.SetIntKey(big.NewInt(int64(tlb.ConfigParamValidatorRegistry)), cell.BeginCell().MustStoreRef(param).EndCell()); err != nil {
		t.Fatal(err)
	}
	extra := tlb.McStateExtra{Info: testMonitorMasterInfo(t, testMasterBlockID(1), false)}
	extra.ConfigParams.ConfigAddr = make([]byte, 32)
	extra.ConfigParams.Config.Params = params
	master := tlb.ShardStateUnsplit{
		ShardIdent: tlb.ShardIdent{WorkchainID: -1}, Seqno: block.SeqNo, GenUTime: uint32(time.Now().Unix()),
		OutMsgQueueInfo: cell.BeginCell().EndCell(), Stats: cell.BeginCell().EndCell(), McStateExtra: encode(&extra),
	}
	master.Accounts.ShardAccounts = accounts
	return encode(&master)
}

func TestNextBlockRegistryMembershipAndAddress(t *testing.T) {
	key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	pub := keys.PublicKeyED25519{Key: key.Public().(ed25519.PublicKey)}
	hash, err := tl.Hash(pub)
	if err != nil {
		t.Fatal(err)
	}
	id, contract := [32]byte(hash), [32]byte{46}
	network := &overlayRegistryNetwork{
		identity: registry.Identity{
			Info: adnl.NodeInfo{ID: pub, AddrList: &adnladdr.List{
				Addresses: []adnladdr.Address{adnladdr.UDP{IP: net.IPv4(127, 0, 0, 1), Port: 19500}},
			}},
			Sign: func(p []byte) []byte { return ed25519.Sign(key, p) },
		},
		sent: make(chan []byte, 1),
	}
	svc := newMasterStateCacheTestService(t)
	svc.registryWatcher = registry.NewWatcher(network, registry.WatcherOptions{}, svc.log)
	svc.registryWatcher.Start(t.Context())
	t.Cleanup(svc.registryWatcher.Wait)

	block := testMasterBlockID(10)
	root := testRegistryMasterRoot(t, block, contract, id, registry.RoleProtectedOverlay)
	db := newCountingCellDB(t, root)
	lazy := db.lazyState(t, root)
	state, err := storage.ParseStateProof(&block, lazy.Cell, nil, lazy.StateRootHash, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Bootstrap remembers the stored head before any new block arrives.
	svc.rememberMasterState(t.Context(), state, nil)
	if svc.protectedRegistry == nil {
		t.Fatal("missing registry for applied masterchain state")
	}
	if _, ok := svc.protectedRegistry.Authorized[id]; !ok {
		t.Fatal("registered ADNL ID missing from protected overlay")
	}
	if state.Parsed.Accounts.ShardAccounts != nil {
		t.Fatal("overlay worker mutated the shared proof header")
	}

	select {
	case boc := <-network.sent:
		msg, err := cell.FromBOC(boc)
		if err != nil {
			t.Fatal(err)
		}
		var ext tlb.ExternalMessage
		if err = tlb.LoadFromCell(&ext, msg.MustBeginParse()); err != nil {
			t.Fatal(err)
		}
		var signed tlb.ValidatorRegistrySignedRequest
		if err = tlb.LoadFromCell(&signed, ext.Body.MustBeginParse()); err != nil {
			t.Fatal(err)
		}
		var update tlb.ValidatorRegistryUpdateADNLNode
		if err = tlb.LoadFromCell(&update, signed.Request.MustBeginParse()); err != nil {
			t.Fatal(err)
		}
		if ext.DstAddr.Workchain() != -1 || !bytes.Equal(ext.DstAddr.Data(), contract[:]) ||
			!bytes.Equal(update.ADNLIDFull, pub.Key) || update.NewADNLNode == nil {
			t.Fatal("wrong registry destination or ADNL address update")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("registry watcher did not publish the full node address")
	}

	// The contract can revoke membership without changing ConfigParam 46.
	next := testMasterBlockID(11)
	revoked := testRegistryMasterRoot(t, next, contract, id, registry.RoleCollator)
	update := stateUpdateBetween(t, root, revoked, false)
	records, err := storage.PrepareStateUpdateCells(update)
	if err != nil {
		t.Fatal(err)
	}
	window := newNextMasterApplyCellWindow(db.load, &lazyCellLoadCounters{})
	applied, err := applyBlockWithPreviousStates([]*storage.BlockState{state}, PreparedBlock{
		ID: next, StateUpdate: update, StateUpdateToCells: records,
	}, window)
	if err != nil {
		t.Fatal(err)
	}
	svc.scheduleP2PShardOverlayUpdate(applied.Next, []ton.BlockIDExt{})
	svc.Wait()
	if svc.protectedRegistry == nil {
		t.Fatal("lost registry after applying next block")
	}
	if _, ok := svc.protectedRegistry.Authorized[id]; ok {
		t.Fatal("revoked protected role survived next block")
	}
}

func TestOverlayRegistryFromMasterRootWithoutHeader(t *testing.T) {
	svc := newMasterStateCacheTestService(t)
	block := testMasterBlockID(12)
	id := svc.node.LocalID()
	root := testRegistryMasterRoot(t, block, [32]byte{46}, id, registry.RoleProtectedOverlay)
	state := &storage.BlockState{Block: block, Cell: root}
	svc.rememberMasterState(t.Context(), state, nil)
	if svc.protectedRegistry == nil {
		t.Fatal("missing registry for masterchain root without a cached header")
	}
	if _, ok := svc.protectedRegistry.Authorized[id]; !ok {
		t.Fatal("missing protected role")
	}
	if state.Parsed != nil {
		t.Fatal("reconcile changed the shared master state")
	}
}
