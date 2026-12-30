package groups

import (
	"bytes"
	"encoding/hex"
	"math/big"
	"slices"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

const (
	configParamFundamentalContracts = uint32(31)
	configParamValidatorRegistry    = uint32(46)
)

const (
	validatorRegistryConfigConstructor  = uint64(0x3601163e)
	validatorRegistryStorageConstructor = uint64(0x9bc722a8)
)

func TestResolveCollatorsByValidatorMatchesRegistrySelection(t *testing.T) {
	t.Parallel()

	contract := groupTestBytes(90)
	occupiedADNL := groupTestBytes(1)
	firstCollator := groupTestBytes(10)
	ignoredByLimit := groupTestBytes(20)
	sharedCollator := groupTestBytes(30)

	previousValidator := testValidatorWire{
		index: 0, key: groupTestBytes(43), adnl: groupTestBytes(3), weight: 1, withADNL: true,
	}
	currentValidator := testValidatorWire{
		index: 0, key: groupTestBytes(41), adnl: occupiedADNL, weight: 1, withADNL: true,
	}
	malformedValidator := testValidatorWire{
		index: 1, key: groupTestBytes(42), adnl: groupTestBytes(2), weight: 1, withADNL: true,
	}
	nextValidator := testValidatorWire{
		index: 0, key: groupTestBytes(44), adnl: groupTestBytes(4), weight: 1, withADNL: true,
	}
	unrelatedKey := groupTestBytes(99)
	currentInPrevious := currentValidator
	currentInPrevious.index = 1
	currentInNext := currentValidator
	currentInNext.index = 1

	storage := registryTestStorage(t, map[[32]byte]*cell.Cell{
		currentValidator.key: registryTestValidator(registryTestEntry(t,
			ignoredByLimit,
			firstCollator,
			occupiedADNL,
		)),
		malformedValidator.key: cell.BeginCell().MustStoreUInt(0xdeadbeef, 32).EndCell(),
		previousValidator.key:  registryTestValidator(registryTestEntry(t, sharedCollator)),
		nextValidator.key:      registryTestValidator(registryTestEntry(t, sharedCollator)),
		unrelatedKey:           registryTestValidator(registryTestEntry(t, groupTestBytes(40))),
	})
	configRoot := buildTestConfig(t, map[uint32]*cell.Cell{
		configParamFundamentalContracts: registryTestFundamentalContracts(t, contract),
		configParamPreviousValidators: buildTestValidatorSet(t, []testValidatorWire{
			previousValidator,
			currentInPrevious,
		}, true, 2),
		configParamCurrentValidators: buildTestValidatorSet(t, []testValidatorWire{
			currentValidator,
			malformedValidator,
		}, true, 2),
		configParamNextValidators: buildTestValidatorSet(t, []testValidatorWire{
			nextValidator,
			currentInNext,
		}, true, 2),
		configParamValidatorRegistry: registryTestConfig(contract, 2),
	})
	input := registryTestState(t, 100, true, false, configRoot, [32]byte{}, registryTestAccounts(t, contract, storage))
	state, err := ParseState(input)
	if err != nil {
		t.Fatal(err)
	}
	config, err := ParseConfig(state.ConfigRoot)
	if err != nil {
		t.Fatal(err)
	}

	registry, issue := resolveTestLegacyCollators(state, config)
	if issue != nil {
		t.Fatalf("usable registry reported an issue: %v", issue)
	}
	publicRegistry, err := ResolveCollators(input)
	if err != nil {
		t.Fatal(err)
	}
	registryTestRequireEqual(t, publicRegistry.ByValidator, registry)
	legacyProjection, err := ResolveCollatorsByValidator(input)
	if err != nil {
		t.Fatal(err)
	}
	registryTestRequireEqual(t, legacyProjection, registry)
	want := []CollatorRegistryEntry{
		registryTestProjection(t, previousValidator.key, sharedCollator),
		registryTestProjection(t, currentValidator.key, firstCollator),
		registryTestProjection(t, nextValidator.key, sharedCollator),
	}
	sortRegistryTestEntries(want)
	registryTestRequireEqual(t, registry, want)

	for _, entry := range registry {
		if entry.ValidatorKeyID == registryTestKeyID(t, currentValidator.key) {
			if len(entry.CollatorADNLIDs) != 1 || entry.CollatorADNLIDs[0] != firstCollator {
				t.Fatalf("limit/filter order = %x, want only %x", entry.CollatorADNLIDs, firstCollator)
			}
			if entry.CollatorADNLIDs[0] == ignoredByLimit {
				t.Fatal("collator after the max-collators-per-validator prefix was backfilled")
			}
		}
	}

	overlay := persistentOverlayWithCollators(config.PersistentOverlayMembers(), AllCollatorADNLIDs(registry))
	if registryTestOverlayCount(overlay, sharedCollator) != 1 {
		t.Fatalf("shared collator occurs more than once in overlay: %+v", overlay)
	}
	if registryTestOverlayCount(overlay, occupiedADNL) != 1 {
		t.Fatalf("validator ADNL was duplicated by registry: %+v", overlay)
	}
}

func TestResolveCollatorsByValidatorFiltersZeroAndValidatorSigningKeyIDs(t *testing.T) {
	t.Parallel()

	contract := groupTestBytes(90)
	first := testValidatorWire{
		index: 0, key: groupTestBytes(41), adnl: groupTestBytes(1), weight: 1, withADNL: true,
	}
	second := testValidatorWire{
		index: 1, key: groupTestBytes(42), adnl: groupTestBytes(2), weight: 1, withADNL: true,
	}
	secondKeyID := registryTestKeyID(t, second.key)
	validCollator := groupTestBytes(10)
	storage := registryTestStorage(t, map[[32]byte]*cell.Cell{
		first.key: registryTestValidator(registryTestEntry(t, [32]byte{}, secondKeyID, validCollator)),
	})
	configRoot := buildTestConfig(t, map[uint32]*cell.Cell{
		configParamFundamentalContracts: registryTestFundamentalContracts(t, contract),
		configParamCurrentValidators: buildTestValidatorSet(t, []testValidatorWire{
			first,
			second,
		}, true, 2),
		configParamValidatorRegistry: registryTestConfig(contract, 3),
	})
	state, config := registryTestParsedStateAndConfig(
		t,
		registryTestState(
			t,
			100,
			true,
			false,
			configRoot,
			[32]byte{},
			registryTestAccounts(t, contract, storage),
		),
	)

	registry, issue := resolveTestLegacyCollators(state, config)
	if issue != nil {
		t.Fatalf("usable registry reported an issue: %v", issue)
	}
	want := []CollatorRegistryEntry{registryTestProjection(t, first.key, validCollator)}
	registryTestRequireEqual(t, registry, want)
}

func TestResolveCollatorsByValidatorRequiresActiveContract(t *testing.T) {
	t.Parallel()

	contract := groupTestBytes(90)
	validator := testValidatorWire{index: 0, key: groupTestBytes(41), weight: 1}
	collatorID := groupTestBytes(10)
	storage := registryTestStorage(t, map[[32]byte]*cell.Cell{
		validator.key: registryTestValidator(registryTestEntry(t, collatorID)),
	})
	accounts := registryTestAccounts(t, contract, storage)

	t.Run("not special", func(t *testing.T) {
		configRoot := buildTestConfig(t, map[uint32]*cell.Cell{
			configParamCurrentValidators: buildTestValidatorSet(t, []testValidatorWire{validator}, true, 1),
			configParamValidatorRegistry: registryTestConfig(contract, 1),
		})
		state, config := registryTestParsedStateAndConfig(
			t,
			registryTestState(t, 100, true, false, configRoot, groupTestBytes(91), accounts),
		)
		registry, issue := resolveTestLegacyCollators(state, config)
		if issue != nil || len(registry) != 1 || registry[0].CollatorADNLIDs[0] != collatorID {
			t.Fatalf("ordinary active registry = %+v, issue = %v", registry, issue)
		}
	})

	t.Run("config contract is implicitly special", func(t *testing.T) {
		configRoot := buildTestConfig(t, map[uint32]*cell.Cell{
			configParamCurrentValidators: buildTestValidatorSet(t, []testValidatorWire{validator}, true, 1),
			configParamValidatorRegistry: registryTestConfig(contract, 1),
		})
		state, config := registryTestParsedStateAndConfig(
			t,
			registryTestState(t, 100, true, false, configRoot, contract, accounts),
		)
		registry, issue := resolveTestLegacyCollators(state, config)
		if issue != nil {
			t.Fatalf("usable registry reported an issue: %v", issue)
		}
		if len(registry) != 1 || registry[0].CollatorADNLIDs[0] != collatorID {
			t.Fatalf("config contract registry = %+v", registry)
		}
	})

	t.Run("missing account", func(t *testing.T) {
		configRoot := buildTestConfig(t, map[uint32]*cell.Cell{
			configParamFundamentalContracts: registryTestFundamentalContracts(t, contract),
			configParamCurrentValidators:    buildTestValidatorSet(t, []testValidatorWire{validator}, true, 1),
			configParamValidatorRegistry:    registryTestConfig(contract, 1),
		})
		state, config := registryTestParsedStateAndConfig(
			t,
			registryTestState(t, 100, true, false, configRoot, [32]byte{}, nil),
		)
		registry, issue := resolveTestLegacyCollators(state, config)
		if len(registry) != 0 {
			t.Fatalf("missing registry account accepted: %+v", registry)
		}
		if issue == nil {
			t.Fatal("missing registry account disabled delegation without reporting a reason")
		}
	})

	t.Run("account without data", func(t *testing.T) {
		configRoot := buildTestConfig(t, map[uint32]*cell.Cell{
			configParamFundamentalContracts: registryTestFundamentalContracts(t, contract),
			configParamCurrentValidators:    buildTestValidatorSet(t, []testValidatorWire{validator}, true, 1),
			configParamValidatorRegistry:    registryTestConfig(contract, 1),
		})
		state, config := registryTestParsedStateAndConfig(
			t,
			registryTestState(t, 100, true, false, configRoot, [32]byte{}, registryTestAccounts(t, contract, nil)),
		)
		registry, issue := resolveTestLegacyCollators(state, config)
		if len(registry) != 0 {
			t.Fatalf("registry account without data accepted: %+v", registry)
		}
		if issue == nil {
			t.Fatal("registry account without data disabled delegation without reporting a reason")
		}
	})

	t.Run("malformed parameter 46", func(t *testing.T) {
		configRoot := buildTestConfig(t, map[uint32]*cell.Cell{
			configParamFundamentalContracts: registryTestFundamentalContracts(t, contract),
			configParamCurrentValidators:    buildTestValidatorSet(t, []testValidatorWire{validator}, true, 1),
			configParamValidatorRegistry:    cell.BeginCell().MustStoreUInt(0, 32).EndCell(),
		})
		state, config := registryTestParsedStateAndConfig(
			t,
			registryTestState(t, 100, true, false, configRoot, [32]byte{}, accounts),
		)
		registry, issue := resolveTestLegacyCollators(state, config)
		if len(registry) != 0 {
			t.Fatalf("malformed registry config accepted: %+v", registry)
		}
		if issue == nil {
			t.Fatal("malformed registry config disabled delegation without reporting a reason")
		}
	})
}

func TestTrackerColdStartPinsRegistryAtKeyAndNonKeyRotations(t *testing.T) {
	t.Parallel()

	contract := groupTestBytes(90)
	validator := testValidatorWire{index: 0, key: groupTestBytes(41), weight: 1}
	validatorKeyID := registryTestKeyID(t, validator.key)
	oldCollator := groupTestBytes(10)
	nonKeyCollator := groupTestBytes(20)
	keyCollator := groupTestBytes(30)
	configRoot := buildTestConfig(t, map[uint32]*cell.Cell{
		configParamFundamentalContracts: registryTestFundamentalContracts(t, contract),
		configParamCurrentValidators:    buildTestValidatorSet(t, []testValidatorWire{validator}, true, 1),
		configParamValidatorRegistry:    registryTestConfig(contract, 1),
	})
	registryAccounts := func(id [32]byte) *tlb.ShardAccountsAugDict {
		return registryTestAccounts(t, contract, registryTestStorage(t, map[[32]byte]*cell.Cell{
			validator.key: registryTestValidator(registryTestEntry(t, id)),
		}))
	}

	initial := []CollatorRegistryEntry{{
		ValidatorKeyID:  validatorKeyID,
		CollatorADNLIDs: [][32]byte{oldCollator},
	}}
	tracker, err := NewTracker(TrackerOptions{InitialCollators: initial})
	if err != nil {
		t.Fatal(err)
	}
	initial[0].CollatorADNLIDs[0] = groupTestBytes(99)

	first := registryTestState(t, 100, true, false, configRoot, [32]byte{}, registryAccounts(nonKeyCollator))
	result, err := tracker.Apply(ApplyInput{Block: first.Block, Root: first.Root, AsOf: time.Unix(1_700_000_000, 0)})
	if err != nil {
		t.Fatal(err)
	}
	registryTestRequireEqual(t, result.Snapshot.CollatorsByValidator, []CollatorRegistryEntry{{
		ValidatorKeyID: validatorKeyID, CollatorADNLIDs: [][32]byte{oldCollator},
	}})
	if len(result.Snapshot.Future) != 0 {
		t.Fatalf("non-key rotation retained future sessions: %+v", result.Snapshot.Future)
	}
	if registryTestOverlayCount(result.Snapshot.PersistentOverlay, oldCollator) != 1 ||
		registryTestOverlayCount(result.Snapshot.PersistentOverlay, nonKeyCollator) != 0 {
		t.Fatalf("non-key rotation overlay switched too early: %+v", result.Snapshot.PersistentOverlay)
	}

	second := registryTestState(t, 101, false, false, configRoot, [32]byte{}, registryAccounts(keyCollator))
	result, err = tracker.Apply(ApplyInput{Block: second.Block, Root: second.Root, AsOf: time.Unix(1_700_000_001, 0)})
	if err != nil {
		t.Fatal(err)
	}
	registryTestRequireEqual(t, result.Snapshot.CollatorsByValidator, []CollatorRegistryEntry{{
		ValidatorKeyID: validatorKeyID, CollatorADNLIDs: [][32]byte{nonKeyCollator},
	}})
	if registryTestOverlayCount(result.Snapshot.PersistentOverlay, nonKeyCollator) != 1 ||
		registryTestOverlayCount(result.Snapshot.PersistentOverlay, keyCollator) != 0 {
		t.Fatalf("registry refreshed without rotation: %+v", result.Snapshot.PersistentOverlay)
	}

	third := registryTestState(t, 102, true, true, configRoot, [32]byte{}, registryAccounts(keyCollator))
	result, err = tracker.Apply(ApplyInput{Block: third.Block, Root: third.Root, AsOf: time.Unix(1_700_000_002, 0)})
	if err != nil {
		t.Fatal(err)
	}
	registryTestRequireEqual(t, result.Snapshot.CollatorsByValidator, []CollatorRegistryEntry{{
		ValidatorKeyID: validatorKeyID, CollatorADNLIDs: [][32]byte{keyCollator},
	}})
	if len(result.Snapshot.Future) != 0 {
		t.Fatalf("key rotation retained future sessions: %+v", result.Snapshot.Future)
	}
	if registryTestOverlayCount(result.Snapshot.PersistentOverlay, keyCollator) != 1 {
		t.Fatalf("key rotation did not switch registry immediately: %+v", result.Snapshot.PersistentOverlay)
	}
}

func TestNewTrackerRejectsDuplicateInitialRegistry(t *testing.T) {
	t.Parallel()

	keyID := groupTestBytes(1)
	id := groupTestBytes(2)
	_, err := NewTracker(TrackerOptions{InitialCollators: []CollatorRegistryEntry{
		{ValidatorKeyID: keyID, CollatorADNLIDs: [][32]byte{id}},
		{ValidatorKeyID: keyID, CollatorADNLIDs: [][32]byte{groupTestBytes(3)}},
	}})
	if err == nil {
		t.Fatal("NewTracker accepted duplicate initial validator registry entry")
	}
}

func TestAllCollatorADNLIDsSortsAndDeduplicatesAcrossValidators(t *testing.T) {
	first := groupTestBytes(0x31)
	second := groupTestBytes(0x32)
	third := groupTestBytes(0x33)

	got := AllCollatorADNLIDs([]CollatorRegistryEntry{
		{ValidatorKeyID: groupTestBytes(1), CollatorADNLIDs: [][32]byte{third, first}},
		{ValidatorKeyID: groupTestBytes(2), CollatorADNLIDs: [][32]byte{second, first}},
	})
	want := [][32]byte{first, second, third}
	if !slices.Equal(got, want) {
		t.Fatalf("all collator ADNL IDs = %x, want %x", got, want)
	}
}

func registryTestState(
	t *testing.T,
	seqno uint32,
	rotated bool,
	keyState bool,
	configRoot *cell.Cell,
	configAddress [32]byte,
	accounts *tlb.ShardAccountsAugDict,
) StateInput {
	t.Helper()

	shard := ShardID{Workchain: 0, Shard: masterchainShard}
	return buildStateFixture(t, stateFixtureOptions{
		Seqno:            seqno,
		GenUTime:         1_700_000_000 + seqno,
		CatchainSeqno:    44,
		RotatedAllShards: rotated,
		AfterKeyBlock:    keyState,
		ConfigRoot:       configRoot,
		ConfigAddress:    configAddress,
		Accounts:         accounts,
		ShardHashes: testShardHashes(t, testBinTreeLeaf(
			testParsedShardDescription(t, shard, seqno-1, 91, tlb.FutureSplitMergeNone{}),
		)),
	})
}

func registryTestParsedStateAndConfig(t *testing.T, input StateInput) (*State, *Config) {
	t.Helper()

	state, err := ParseState(input)
	if err != nil {
		t.Fatal(err)
	}
	config, err := ParseConfig(state.ConfigRoot)
	if err != nil {
		t.Fatal(err)
	}

	return state, config
}

func registryTestConfig(contract [32]byte, limit uint32) *cell.Cell {
	return cell.BeginCell().
		MustStoreUInt(validatorRegistryConfigConstructor, 32).
		MustStoreSlice(contract[:], 256).
		MustStoreUInt(uint64(limit), 32).
		MustStoreBoolBit(false).
		EndCell()
}

func registryTestFundamentalContracts(t *testing.T, contracts ...[32]byte) *cell.Cell {
	t.Helper()

	dict := cell.NewDict(256)
	for _, contract := range contracts {
		setTestDictionaryBytesKey(t, dict, contract, cell.BeginCell().EndCell())
	}

	return cell.BeginCell().MustStoreDict(dict).EndCell()
}

func registryTestStorage(t *testing.T, validators map[[32]byte]*cell.Cell) *cell.Cell {
	t.Helper()

	dict := cell.NewDict(256)
	for key, value := range validators {
		setTestDictionaryBytesKey(t, dict, key, value)
	}

	return cell.BeginCell().
		MustStoreUInt(validatorRegistryStorageConstructor, 32).
		MustStoreDict(dict).
		MustStoreUInt(0, 32).
		EndCell()
}

func registryTestValidator(entry *cell.Cell) *cell.Cell {
	builder := cell.BeginCell().
		MustStoreUInt(0x57766eec, 32).
		MustStoreUInt(0, 32)
	if entry == nil {
		return builder.MustStoreBoolBit(false).EndCell()
	}

	return builder.MustStoreBoolBit(true).MustStoreRef(entry).EndCell()
}

func registryTestEntry(t *testing.T, collators ...[32]byte) *cell.Cell {
	t.Helper()

	dict := cell.NewDict(256)
	for _, id := range collators {
		value := cell.BeginCell().
			MustStoreUInt(0x10364494, 32).
			MustStoreUInt(0, 4).
			MustStoreBoolBit(true).
			EndCell()
		setTestDictionaryBytesKey(t, dict, id, value)
	}

	return cell.BeginCell().
		MustStoreUInt(0xeae0b274, 32).
		MustStoreDict(dict).
		MustStoreUInt(0, 4).
		MustStoreBoolBit(true).
		EndCell()
}

func resolveTestLegacyCollators(state *State, config *Config) ([]CollatorRegistryEntry, error) {
	registry, err := resolveCollators(state, config)
	return registry.ByValidator, err
}

func legacyTestRegistryCode(t *testing.T) *cell.Cell {
	t.Helper()
	boc, err := hex.DecodeString("B5EE9C7241020E010002D0000114FF00F4A413F4BCF2C80B0102012002030202D0040502F6F2D31F21821032B85A9BBAE30221821034BDAA6CBA8E4331D4D1802EF833206EF2D38FD0D72C21B008B1F4F2BF810120D721D3000193D70BFF92306DE2206EB39721F90021BAC3009170E2F2E390F82AF900BDF2E391FB04F800E0018210CDB9D286BAF2E3848308D71820C8CEF91601D72C27DEC15814F2BFD31F080902012006070069401F833206E9130E0D020D74A9130E1D74C208010F4866FA5908E1601D32731D70BFFC840148307F44351218010F47C6FA5E85F03800012000E5081BA44C383435CB09D5C164E93CAFFD0134C0C870427CB8E3886B9B04B5C04C74600BBE0CC81BBCB4E3F435CB086C022C7D3CAFF4FFCC75C2C7DC08A0C1FD219BE964238A80A914C0EEFCB8E14075CB08206C89293CAFF4C0C870427CB8E3886B9B04B5C04C745444E0C1FD1F1BE97A17C16001FE31D1ED44D0D72C24DE391544F2BFF404D31FD1F834016F125CB9F2E386F8006D802001F002802201F002802401F002238307F4866FA5327091028E3D53058307F47C6FA53253248307F40E6FA13191329950278307F45B305066E202A4208014A9088E14C8CF926F1C8AA25270F40026CF0B1FC9ED54F80FDFE810345F04C80A02FAD307D30FD31FF404D1F834016F1215BAF2E38722C020917F9522C022C300E2917F9522C024C300E2F2E388F823A67821BCF2E389F823BCF2E38A01F833206EF2D38BD020D74AC200F2E38BD74C8010F40EF2E38BD32731D70BFFED44D0D72C24DE391544F2BFF404D31FD153218307F40E6FA19330706DE30DF82358BE0C0D011689CF1612F400CB1FC9ED540B00089BC722A8001CD72C22BBB37764F2BFD31FF404D100BAF2E38C541563F910F2E38DF800F823A678C8CF915DD9BBB221CF0B1F16F40052228307F443C8CF926F1C8AA25210F40024CF0B1FC9ED54F80F22F001C8CF915DD9BBB215CB1F12F40040138307F443C8CF926F1C8AA2F400CB1FC9ED54AF8120E1")
	if err != nil {
		t.Fatal(err)
	}
	code, err := cell.FromBOC(boc)
	if err != nil {
		t.Fatal(err)
	}
	return code
}

func registryTestAccounts(t *testing.T, contract [32]byte, data *cell.Cell) *tlb.ShardAccountsAugDict {
	t.Helper()
	return registryTestAccountsWithCode(t, contract, legacyTestRegistryCode(t), data)
}

func registryTestAccountsWithCode(t *testing.T, contract [32]byte, code, data *cell.Cell) *tlb.ShardAccountsAugDict {
	t.Helper()

	accountCell, err := tlb.ToCell(&tlb.AccountState{
		IsValid: true,
		Address: address.NewAddress(0, 0xff, append([]byte(nil), contract[:]...)),
		StorageInfo: tlb.StorageInfo{
			StorageUsed: tlb.StorageUsed{
				CellsUsed: big.NewInt(0),
				BitsUsed:  big.NewInt(0),
			},
			StorageExtra: tlb.StorageExtraNone{},
		},
		AccountStorage: tlb.AccountStorage{
			Status:  tlb.AccountStatusActive,
			Balance: tlb.ZeroCoins,
			StateInit: &tlb.StateInit{
				Code: code,
				Data: data,
				Lib:  cell.NewDict(256),
			},
		},
	})
	if err != nil {
		t.Fatalf("build registry account: %v", err)
	}
	shardAccount, err := tlb.ToCell(&tlb.ShardAccount{
		Account:       accountCell,
		LastTransHash: make([]byte, 32),
	})
	if err != nil {
		t.Fatalf("build registry shard account: %v", err)
	}

	accounts, err := tlb.NewShardAccountsAugDict()
	if err != nil {
		t.Fatalf("create registry accounts: %v", err)
	}
	key := cell.BeginCell().MustStoreSlice(contract[:], 256).EndCell()
	if err = accounts.Set(key, shardAccount); err != nil {
		t.Fatalf("store registry account: %v", err)
	}

	return accounts
}

func registryTestProjection(t *testing.T, validatorKey [32]byte, collators ...[32]byte) CollatorRegistryEntry {
	t.Helper()

	return CollatorRegistryEntry{
		ValidatorKeyID:  registryTestKeyID(t, validatorKey),
		CollatorADNLIDs: collators,
	}
}

func registryTestKeyID(t *testing.T, publicKey [32]byte) [32]byte {
	t.Helper()

	keyID, err := PublicKeyHash(publicKey)
	if err != nil {
		t.Fatal(err)
	}

	return keyID
}

func sortRegistryTestEntries(entries []CollatorRegistryEntry) {
	for i := 1; i < len(entries); i++ {
		for j := i; j > 0 && bytes.Compare(entries[j].ValidatorKeyID[:], entries[j-1].ValidatorKeyID[:]) < 0; j-- {
			entries[j], entries[j-1] = entries[j-1], entries[j]
		}
	}
}

func registryTestRequireEqual(t *testing.T, got, want []CollatorRegistryEntry) {
	t.Helper()

	if len(got) != len(want) {
		t.Fatalf("registry length = %d, want %d: got %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i].ValidatorKeyID != want[i].ValidatorKeyID || len(got[i].CollatorADNLIDs) != len(want[i].CollatorADNLIDs) {
			t.Fatalf("registry[%d] = %+v, want %+v", i, got[i], want[i])
		}
		for j := range want[i].CollatorADNLIDs {
			if got[i].CollatorADNLIDs[j] != want[i].CollatorADNLIDs[j] {
				t.Fatalf("registry[%d].collators[%d] = %x, want %x", i, j, got[i].CollatorADNLIDs[j], want[i].CollatorADNLIDs[j])
			}
		}
	}
}

func registryTestOverlayCount(overlay []PersistentOverlayMember, id [32]byte) int {
	count := 0
	for i := range overlay {
		if overlay[i].ADNL == id {
			count++
		}
	}

	return count
}

func TestInitialRegistryRejectsZeroCollatorID(t *testing.T) {
	for _, opts := range []TrackerOptions{
		{InitialGlobalCollators: [][32]byte{{1}, {}}},
		{InitialCollators: []CollatorRegistryEntry{{ValidatorKeyID: [32]byte{2}, CollatorADNLIDs: [][32]byte{{1}, {}}}}},
	} {
		if _, err := NewTracker(opts); err == nil {
			t.Fatal("accepted a zero collator ID in the initial registry")
		}
	}
}

func TestRoleRegistryCollatorsUseGlobalADNLIDs(t *testing.T) {
	t.Parallel()
	addr := groupTestBytes(81)
	validators := []testValidatorWire{{index: 0, key: groupTestBytes(41), adnl: groupTestBytes(1), weight: 1, withADNL: true}}
	collator, protected := groupTestBytes(11), groupTestBytes(12)
	registryConfig := cell.BeginCell().MustStoreUInt(0x3601163f, 32).MustStoreSlice(addr[:], 256).
		MustStoreBoolBit(false).MustStoreDict(nil).MustStoreUInt(120, 32).MustStoreCoins(10).MustStoreUInt(30, 32).EndCell()
	cfg := buildTestConfig(t, map[uint32]*cell.Cell{
		configParamValidatorRegistry:    registryConfig,
		configParamCurrentValidators:    buildTestValidatorSet(t, validators, true, 1),
		configParamFundamentalContracts: registryTestFundamentalContracts(t, addr),
	})
	nodes := cell.NewDict(256)
	for id, roles := range map[[32]byte]uint64{
		{}: 1, collator: 3, protected: 2, validators[0].adnl: 1, registryTestKeyID(t, validators[0].key): 1,
	} {
		rec := cell.BeginCell().MustStoreUInt(0xac83c7be, 32).MustStoreUInt(roles, 32).MustStoreUInt(0, 32).MustStoreUInt(0, 32).MustStoreBoolBit(false).EndCell()
		setTestDictionaryBytesKey(t, nodes, id, rec)
	}
	setTestDictionaryBytesKey(t, nodes, groupTestBytes(42), cell.BeginCell().MustStoreUInt(3, 32).EndCell())
	data := cell.BeginCell().MustStoreUInt(0x9bc722a9, 32).MustStoreDict(nodes).MustStoreDict(nil).
		MustStoreDict(nil).MustStoreRef(cell.BeginCell().EndCell()).MustStoreUInt(100, 32).EndCell()
	input := registryTestState(t, 100, true, true, cfg, [32]byte{}, registryTestAccountsWithCode(t, addr, cell.BeginCell().EndCell(), data))
	// Governance may upgrade the contract code before replacing ConfigParam 46.
	oldCfg := buildTestConfig(t, map[uint32]*cell.Cell{
		configParamValidatorRegistry:    registryTestConfig(addr, 3),
		configParamCurrentValidators:    buildTestValidatorSet(t, validators, true, 1),
		configParamFundamentalContracts: registryTestFundamentalContracts(t, addr),
	})
	oldInput := registryTestState(t, 100, true, true, oldCfg, [32]byte{}, registryTestAccountsWithCode(t, addr, cell.BeginCell().EndCell(), data))
	oldState, oldConfig := registryTestParsedStateAndConfig(t, oldInput)
	mixed, err := resolveCollators(oldState, oldConfig)
	if err != nil || !slices.Equal(mixed.IDs, [][32]byte{collator}) || len(mixed.ByValidator) != 0 {
		t.Fatalf("old config with upgraded contract code: %+v, %v", mixed, err)
	}
	state, config := registryTestParsedStateAndConfig(t, input)
	r, err := resolveCollators(state, config)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.IDs, [][32]byte{collator}) || len(r.ByValidator) != 0 {
		t.Fatalf("role registry projection %#v", r)
	}
	tracker, err := NewTracker(TrackerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	update, err := tracker.Apply(ApplyInput{Block: input.Block, Root: input.Root, AsOf: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(update.Snapshot.CollatorIDs, [][32]byte{collator}) || registryTestOverlayCount(update.Snapshot.PersistentOverlay, collator) != 1 {
		t.Fatalf("snapshot lost global collator: %+v", update.Snapshot)
	}
}
