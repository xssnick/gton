package validatorcontrol

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/xssnick/gton/service/validator/blockstats"
	"github.com/xssnick/gton/service/validator/groups"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
)

func (s *Server) stats(ctx context.Context) (Stats, error) {
	current, err := s.state.CurrentState(ctx)
	if err != nil {
		return Stats{}, err
	}
	if current == nil {
		return Stats{}, fmt.Errorf("masterchain state is not loaded")
	}

	masterchainBlock, err := formatBlockID(current.Masterchain.Block)
	if err != nil {
		return Stats{}, err
	}

	masterchainBlockTime := uint64(0)
	// MTC takes a node whose answer lacks this key for a stopped one, so the head
	// stands in for it until initial sync has loaded a full masterchain state.
	keyBlock := masterchainBlock
	if current.Masterchain.Parsed != nil {
		masterchainBlockTime = uint64(current.Masterchain.Parsed.GenUTime)

		block, err := lastKeyBlock(current.Masterchain.Block, current.Masterchain.Parsed)
		if err != nil {
			return Stats{}, err
		}
		if keyBlock, err = formatBlockID(block); err != nil {
			return Stats{}, err
		}
	} else {
		meta, err := s.state.BlockMeta(ctx, current.Masterchain.Block)
		if err != nil {
			return Stats{}, fmt.Errorf("load masterchain block metadata: %w", err)
		}
		if meta == nil {
			return Stats{}, fmt.Errorf("masterchain block metadata is not loaded")
		}
		masterchainBlockTime = uint64(meta.GenUTime)
	}

	now := uint32(time.Now().Unix())
	blockStats := s.blockStats.BlockStats()
	stats := []OneStat{
		{Key: "unixtime", Value: strconv.FormatUint(uint64(now), 10)},
		{Key: "masterchainblock", Value: masterchainBlock},
		{Key: "masterchainblocktime", Value: strconv.FormatUint(masterchainBlockTime, 10)},
		// The positions of the state GC and of the last rotation are not known
		// here. MTC cannot parse an answer without these keys, and any other block
		// would read as a lag, so they repeat the head.
		{Key: "gcmasterchainblock", Value: masterchainBlock},
		{Key: "keymasterchainblock", Value: keyBlock},
		{Key: "rotatemasterchainblock", Value: masterchainBlock},
		{Key: "shardclientmasterchainseqno", Value: strconv.FormatUint(uint64(current.ShardClientSeqno), 10)},
		// Zero is what the reference reports before it has serialized or deleted a
		// state, and MTC reads it as no data.
		{Key: "stateserializermasterchainseqno", Value: "0"},
		{Key: "last_deleted_mc_state", Value: "0"},
		{Key: "total.collated_blocks.master", Value: formatBlockStats(blockStats.Collated.Master)},
		{Key: "total.collated_blocks.shard", Value: formatBlockStats(blockStats.Collated.Shard)},
		{Key: "total.validated_blocks.master", Value: formatBlockStats(blockStats.Validated.Master)},
		{Key: "total.validated_blocks.shard", Value: formatBlockStats(blockStats.Validated.Shard)},
		{Key: "start_time", Value: strconv.FormatInt(s.startedAt.Unix(), 10)},
	}

	activeGroups, err := s.activeValidatorGroups()
	if err != nil && !errors.Is(err, groups.ErrNoSnapshot) {
		return Stats{}, err
	}
	if err == nil {
		stats = append(stats, OneStat{Key: "active_validator_groups", Value: activeGroups})
	}

	return Stats{Stats: stats}, nil
}

// lastKeyBlock is the newest key block at or below block.
func lastKeyBlock(block ton.BlockIDExt, state *tlb.ShardStateUnsplit) (ton.BlockIDExt, error) {
	if state.McStateExtra == nil {
		return ton.BlockIDExt{}, errors.New("masterchain state has no extra")
	}

	var extra tlb.McStateExtra
	if err := tlb.Parse(&extra, state.McStateExtra); err != nil {
		return ton.BlockIDExt{}, fmt.Errorf("parse masterchain state extra: %w", err)
	}
	var info tlb.McStateExtraBlockInfo
	if err := tlb.Parse(&info, extra.Info); err != nil {
		return ton.BlockIDExt{}, fmt.Errorf("parse masterchain state info: %w", err)
	}
	if info.AfterKeyBlock {
		return block, nil
	}
	if info.LastKeyBlock == nil {
		return ton.BlockIDExt{}, errors.New("masterchain state has no key block")
	}

	return ton.BlockIDExt{
		Workchain: block.Workchain,
		Shard:     block.Shard,
		SeqNo:     info.LastKeyBlock.SeqNo,
		RootHash:  info.LastKeyBlock.RootHash,
		FileHash:  info.LastKeyBlock.FileHash,
	}, nil
}

// activeValidatorGroups counts the running groups one of the local permanent
// keys is a validator of.
func (s *Server) activeValidatorGroups() (string, error) {
	snapshot, err := s.groups.Snapshot()
	if err != nil {
		return "", err
	}

	local := make(map[[32]byte]struct{})
	for _, key := range s.keys.Entries() {
		if key.Permanent {
			local[key.ID] = struct{}{}
		}
	}

	master, shard := 0, 0
	for i := range snapshot.Active {
		group := &snapshot.Active[i]
		isLocal := slices.ContainsFunc(group.Validators, func(validator groups.Validator) bool {
			_, exists := local[validator.PublicKeyHash]

			return exists
		})
		if !isLocal || !snapshot.Ready || !snapshot.LifecycleEnabled {
			continue
		}

		if group.Shard.IsMasterchain() {
			master++
		} else {
			shard++
		}
	}

	return fmt.Sprintf("master:%d shard:%d", master, shard), nil
}

func formatBlockStats(counter blockstats.Counter) string {
	return "ok:" + strconv.FormatUint(counter.OK, 10) + " error:" + strconv.FormatUint(counter.Error, 10)
}

func formatBlockID(block ton.BlockIDExt) (string, error) {
	if len(block.RootHash) != 32 {
		return "", fmt.Errorf("masterchain root hash must be 32 bytes, got %d", len(block.RootHash))
	}
	if len(block.FileHash) != 32 {
		return "", fmt.Errorf("masterchain file hash must be 32 bytes, got %d", len(block.FileHash))
	}

	return fmt.Sprintf(
		"(%d,%016x,%d):%s:%s",
		block.Workchain,
		uint64(block.Shard),
		block.SeqNo,
		hex.EncodeToString(block.RootHash),
		hex.EncodeToString(block.FileHash),
	), nil
}
