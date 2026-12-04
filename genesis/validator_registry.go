// Validator registry genesis data uses the registryState.state JSON format from ton_api.tl.
package genesis

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"math/bits"
	"strconv"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

type registryStateNode struct {
	ADNLID string      `json:"adnl_id"`
	Roles  json.Number `json:"roles"`
}

type registryStateInput struct {
	Nodes []registryStateNode `json:"nodes"`
}

// BuildValidatorRegistryState constructs the v2 contract data accepted by
// make-registry-state. TL's signed int32 role field represents a uint32 mask.
func BuildValidatorRegistryState(raw []byte) (*cell.Cell, error) {
	var input *registryStateInput
	if err := json.Unmarshal(raw, &input); err != nil {
		return nil, fmt.Errorf("decode registryState.state: %w", err)
	}
	if input == nil {
		return nil, fmt.Errorf("expected a registryState.state object")
	}
	if uint64(len(input.Nodes)) > math.MaxUint32 {
		return nil, fmt.Errorf("registry node count exceeds uint32")
	}

	nodes := cell.NewDict(256)
	var counts [32]uint32
	for i, node := range input.Nodes {
		id, err := base64.StdEncoding.Strict().DecodeString(node.ADNLID)
		if len(node.ADNLID) != 44 || err != nil || len(id) != 32 {
			return nil, fmt.Errorf("node %d requires a base64-encoded 256-bit ADNL ID", i)
		}
		var roles uint32
		if node.Roles != "" {
			signed, err := strconv.ParseInt(string(node.Roles), 10, 32)
			if err != nil {
				return nil, fmt.Errorf("node %d roles: %w", i, err)
			}
			roles = uint32(signed)
		}
		record, err := tlb.ToCell(&tlb.ValidatorRegistryNode{Roles: roles})
		if err != nil {
			return nil, err
		}
		inserted, err := nodes.SetBuilderByBytesKeyWithMode(id, record.ToBuilder(), cell.DictSetModeAdd)
		if err != nil {
			return nil, err
		}
		if !inserted {
			return nil, fmt.Errorf("duplicate ADNL ID %x", id)
		}
		for mask := roles; mask != 0; mask &= mask - 1 {
			counts[bits.TrailingZeros32(mask)]++
		}
	}

	countByRole := cell.NewDict(5)
	for role, count := range counts {
		if count != 0 {
			if err := countByRole.SetBuilderByUintKey(uint64(role), cell.BeginCell().MustStoreUInt(uint64(count), 32)); err != nil {
				return nil, err
			}
		}
	}
	emptySets, err := tlb.ToCell(&tlb.ValidatorRegistryValidatorSets{})
	if err != nil {
		return nil, err
	}
	extra, err := tlb.ToCell(&tlb.ValidatorRegistryStorageExtra{NodesCountByRole: countByRole, CurrentValidatorSets: emptySets})
	if err != nil {
		return nil, err
	}
	return tlb.ToCell(&tlb.ValidatorRegistryStorageV2{
		Nodes: nodes, Extra: extra, LastValidatorSetUpdateSeqno: math.MaxUint32,
	})
}
