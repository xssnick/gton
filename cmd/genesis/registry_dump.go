package main

import (
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/xssnick/gton/service/registry"
	adnladdr "github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func readRegistryBOC(path string, value any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	root, err := cell.FromBOC(data)
	if err != nil {
		return err
	}
	s, err := root.BeginParse()
	if err != nil {
		return err
	}
	if err := tlb.LoadFromCell(value, s); err != nil {
		return err
	}
	if s.BitsLeft() != 0 || s.RefsNum() != 0 {
		return fmt.Errorf("trailing data in %s", path)
	}
	return nil
}

func registryRoles(mask uint32) string {
	names := make([]string, 0, 2)
	if mask&registry.RoleCollator != 0 {
		names = append(names, "collator")
	}
	if mask&registry.RoleProtectedOverlay != 0 {
		names = append(names, "protected-overlay")
	}
	if len(names) == 0 {
		return strconv.FormatUint(uint64(mask), 10)
	}
	return fmt.Sprintf("%d (%s)", mask, strings.Join(names, ", "))
}

func dumpValidatorRegistry(args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("dump-validator-registry", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var input, config string
	flags.StringVar(&input, "input-boc", "", "role-based registry account data BOC")
	flags.StringVar(&input, "i", "", "role-based registry account data BOC")
	flags.StringVar(&config, "config-boc", "", "optional masterchain config parameter 46 BOC")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || input == "" {
		return fmt.Errorf("usage: dump-validator-registry -i storage.boc [--config-boc config46.boc]")
	}

	var out strings.Builder
	if config != "" {
		var cfg tlb.ValidatorRegistryConfig
		if err := readRegistryBOC(config, &cfg); err != nil {
			return err
		}
		switch c := cfg.Config.(type) {
		case tlb.ValidatorRegistryConfigV1:
			fmt.Fprintf(&out, "Registry -1:%x, max_collators_per_validator=%d\n", c.ContractAddress, c.MaxCollatorsPerValidator)
		case tlb.ValidatorRegistryConfigV2:
			fmt.Fprintf(&out, "Registry -1:%x, voting_timeout=%d voting_price=%s TON node_update_period=%d\n",
				c.ContractAddress, c.VotingTimeout, c.VotingPrice.String(), c.NodeUpdatePeriod)
			if err := c.Roles.ForEachBorrowed(false, false, func(item cell.DictItemView) error {
				index, err := item.Key.LoadUInt(5)
				if err != nil {
					return err
				}
				var role tlb.ValidatorRegistryRoleConfig
				if err := tlb.LoadFromCell(&role, &item.Value); err != nil {
					return err
				}
				fmt.Fprintf(&out, "  role=%s threshold_add=%d threshold_remove=%d max_nodes=%d\n",
					registryRoles(1<<index), role.ThresholdAdd, role.ThresholdRemove, role.MaxNodes)
				return nil
			}); err != nil {
				return err
			}
		}
	}

	var storage tlb.ValidatorRegistryStorageV2
	if err := readRegistryBOC(input, &storage); err != nil {
		return err
	}
	fmt.Fprintf(&out, "Last validator set update seqno: %d\nNodes:\n", storage.LastValidatorSetUpdateSeqno)
	err := storage.Nodes.ForEachBorrowed(false, false, func(item cell.DictItemView) error {
		id, err := item.Key.LoadSlice(256)
		if err != nil {
			return err
		}
		var node tlb.ValidatorRegistryNode
		if err := tlb.LoadFromCell(&node, &item.Value); err != nil {
			return fmt.Errorf("decode node %x: %w", id, err)
		}
		fmt.Fprintf(&out, "  %x is_validator=%d roles=%s\n", id, node.IsValidator, registryRoles(node.Roles))
		if node.ADNLNode != nil {
			info, err := registry.DecodeADNLNode([32]byte(id), node.ADNLNode)
			if err != nil {
				fmt.Fprintf(&out, "    Bad address list: %v\n", err)
				return nil
			}
			for _, endpoint := range info.AddrList.Addresses {
				transport := "adnl"
				switch endpoint.(type) {
				case adnladdr.QUIC, *adnladdr.QUIC:
					transport = "quic"
				}
				if ip := adnladdr.IPValue(endpoint); ip != nil {
					fmt.Fprintf(&out, "    %s:%s\n", transport, net.JoinHostPort(ip.String(), strconv.Itoa(int(adnladdr.PortValue(endpoint)))))
				} else {
					fmt.Fprintf(&out, "    %T\n", endpoint)
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	out.WriteString("Votings:\n")
	err = storage.Votings.ForEachBorrowed(false, false, func(item cell.DictItemView) error {
		id, err := item.Key.LoadSlice(256)
		if err != nil {
			return err
		}
		add, err := item.Key.LoadUInt(32)
		if err != nil {
			return err
		}
		remove, err := item.Key.LoadUInt(32)
		if err != nil {
			return err
		}
		var vote tlb.ValidatorRegistryVoting
		if err := tlb.LoadFromCell(&vote, &item.Value); err != nil {
			return err
		}
		var set tlb.ValidatorSetExt
		if err := tlb.Parse(&set, vote.ValidatorSet); err != nil {
			return err
		}
		fmt.Fprintf(&out, "  %x roles_add=%s roles_remove=%s reverse=%t ends_at=%d voted_weight=%d required_weight=%d total_weight=%d\n",
			id, registryRoles(uint32(add)), registryRoles(uint32(remove)), vote.IsReverse,
			vote.EndsAt, vote.VotedWeight, vote.RequiredWeight, set.TotalWeight)
		return nil
	})
	if err != nil {
		return err
	}
	_, err = io.WriteString(stdout, out.String())
	return err
}
