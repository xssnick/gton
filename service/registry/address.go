package registry

import (
	"bytes"
	"crypto/ed25519"
	"errors"
	"fmt"

	"github.com/xssnick/tonutils-go/adnl"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func DecodeADNLNode(id [32]byte, record *cell.Cell) (*adnl.NodeInfo, error) {
	var s cell.Slice
	if err := record.BeginParseInto(&s); err != nil {
		return nil, err
	}
	if s.RefsNum() != 0 || s.BitsLeft()%8 != 0 {
		return nil, errors.New("invalid registry ADNL node cell")
	}
	data, err := s.LoadSlice(s.BitsLeft())
	if err != nil {
		return nil, err
	}
	var info adnl.NodeInfo
	rest, err := tl.Parse(&info, data, true)
	if err != nil {
		return nil, err
	}
	if len(rest) != 0 {
		return nil, errors.New("trailing data in registry ADNL node")
	}
	key, ok := info.ID.(keys.PublicKeyED25519)
	if !ok || len(key.Key) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("unexpected ADNL public key type %T", info.ID)
	}
	hash, err := tl.Hash(key)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(hash, id[:]) {
		return nil, errors.New("registry ADNL node identity differs from its dictionary key")
	}
	info.AddrList.ReinitDate = 0
	return &info, nil
}
