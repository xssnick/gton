package p2p

import (
	"crypto/ed25519"
	"time"

	"github.com/xssnick/gton/service/registry"
	"github.com/xssnick/tonutils-go/adnl"
	"github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/keys"
)

func (n *Node) LocalRegistryIdentities() []registry.Identity {
	var ids []registry.Identity
	add := func(key ed25519.PrivateKey, gateway *adnl.Gateway, advertiseQUIC bool) {
		list := gateway.GetAddressList()
		if len(list.Addresses) == 0 {
			return
		}
		if advertiseQUIC {
			// Both transports listen on this externally advertised IPv4 address.
			// The UDP list in the ADNL gateway itself does not include the QUIC listener.
			for _, addr := range list.Addresses {
				ip := address.IPValue(addr).To4()
				if ip != nil {
					list.Addresses = append(list.Addresses, &address.QUIC{IP: ip, Port: int32(uint16(address.PortValue(addr) + 1000))})
					break
				}
			}
		}
		list.Version = int32(time.Now().Unix())
		pub := key.Public().(ed25519.PublicKey)
		ids = append(ids, registry.Identity{
			Info: adnl.NodeInfo{ID: keys.PublicKeyED25519{Key: pub}, AddrList: &list},
			Sign: func(hash []byte) []byte { return ed25519.Sign(key, hash) },
		})
	}

	add(n.privKey, n.gateway, true)
	if n.privateNetwork != nil {
		add(n.privateNetwork.privKey, n.privateNetwork.gateway, true)
	}
	if n.dhtGateway != nil {
		add(n.dhtPrivKey, n.dhtGateway, false)
	}
	return ids
}
