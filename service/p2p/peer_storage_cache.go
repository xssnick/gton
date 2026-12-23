package p2p

import (
	"github.com/xssnick/gton/service/storage"
)

func (n *Node) SetBlockCacheObserver(observer BlockCacheObserver) {
	n.blockCacheObserver = observer
}

func (n *Node) nonfinalBlockCacheEnabled() bool {
	return n.blockCacheObserver != nil && n.blockCacheObserver.NonfinalBlockCacheEnabled()
}

func (n *Node) publishNonfinalDownloadedBlock(downloaded *DownloadedBlock, kind storage.LiveBlockNonfinalKind) {
	if !n.nonfinalBlockCacheEnabled() {
		return
	}
	if downloaded.ID.Workchain == -1 && downloaded.ID.Shard == topShard {
		return
	}

	if err := n.blockCacheObserver.PublishNonfinalBlockArtifacts(storage.LiveBlockArtifacts{
		Block:     downloaded.ID,
		Root:      downloaded.Block,
		BlockData: downloaded.BlockBOC,
		Meta:      downloaded.Meta,
		// Extracted at broadcast/download decode; carrying it over lets the
		// non-final store skip re-parsing the block. Every block published
		// here is covered by a verified certificate (kind), so the store
		// takes the update as the block spells it.
		StateUpdate: downloaded.StateUpdate,
	}, kind); err != nil {
		n.log.Debug().
			Err(err).
			Str("block", downloaded.BlockRef()).
			Msg("skip non-final live block cache update")
	}
}
