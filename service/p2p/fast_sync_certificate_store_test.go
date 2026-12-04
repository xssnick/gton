package p2p

import (
	"bytes"
	"context"
	"sync"

	"github.com/xssnick/gton/service/storage"
)

type fastSyncCertificateTestStorage struct {
	mx        sync.Mutex
	snapshot  []byte
	loadErr   error
	saveErr   error
	deleteErr error
	saves     int
	deletes   int
}

func (s *fastSyncCertificateTestStorage) SaveFastSyncCertificateSnapshot(
	ctx context.Context,
	snapshot []byte,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mx.Lock()
	defer s.mx.Unlock()
	if s.saveErr != nil {
		return s.saveErr
	}
	s.snapshot = bytes.Clone(snapshot)
	s.saves++
	return nil
}

func (s *fastSyncCertificateTestStorage) FastSyncCertificateSnapshot(
	ctx context.Context,
) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mx.Lock()
	defer s.mx.Unlock()
	if s.loadErr != nil {
		return nil, s.loadErr
	}
	if s.snapshot == nil {
		return nil, storage.ErrNotFound
	}
	return bytes.Clone(s.snapshot), nil
}

func (s *fastSyncCertificateTestStorage) DeleteFastSyncCertificateSnapshot(
	ctx context.Context,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mx.Lock()
	defer s.mx.Unlock()
	if s.deleteErr != nil {
		return s.deleteErr
	}
	s.snapshot = nil
	s.deletes++
	return nil
}
