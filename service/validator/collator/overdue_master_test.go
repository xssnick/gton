package collator

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/validator/msgpool"
	"github.com/xssnick/gton/service/validator/simplex"
)

func TestOverdueMasterSkipsFollowTheReferenceRule(t *testing.T) {
	const (
		lifetime = uint32(200)
		previous = uint32(1_000) // the period ends at 1200
	)
	type overdueCase struct {
		name                    string
		now                     uint32
		tops, externals         uint16
		skipTops, skipExternals bool
	}
	for _, test := range []overdueCase{
		{name: "on time", now: previous + 60},
		{name: "late block, both drawn", now: previous + 61, skipTops: true, skipExternals: true},
		{name: "late block, draws at the threshold", now: previous + 61, tops: 128, externals: 128},
		{name: "late block, independent draws", now: previous + 61, tops: 127, externals: 128, skipTops: true},
		{name: "rotation within its margin", now: 1_220, tops: 128, externals: 127, skipExternals: true},
		{name: "overdue rotation", now: 1_221, tops: 255, externals: 256, skipTops: true},
		{name: "only the low ten bits are drawn", now: 1_221, tops: 0xfc00, externals: 0xfd00, skipTops: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			draw := [4]byte{byte(test.tops >> 8), byte(test.tops), byte(test.externals >> 8), byte(test.externals)}
			skipTops, skipExternals := overdueMasterSkips(draw, previous, test.now, lifetime)
			if skipTops != test.skipTops || skipExternals != test.skipExternals {
				t.Fatalf("skips = (%t, %t), want (%t, %t)", skipTops, skipExternals, test.skipTops, test.skipExternals)
			}
		})
	}
}

type countingShardTopSource struct {
	selections int
}

func (s *countingShardTopSource) Select(context.Context, ShardTopSelection) ([]ShardTop, error) {
	s.selections++

	return nil, nil
}

func TestAcquireMasterSkipsInputsOfAnOverdueBlock(t *testing.T) {
	drawn, notDrawn := make([]byte, 4), bytes.Repeat([]byte{0xff}, 4)
	type acquisitionCase struct {
		name  string
		delay uint32
		draws [][]byte
		// skips is what each acquisition of the slot leaves out.
		skips []bool
	}
	for _, test := range []acquisitionCase{
		{name: "on time", delay: 1, draws: [][]byte{drawn}, skips: []bool{false}},
		{name: "overdue and drawn", delay: 61, draws: [][]byte{drawn}, skips: []bool{true}},
		{name: "overdue and not drawn", delay: 61, draws: [][]byte{notDrawn}, skips: []bool{false}},
		{name: "rebuild draws again", delay: 61, draws: [][]byte{notDrawn, drawn}, skips: []bool{false, true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture, shardState := localValidationMasterFixture(t)
			session := localMasterTestSession(t, fixture.request.Groups)
			pool := msgpool.New(msgpool.Config{})
			defer pool.Close()
			if err := pool.Internals().ReconcileDestinations([]msgpool.ShardIdent{targetShardIdent(session.Shard)}); err != nil {
				t.Fatal(err)
			}
			tops := &countingShardTopSource{}
			random := append(bytes.Repeat([]byte{0xee}, 32), bytes.Join(test.draws, nil)...)
			acquisition, err := NewLocalAcquisition(LocalAcquisitionOptions{
				Builder: testBuilder(),
				Store: &localValidationStore{states: []localValidationState{
					{block: fixture.request.Previous.ID, root: fixture.request.Previous.State},
					{block: fixture.oldShard, root: shardState},
				}},
				Groups:    &localAcquisitionTestGroups{snapshot: fixture.request.Groups},
				Messages:  pool,
				ShardTops: tops,
				Random:    bytes.NewReader(random),
				Semantics: testCandidateTransitionVerifier,
			})
			if err != nil {
				t.Fatal(err)
			}
			update := localValidationSessionUpdate(t, session.Session, fixture.request.Groups, fixture.request.Previous.ID)
			update.HasCurrentWindow = true
			update.CurrentWindowStartAt = time.Unix(int64(fixture.oldState.GenUTime+test.delay), 0)
			if err = acquisition.PrepareSession(t.Context(), session.Session, update); err != nil {
				t.Fatal(err)
			}
			if err = acquisition.ActivateSession(t.Context(), SessionActivation{
				SessionID:      session.ID,
				Genesis:        session.Genesis,
				MinMasterchain: session.MinMasterchain,
			}, update); err != nil {
				t.Fatal(err)
			}

			for i, skip := range test.skips {
				tops.selections = 0
				request, err := acquisition.AcquireMaster(t.Context(), BuildRequest{
					Session: session,
					Update:  update,
					Parent:  simplex.Genesis(),
				})
				if err != nil {
					t.Fatal(err)
				}
				if (tops.selections == 0) != skip || request.SkipExternals != skip {
					t.Fatalf("acquisition %d: shard top selections = %d, skip externals = %t; want inputs left out = %t",
						i, tops.selections, request.SkipExternals, skip)
				}
				if request.RandSeed != [32]byte(random[:32]) {
					t.Fatalf("acquisition %d changed the random seed of the slot", i)
				}
			}
		})
	}
}

func TestBuildMasterWithoutSkippedExternals(t *testing.T) {
	fixture := newMasterBuildFixture(t, false)
	fixture.request.SkipExternals = true
	pool := msgpool.New(msgpool.Config{})
	t.Cleanup(pool.Close)
	addReadyExternal(t, pool, address.NewAddress(0, 0xff, fixture.configAddress), 1)
	stream, err := pool.OpenExternalSnapshot(
		msgpool.ShardIdent{Workchain: address.MasterchainID, Shard: msgpool.ShardAll},
		1,
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stream.Close() })

	candidate, _, err := testBuilder().buildMasterWithReadyExternals(t.Context(), fixture.request, stream, time.Time{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.Stats.ExternalAttempts != 0 || candidate.Stats.ExternalStop != ExternalStopSkipped {
		t.Fatalf("external stats = %+v, want an untouched pool", candidate.Stats)
	}
	if len(stream.TakeReady(1)) != 1 {
		t.Fatal("the skipped external was taken from the pool")
	}
	message := tlb.ExternalMessage{
		DstAddr: address.NewAddress(0, 0xff, fixture.configAddress),
		Body:    cell.BeginCell().EndCell(),
	}
	root, err := tlb.ToCell(&message)
	if err != nil {
		t.Fatal(err)
	}
	fixture.request.Externals = []ExternalInput{externalInput(t, root)}
	candidate, err = testBuilder().BuildMaster(t.Context(), fixture.request)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.Stats.ExternalAttempts != 0 {
		t.Fatalf("external stats = %+v, want the given externals untouched", candidate.Stats)
	}
}
