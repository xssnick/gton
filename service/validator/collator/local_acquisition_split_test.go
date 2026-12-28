package collator

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/xssnick/gton/service/validator/groups"
)

type splitWindowTestCase struct {
	name        string
	wallTime    int64
	masterTime  uint32
	predecessor uint32
	version     uint32
	slotMS      int64
	wantMS      uint64
	wantSplit   bool
	wantError   bool
}

func TestApplyBeforeSplitWindowTiming(t *testing.T) {
	target := groups.ShardID{Workchain: 0, Shard: math.MinInt64}
	registered := []groups.ShardDescription{{
		Shard: target,
		FSM:   groups.ShardFSM{Kind: groups.ShardFSMSplit, UTime: 100, Interval: 20},
	}}

	tests := []splitWindowTestCase{
		{
			name: "slot alone cannot trigger split", wallTime: 99, masterTime: 99, version: 19,
			slotMS: 100_123, wantMS: 100_123,
		},
		{
			name: "wall time triggers and raises lagging slot", wallTime: 100, masterTime: 98, version: 19,
			slotMS: 99_999, wantMS: 100_000, wantSplit: true,
		},
		{
			name: "masterchain time triggers split", wallTime: 99, masterTime: 100, version: 13,
			slotMS: 99_500, wantMS: 100_000, wantSplit: true,
		},
		{
			name: "pre-v13 adds no extra second to FSM start", wallTime: 100, masterTime: 98, version: 12,
			slotMS: 99_750, wantMS: 100_000, wantSplit: true,
		},
		{
			name: "pre-v13 still advances past predecessor", wallTime: 100, masterTime: 99, predecessor: 101, version: 12,
			slotMS: 99_750, wantMS: 102_000, wantSplit: true,
		},
		{
			name: "slot within start second keeps milliseconds", wallTime: 100, masterTime: 99, version: 19,
			slotMS: 100_001, wantMS: 100_001, wantSplit: true,
		},
		{
			name: "last trigger and block seconds are inclusive", wallTime: 106, masterTime: 99, version: 19,
			slotMS: 109_999, wantMS: 109_999, wantSplit: true,
		},
		{
			name: "thirteen seconds left by wall clock", wallTime: 107, masterTime: 100, version: 19,
			slotMS: 100_300, wantMS: 100_300,
		},
		{
			name: "thirteen seconds left by masterchain", wallTime: 100, masterTime: 107, version: 19,
			slotMS: 100_300, wantMS: 107_000,
		},
		{
			name: "late slot fails selected split", wallTime: 100, masterTime: 99, version: 19,
			slotMS: 110_000, wantError: true,
		},
		{
			name: "late predecessor fails selected split", wallTime: 100, masterTime: 99, predecessor: 109, version: 12,
			slotMS: 100_001, wantError: true,
		},
		{
			name: "late slot outside trigger is unrestricted", wallTime: 108, masterTime: 99, version: 19,
			slotMS: 110_001, wantMS: 110_001,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			header, err := headerParamsAt(time.UnixMilli(test.slotMS))
			if err != nil {
				t.Fatal(err)
			}
			header, err = clampLocalHeaderTime(header, test.version, max(test.masterTime, test.predecessor))
			if err != nil {
				t.Fatal(err)
			}

			beforeSplit, err := applyBeforeSplitWindow(&header, test.masterTime, time.Unix(test.wallTime, 0), target, registered)
			if test.wantError {
				if !errors.Is(err, ErrInvalidInput) {
					t.Fatalf("error = %v, want ErrInvalidInput", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := HeaderParams{GenUtime: uint32(test.wantMS / 1000), GenUtimeMS: test.wantMS}
			if beforeSplit != test.wantSplit || header != want {
				t.Fatalf("before_split = %t, header = %+v, want %t and %+v", beforeSplit, header, test.wantSplit, want)
			}
		})
	}
}

type splitRegistrationTestCase struct {
	name       string
	target     groups.ShardID
	registered []groups.ShardDescription
	wantSplit  bool
	wantError  bool
}

func TestApplyBeforeSplitWindowRegistration(t *testing.T) {
	target := groups.ShardID{Workchain: 0, Shard: math.MinInt64}
	split := groups.ShardDescription{
		Shard: target,
		FSM:   groups.ShardFSM{Kind: groups.ShardFSMSplit, UTime: 100, Interval: 20},
	}
	merge := split
	merge.FSM.Kind = groups.ShardFSMMerge
	alreadySplitting := split
	alreadySplitting.BeforeSplit = true
	alreadyMerging := split
	alreadyMerging.BeforeMerge = true
	maxDepth := split
	maxDepth.Shard.Shard = 8
	invalid := split
	invalid.Shard.Shard = 0
	overflow := split
	overflow.FSM.UTime = math.MaxUint32 - 19

	tests := []splitRegistrationTestCase{
		{name: "inherited FSM needs no current workchain policy", target: target, registered: []groups.ShardDescription{split}, wantSplit: true},
		{name: "no registration", target: target},
		{name: "two predecessors", target: target, registered: []groups.ShardDescription{split, merge}},
		{name: "merge announcement", target: target, registered: []groups.ShardDescription{merge}},
		{name: "different registered shard", target: target, registered: []groups.ShardDescription{maxDepth}},
		{name: "already before split", target: target, registered: []groups.ShardDescription{alreadySplitting}},
		{name: "already before merge", target: target, registered: []groups.ShardDescription{alreadyMerging}},
		{name: "maximum canonical depth", target: maxDepth.Shard, registered: []groups.ShardDescription{maxDepth}},
		{name: "invalid shard encoding", target: invalid.Shard, registered: []groups.ShardDescription{invalid}, wantError: true},
		{name: "interval end overflows", target: target, registered: []groups.ShardDescription{overflow}, wantError: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			header := HeaderParams{GenUtime: 100, GenUtimeMS: 100_000}
			got, err := applyBeforeSplitWindow(&header, 100, time.Unix(100, 0), test.target, test.registered)
			if test.wantError {
				if !errors.Is(err, ErrInvalidInput) {
					t.Fatalf("error = %v, want ErrInvalidInput", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != test.wantSplit {
				t.Fatalf("before_split = %t, want %t", got, test.wantSplit)
			}
		})
	}
}
