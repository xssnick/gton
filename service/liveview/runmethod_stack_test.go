package liveview

import (
	"errors"
	"math/big"
	"testing"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/tuple"
	vmcore "github.com/xssnick/tonutils-go/tvm/vm"
)

func TestRunMethodStackValuesLimitsSharedTuples(t *testing.T) {
	stackWithLevels := func(levels int) *vmcore.Stack {
		value := tuple.NewTupleValue(big.NewInt(1))
		for range levels {
			value = tuple.NewTupleValue(value, value)
		}

		stack := vmcore.NewStack()
		if err := stack.PushTuple(value); err != nil {
			t.Fatal(err)
		}
		if err := stack.PushInt(big.NewInt(7)); err != nil {
			t.Fatal(err)
		}
		return stack
	}

	values, err := RunMethodStackValues(stackWithLevels(6))
	if err != nil {
		t.Fatal(err)
	}
	if len(values) != 2 || values[0].(*big.Int).Int64() != 7 {
		t.Fatalf("values = %v, want the top of the stack first", values)
	}

	if _, err = RunMethodStackValues(stackWithLevels(12)); !errors.Is(err, tlb.ErrStackEncodeLimit) {
		t.Fatalf("error = %v, want %v", err, tlb.ErrStackEncodeLimit)
	}
}
