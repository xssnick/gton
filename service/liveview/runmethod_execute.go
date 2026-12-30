package liveview

import (
	"fmt"
	"math/big"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm"
	"github.com/xssnick/tonutils-go/tvm/cell"
	"github.com/xssnick/tonutils-go/tvm/tuple"
	vmcore "github.com/xssnick/tonutils-go/tvm/vm"
)

const RunMethodGasLimit int64 = 300000

// RunMethodStackOps bounds the serialization of a get-method's parameters and,
// separately, of its c7 and result stack together, as FakeVmStateLimits does in
// the reference lite server.
const RunMethodStackOps = 1000

type RunMethodSource struct {
	Master      ton.BlockIDExt
	MasterState *cell.Cell
	View        *BlockView
}

type RunMethodRequest struct {
	Source      RunMethodSource
	Address     *address.Address
	AccountRoot *cell.Cell
	Stack       *vmcore.Stack
	Now         uint32
	LT          uint64
	Proof       bool
}

type RunMethodExecutionResult struct {
	Result *tvm.ExecutionResult
	C7     tuple.Tuple
	Stack  []any
}

func CanRunMethod(account *tlb.AccountState) bool {
	return account != nil && account.IsValid && account.Status == tlb.AccountStatusActive &&
		account.StateInit != nil && account.StateInit.Code != nil
}

// NewRunMethodStack pushes methodID as the signed long it is in the TL scheme.
func NewRunMethodStack(methodID uint64, values []any) (*vmcore.Stack, error) {
	stack := vmcore.NewStack()
	for _, value := range values {
		if err := stack.PushAny(RunMethodStackValueToVM(value)); err != nil {
			return nil, err
		}
	}
	if err := stack.PushInt(big.NewInt(int64(methodID))); err != nil {
		return nil, err
	}
	return stack, nil
}

func RunMethodStackValueToVM(value any) any {
	switch v := value.(type) {
	case []any:
		values := make([]any, len(v))
		for i := range v {
			values[i] = RunMethodStackValueToVM(v[i])
		}
		return tuple.NewTupleValue(values...)
	case tlb.StackNaN:
		return vmcore.NaN{}
	case *tlb.StackNaN:
		return vmcore.NaN{}
	default:
		return value
	}
}

// RunMethodStackValues lists a result stack from the top. Tuples are shared by
// pointer in the VM but every consumer expands them once per path, so a result
// the reference lite server refuses to serialize is refused here too.
func RunMethodStackValues(stack *vmcore.Stack) ([]any, error) {
	if stack == nil {
		return nil, nil
	}

	if _, err := tlb.NewStackEncoder(RunMethodStackOps).EncodeStack(stack); err != nil {
		return nil, err
	}

	values := make([]any, 0, stack.Len())
	for i := 0; i < stack.Len(); i++ {
		value, err := stack.Get(i)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, nil
}

func ExecuteRunMethod(vm *tvm.TVM, account tlb.AccountState, req RunMethodRequest) (RunMethodExecutionResult, error) {
	view := req.Source.View
	addr := req.Address
	accountRoot := req.AccountRoot
	stack := req.Stack
	now := req.Now
	lt := req.LT
	proof := req.Proof
	stateInit := account.StateInit
	code := stateInit.Code
	data := stateInit.Data

	config, err := runMethodExecutionConfig(req.Source, now, code)
	if err != nil {
		return RunMethodExecutionResult{}, fmt.Errorf("load masterchain config: %w", err)
	}

	// In proof mode the TVM takes them from the account root itself. Since
	// version 15 an account's private libraries are not visible to its code.
	var accountLibs *cell.Dictionary
	if !proof && config.Prepared.GlobalVersion() < 15 {
		accountLibs = stateInit.Lib
	}

	var libraries []*cell.Cell
	if view != nil {
		libraries, err = view.RunMethodLibraries(accountLibs)
	} else {
		libraries, err = RunMethodLibraries(req.Source.MasterState, accountLibs)
	}
	if err != nil {
		return RunMethodExecutionResult{}, fmt.Errorf("load libraries: %w", err)
	}

	c7, err := RunMethodC7(RunMethodC7Config{
		Address:     addr,
		Code:        code,
		ConfigRoot:  config.Root,
		HasConfig:   config.Present,
		PrevBlocks:  config.PrevBlocks,
		Unpacked:    config.Unpacked,
		Precompiled: config.Precompiled,
		Now:         now,
		LT:          lt,
		Balance:     AccountBalanceTuple(account),
		DuePayment:  AccountDuePayment(account),
	})
	if err != nil {
		return RunMethodExecutionResult{}, fmt.Errorf("create c7: %w", err)
	}

	execConfig := tvm.ExecutionConfig{
		Libraries: libraries,
		Config:    config.Prepared,
	}

	if proof {
		execConfig.AccountRoot = accountRoot
		code = nil
		data = nil
	}

	execResult, err := vm.ExecuteGetMethod(
		code,
		data,
		c7,
		vmcore.GasWithLimit(RunMethodGasLimit),
		stack,
		execConfig,
	)
	if err != nil {
		return RunMethodExecutionResult{}, fmt.Errorf("execute get method: %w", err)
	}
	return RunMethodExecutionResult{
		Result: execResult,
		C7:     c7,
	}, nil
}

func runMethodExecutionConfig(source RunMethodSource, now uint32, code *cell.Cell) (RunMethodConfigInfo, error) {
	if source.View != nil {
		return source.View.RunMethodConfig(now, code)
	}
	return RunMethodConfig(source.Master, source.MasterState, now, code)
}

func RunMethodInactiveAccountProof(vm *tvm.TVM, source RunMethodSource, now uint32, accountRoot *cell.Cell) (*cell.Cell, error) {
	config, err := runMethodExecutionConfig(source, now, nil)
	if err != nil {
		return nil, fmt.Errorf("load masterchain config: %w", err)
	}

	res, err := vm.ExecuteGetMethod(
		nil,
		nil,
		tuple.Tuple{},
		vmcore.GasWithLimit(RunMethodGasLimit),
		vmcore.NewStack(),
		tvm.ExecutionConfig{
			AccountRoot: accountRoot,
			Config:      config.Prepared,
		},
	)
	if err != nil {
		return nil, err
	}
	return res.Proof, nil
}
