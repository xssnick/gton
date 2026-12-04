package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/xssnick/gton/genesis"
	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func makeRegistryState(args []string, stderr io.Writer) error {
	flags := flag.NewFlagSet("make-registry-state", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var input, output string
	flags.StringVar(&input, "input-json", "", "input registryState.state JSON file")
	flags.StringVar(&input, "i", "", "input registryState.state JSON file")
	flags.StringVar(&output, "output-boc", "", "output registry storage BOC")
	flags.StringVar(&output, "o", "", "output registry storage BOC")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || input == "" || output == "" {
		return fmt.Errorf("usage: make-registry-state -i nodes.json -o state.boc")
	}

	raw, err := os.ReadFile(input)
	if err != nil {
		return err
	}
	root, err := genesis.BuildValidatorRegistryState(raw)
	if err != nil {
		return err
	}
	dir := filepath.Dir(output)
	outputFile, err := os.CreateTemp(dir, ".registry-state-*")
	if err != nil {
		return err
	}
	defer os.Remove(outputFile.Name())
	// TON std_boc_serialize defaults to mode 0.
	if err = cell.WriteBOCWithOptions(outputFile, []*cell.Cell{root}, cell.BOCSerializeOptions{}); err == nil {
		err = outputFile.Sync()
	}
	if err = errors.Join(err, outputFile.Close()); err != nil {
		return err
	}
	if err = os.Rename(outputFile.Name(), output); err != nil {
		return err
	}
	return storage.SyncDir(dir)
}
