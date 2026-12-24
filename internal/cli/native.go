package cli

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"

	"github.com/spf13/cobra"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/withObsrvr/stellar-ingest/internal/app"
	"github.com/withObsrvr/stellar-ingest/internal/exit"
)

func newNativeCommand(out io.Writer) *cobra.Command {
	var req app.NativeRangeRequest
	var networkName, sourceHash, endHash string
	cmd := &cobra.Command{
		Use:   "extract-native",
		Short: "Write a verified local range of nine native Bronze datasets",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			switch networkName {
			case "mainnet":
				req.NetworkPassphrase = network.PublicNetworkPassphrase
			case "testnet":
				req.NetworkPassphrase = network.TestNetworkPassphrase
			default:
				return exit.Wrap(exit.Usage, fmt.Errorf("--network must be mainnet or testnet"))
			}
			if req.Start == 0 || req.End < req.Start || req.End/10000 != req.Start/10000 {
				return exit.Wrap(exit.Usage, fmt.Errorf("--start and --end must be within one 10,000-ledger bucket"))
			}
			for _, anchor := range []struct {
				name   string
				input  string
				output []byte
			}{
				{"source-sha256", sourceHash, req.SourceDigest[:]},
				{"end-ledger-hash", endHash, req.EndHash[:]},
			} {
				raw, err := hex.DecodeString(anchor.input)
				if err != nil || len(raw) != len(anchor.output) {
					return exit.Wrap(exit.Usage, fmt.Errorf("--%s must encode 32 bytes as hex", anchor.name))
				}
				copy(anchor.output, raw)
			}
			result, err := app.ExtractNativeRange(cmd.Context(), req)
			if err != nil {
				return err
			}
			return json.NewEncoder(out).Encode(result)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&req.File, "input", "", "File containing consecutive bare LedgerCloseMeta XDR records")
	flags.StringVar(&req.OutputDir, "output-dir", "", "Directory for verified Parquet and the local manifest")
	flags.StringVar(&req.DuckLakeExtension, "ducklake-extension", "", "Verify exact readback in a private catalog using this local DuckLake extension file")
	flags.StringVar(&networkName, "network", "", "Source network (mainnet or testnet)")
	flags.StringVar(&req.Epoch, "epoch", "", "Verified source chain epoch")
	flags.Uint32Var(&req.Start, "start", 0, "First ledger sequence, inclusive")
	flags.Uint32Var(&req.End, "end", 0, "Last ledger sequence, inclusive")
	flags.StringVar(&sourceHash, "source-sha256", "", "Expected SHA-256 from the source manifest")
	flags.StringVar(&endHash, "end-ledger-hash", "", "Expected ending ledger hash from the source manifest")
	for _, name := range []string{"input", "output-dir", "network", "epoch", "start", "end", "source-sha256", "end-ledger-hash"} {
		_ = cmd.MarkFlagRequired(name)
	}
	return cmd
}
