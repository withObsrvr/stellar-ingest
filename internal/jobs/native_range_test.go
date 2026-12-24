package jobs

import (
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/stellar/go-stellar-sdk/network"
	"github.com/withObsrvr/stellar-ingest/internal/adapters"
	"github.com/withObsrvr/stellar-ingest/internal/fixtures"
)

func TestNativeRangeParquet(t *testing.T) {
	for _, name := range []string{"pubnet-genesis-p1", "pubnet-classic-p19", "pubnet-auto-restore-p25", "pubnet-soroban-p29", "pubnet-state-eviction-p23"} {
		t.Run(name, func(t *testing.T) {
			fixture, _ := fixtures.LoadMeta(t, name)
			root := t.TempDir()
			file := fixtures.Materialize(t, filepath.Join("..", "..", "testdata", "fixtures", name), root)
			req := NativeRangeRequest{
				DuckLakeExtension: os.Getenv("NATIVE_TEST_DUCKLAKE_EXTENSION"),
				File:              file, OutputDir: filepath.Join(root, "bronze"), NetworkPassphrase: network.PublicNetworkPassphrase,
				Epoch: "pubnet", Start: fixture.StartLedger, End: fixture.EndLedger,
			}
			if _, err := hex.Decode(req.SourceDigest[:], []byte(fixture.SHA256)); err != nil {
				t.Fatal(err)
			}
			input, err := os.Open(file)
			if err != nil {
				t.Fatal(err)
			}
			defer input.Close()
			reader := adapters.NewNativeFileReader(input)
			for seq := req.Start; seq <= req.End; seq++ {
				_, header, err := reader.Next()
				if err != nil {
					t.Fatal(err)
				}
				req.EndHash = header.Hash
			}
			result, err := BuildNativeRange(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Artifacts) != 9 || result.Artifacts["ledgers_v1"].Rows != uint64(fixture.LedgerCount) {
				t.Fatalf("invalid range result: %+v", result)
			}
			wantNonzero := map[string]string{
				"pubnet-classic-p19":        "trade_claims_v1",
				"pubnet-auto-restore-p25":   "restorations_v1",
				"pubnet-soroban-p29":        "contract_events_v1",
				"pubnet-state-eviction-p23": "evictions_v1",
			}
			if dataset := wantNonzero[name]; dataset != "" && result.Artifacts[dataset].Rows == 0 {
				t.Fatalf("%s has no %s rows", name, dataset)
			}
			if _, err := BuildNativeRange(context.Background(), req); err != nil {
				t.Fatalf("resume verified artifacts: %v", err)
			}
			if err := os.WriteFile(filepath.Join(req.OutputDir, "transactions_v1.parquet"), nil, 0644); err != nil {
				t.Fatal(err)
			}
			if _, err := BuildNativeRange(context.Background(), req); err == nil {
				t.Fatal("resume accepted corrupt Parquet")
			}
			if name == "pubnet-genesis-p1" {
				req.OutputDir = filepath.Join(root, "wrong-source")
				req.SourceDigest[0] ^= 1
				if _, err := BuildNativeRange(context.Background(), req); err == nil {
					t.Fatal("accepted source with mismatched file digest")
				}
				if _, err := os.Stat(req.OutputDir); !os.IsNotExist(err) {
					t.Fatalf("failed attempt exposed an output directory: %v", err)
				}
			}
		})
	}
}
