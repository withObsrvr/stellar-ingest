package jobs

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/withObsrvr/stellar-ingest/internal/adapters"
	"github.com/withObsrvr/stellar-ingest/internal/domain"
	"github.com/withObsrvr/stellar-ingest/internal/fixtures"
	txindex "github.com/withObsrvr/stellar-tx-index"
)

func TestOrchestratorPublishesEmptyIndexFromRealLedgerFixture(t *testing.T) {
	ledgerPath := filepath.Join("..", "..", "testdata", "fixtures", "pubnet-genesis-p1", "ledgers.xdr")
	output := t.TempDir()
	if err := os.MkdirAll(output, 0o755); err != nil {
		t.Fatal(err)
	}
	config := domain.OrchestratorConfig{
		StartLedger: 100, EndLedger: 104, NumWorkers: 1, OutputDir: output, BatchSize: 2,
		NetworkPassphrase: "Public Global Stellar Network ; September 2015", StorageType: "XDR", Bucket: ledgerPath,
		TxHashIndexEnabled: true, TxHashNetwork: "pubnet", TxHashWindowLedgers: txHashWindowLedgers,
		TxHashRunSize: 2, TxHashCatalogSecret: [32]byte{1, 2, 3},
	}
	orchestrator := NewOrchestrator(config)
	if err := orchestrator.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	indexPath := filepath.Join(orchestrator.OutputDir(), "txhash", "indexes", "index_00000000_100_104.stx")
	reader, err := txindex.Open(indexPath)
	if err != nil {
		t.Fatalf("open generated empty index: %v", err)
	}
	if got := reader.Count(); got != 0 {
		t.Fatalf("empty fixture index count = %d, want 0", got)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	manifestBytes, err := os.ReadFile(orchestrator.ManifestPath())
	if err != nil {
		t.Fatal(err)
	}
	var manifest domain.AttemptManifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatal(err)
	}
	if len(manifest.TxHashIndexes) != 1 || manifest.TxHashIndexes[0].Entries != 0 {
		t.Fatalf("manifest transaction indexes = %+v, want one empty index", manifest.TxHashIndexes)
	}
}

func TestOrchestratorIndexesRealTransactionHashesFromDecodedLedgers(t *testing.T) {
	meta, _ := fixtures.LoadMeta(t, "pubnet-classic-p19")
	ledgerPath := fixtures.Materialize(t, filepath.Join("..", "..", "testdata", "fixtures", meta.Name), t.TempDir())
	output := t.TempDir()
	if err := os.MkdirAll(output, 0o755); err != nil {
		t.Fatal(err)
	}
	secret := [32]byte{9, 8, 7, 6}
	config := domain.OrchestratorConfig{
		StartLedger: meta.StartLedger, EndLedger: meta.EndLedger, NumWorkers: 2,
		OutputDir: output, BatchSize: 4, NetworkPassphrase: meta.NetworkPassphrase,
		StorageType: "XDR", Bucket: ledgerPath, TxHashIndexEnabled: true,
		TxHashNetwork: "pubnet", TxHashCatalogSecret: secret,
		TxHashWindowLedgers: txHashWindowLedgers, TxHashRunSize: 100,
	}
	orchestrator := NewOrchestrator(config)
	if err := orchestrator.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	manifestBytes, err := os.ReadFile(orchestrator.ManifestPath())
	if err != nil {
		t.Fatal(err)
	}
	var attempt domain.AttemptManifest
	if err := json.Unmarshal(manifestBytes, &attempt); err != nil {
		t.Fatal(err)
	}
	readers := make(map[uint32]*txindex.Reader, len(attempt.TxHashIndexes))
	defer func() {
		for _, reader := range readers {
			_ = reader.Close()
		}
	}()
	for _, artifact := range attempt.TxHashIndexes {
		reader, err := txindex.Open(filepath.Join(orchestrator.OutputDir(), artifact.Path))
		if err != nil {
			t.Fatalf("open index artifact %+v: %v", artifact, err)
		}
		readers[artifact.IndexID] = reader
	}
	source, err := adapters.NewXDRStreamSource(ledgerPath, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	var expected uint64
	for item := range source.StreamRange(context.Background(), meta.StartLedger, meta.EndLedger) {
		if item.Err != nil {
			t.Fatal(item.Err)
		}
		ledgerMeta, err := decodeLedgerMeta(item.Sequence, item.Data, nil)
		if err != nil {
			t.Fatal(err)
		}
		ledgerData, err := ExtractBronzeLedger(ledgerMeta, meta.NetworkPassphrase, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, transaction := range ledgerData.Transactions {
			for _, encoded := range []*string{&transaction.TransactionHash, transaction.InnerTransactionHash} {
				if encoded == nil || *encoded == "" {
					continue
				}
				raw, err := hex.DecodeString(*encoded)
				if err != nil {
					t.Fatal(err)
				}
				var hash [32]byte
				copy(hash[:], raw)
				indexID := (item.Sequence - 2) / txHashWindowLedgers
				reader := readers[indexID]
				if reader == nil {
					t.Fatalf("no index for ledger %d (window %d)", item.Sequence, indexID)
				}
				got, err := reader.Lookup(hash)
				if err != nil || got != item.Sequence {
					t.Fatalf("lookup %s = %d, %v; want ledger %d", *encoded, got, err, item.Sequence)
				}
				expected++
			}
		}
	}
	if expected == 0 {
		t.Fatal("real fixture produced no transaction hashes")
	}
	var indexed uint64
	for _, reader := range readers {
		indexed += reader.Count()
	}
	if indexed != expected {
		t.Fatalf("indexed entries = %d across %d windows, want %d outer and inner transaction hashes", indexed, len(readers), expected)
	}
}

func TestChunkedIndexBuilderMergesSortedRunsFromCompletedChildren(t *testing.T) {
	ledgerPath := filepath.Join("..", "..", "testdata", "fixtures", "pubnet-genesis-p1", "ledgers.xdr")
	root := t.TempDir()
	secret := [32]byte{4, 3, 2, 1}
	for _, bounds := range [][2]uint32{{100, 101}, {102, 104}} {
		childDir := filepath.Join(root, "chunks", fmt.Sprintf("%d-%d", bounds[0], bounds[1]))
		if err := os.MkdirAll(childDir, 0o755); err != nil {
			t.Fatal(err)
		}
		config := domain.OrchestratorConfig{
			StartLedger: bounds[0], EndLedger: bounds[1], NumWorkers: 1, OutputDir: childDir, BatchSize: 2,
			NetworkPassphrase: "Public Global Stellar Network ; September 2015", StorageType: "XDR", Bucket: ledgerPath,
			TxHashIndexEnabled: true, TxHashNetwork: "pubnet", TxHashCatalogSecret: secret,
			TxHashWindowLedgers: txHashWindowLedgers, TxHashRunSize: 2, TxHashDeferFinal: true,
		}
		if err := NewOrchestrator(config).Run(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	artifacts, err := BuildChunkedTxHashIndexes(context.Background(), root, 100, 104, 3, "pubnet", secret)
	if err != nil {
		t.Fatal(err)
	}
	if len(artifacts) != 1 || artifacts[0].Entries != 0 {
		t.Fatalf("chunked artifacts = %+v, want one empty window index", artifacts)
	}
	indexPath := filepath.Join(root, artifacts[0].Path)
	meta, count, err := txindex.Validate(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	if count != 0 || meta.FirstLedger != 100 || meta.LastLedger != 104 {
		t.Fatalf("chunked index metadata/count = %+v/%d", meta, count)
	}
}
