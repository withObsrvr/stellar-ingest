package jobs

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/withObsrvr/stellar-ingest/internal/domain"
	"github.com/withObsrvr/stellar-ingest/internal/fixtures"
)

func TestExtractBronzeLedgerPreservesReaderFailure(t *testing.T) {
	const name = "pubnet-classic-p19"
	fixture, _ := fixtures.LoadMeta(t, name)
	path := fixtures.Materialize(t, filepath.Join("..", "..", "testdata", "fixtures", name), t.TempDir())
	source, err := NewLedgerSourceFromConfig(domain.OrchestratorConfig{StorageType: "XDR", Bucket: path})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for item := range source.StreamRange(ctx, fixture.StartLedger, fixture.EndLedger) {
		if item.Err != nil {
			t.Fatal(item.Err)
		}
		meta, err := decodeLedgerMeta(item.Sequence, item.Data, nil)
		if err != nil {
			t.Fatal(err)
		}
		if meta.LCM.CountTransactions() == 0 {
			continue
		}

		const wrongPassphrase = "injected network mismatch"
		data, err := ExtractBronzeLedger(meta, wrongPassphrase, domain.ParseCSVSet("transactions"), 0)
		if data != nil || err == nil || !strings.Contains(err.Error(), "transactions:") ||
			!strings.Contains(err.Error(), "unknown tx hash in LedgerCloseMeta") {
			t.Fatalf("extract ledger %d returned rows=%t, err=%v; want transaction lookup failure", item.Sequence, data != nil, err)
		}
		if strings.Contains(err.Error(), wrongPassphrase) {
			t.Fatal("extraction error included the network passphrase")
		}
		return
	}
	t.Fatal("fixture has no ledger with transactions")
}
