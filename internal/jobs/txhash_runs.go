package jobs

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/withObsrvr/stellar-ingest/internal/domain"
	txindex "github.com/withObsrvr/stellar-tx-index"
)

const txHashRunsSchema = "stellar.tx_index.runs.v1"
const TxHashWindowLedgers uint32 = 10_000_000

const txHashWindowLedgers = TxHashWindowLedgers

type txHashRunCollector struct {
	root       string
	attemptDir string
	shard      Shard
	network    string
	secret     [32]byte
	window     uint32
	runSize    int
	groups     map[uint32]*txHashRunGroup
	closed     bool
}

type txHashRunGroup struct {
	indexID uint32
	meta    txindex.Metadata
	builder *txindex.RunBuilder
}

type txHashRunsManifest struct {
	Schema     string              `json:"schema"`
	Network    string              `json:"network"`
	ShardID    int                 `json:"shard_id"`
	RangeStart uint32              `json:"range_start"`
	RangeEnd   uint32              `json:"range_end"`
	Groups     []txHashRunManifest `json:"groups"`
	SHA256     string              `json:"sha256"`
}

type txHashRunManifest struct {
	IndexID     uint32   `json:"index_id"`
	PayloadBase uint32   `json:"payload_base"`
	FirstLedger uint32   `json:"first_ledger"`
	LastLedger  uint32   `json:"last_ledger"`
	Entries     uint64   `json:"entries"`
	Runs        []string `json:"runs"`
}

func newTxHashRunCollector(attemptDir string, shard Shard, network string, catalogSecret [32]byte, windowSize uint32, runSize int) (*txHashRunCollector, error) {
	if network == "" {
		return nil, fmt.Errorf("transaction index network is required")
	}
	if windowSize != txHashWindowLedgers {
		return nil, fmt.Errorf("transaction index window must be %d ledgers for RPC compatibility", txHashWindowLedgers)
	}
	if runSize <= 0 {
		return nil, fmt.Errorf("transaction index run size must be positive")
	}
	root := filepath.Join(attemptDir, "txhash", "shards", fmt.Sprintf("shard_%04d", shard.ID))
	if err := os.RemoveAll(root); err != nil {
		return nil, fmt.Errorf("clear incomplete transaction index runs: %w", err)
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, fmt.Errorf("create transaction index run directory: %w", err)
	}
	c := &txHashRunCollector{root: root, attemptDir: attemptDir, shard: shard, network: network, secret: catalogSecret, window: windowSize, runSize: runSize, groups: make(map[uint32]*txHashRunGroup)}
	for ledger := shard.StartLedger; ; {
		id := (ledger - 2) / c.window
		g, err := c.group(id, ledger)
		if err != nil {
			_ = c.Abort()
			return nil, err
		}
		_ = g
		base := uint64(id)*uint64(c.window) + 2
		end := min(uint64(shard.EndLedger), base+uint64(c.window)-1)
		if end >= uint64(shard.EndLedger) {
			break
		}
		ledger = uint32(end + 1)
	}
	return c, nil
}

func (c *txHashRunCollector) group(indexID, ledger uint32) (*txHashRunGroup, error) {
	if g := c.groups[indexID]; g != nil {
		return g, nil
	}
	base64 := uint64(indexID)*uint64(c.window) + 2
	windowEnd := min(base64+uint64(c.window)-1, uint64(^uint32(0)))
	first := max(uint64(c.shard.StartLedger), base64)
	last := min(uint64(c.shard.EndLedger), windowEnd)
	secret, err := txindex.DeriveRoutingSecret(c.secret[:], indexID)
	if err != nil {
		return nil, err
	}
	meta := txindex.Metadata{Network: c.network, PayloadBase: uint32(base64), FirstLedger: uint32(first), LastLedger: uint32(last), RoutingSecret: secret}
	runDir := filepath.Join(c.root, fmt.Sprintf("index_%08d", indexID))
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		return nil, fmt.Errorf("create index run directory: %w", err)
	}
	builder, err := txindex.NewRunBuilder(runDir, meta, c.runSize)
	if err != nil {
		return nil, err
	}
	g := &txHashRunGroup{indexID: indexID, meta: meta, builder: builder}
	c.groups[indexID] = g
	return g, nil
}

func (c *txHashRunCollector) AddTransactions(rows []domain.TransactionData) error {
	if c.closed {
		return fmt.Errorf("transaction index run collector is closed")
	}
	for _, row := range rows {
		if err := c.addHash(row.TransactionHash, row.LedgerSequence); err != nil {
			return err
		}
		if row.InnerTransactionHash != nil && *row.InnerTransactionHash != "" {
			if err := c.addHash(*row.InnerTransactionHash, row.LedgerSequence); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *txHashRunCollector) addHash(encoded string, ledger uint32) error {
	raw, err := hex.DecodeString(encoded)
	if err != nil || len(raw) != 32 {
		return fmt.Errorf("transaction index encountered a malformed 32-byte hash")
	}
	var hash [32]byte
	copy(hash[:], raw)
	id := (ledger - 2) / c.window
	g, err := c.group(id, ledger)
	if err != nil {
		return err
	}
	if err := g.builder.Add(txindex.Entry{Hash: hash, LedgerSequence: ledger}); err != nil {
		return err
	}
	return nil
}

func (c *txHashRunCollector) Finish() (string, []txHashRunManifest, error) {
	if c.closed {
		return "", nil, fmt.Errorf("transaction index run collector is closed")
	}
	c.closed = true
	ids := make([]uint32, 0, len(c.groups))
	for id := range c.groups {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	manifest := txHashRunsManifest{Schema: txHashRunsSchema, Network: c.network, ShardID: c.shard.ID, RangeStart: c.shard.StartLedger, RangeEnd: c.shard.EndLedger}
	for _, id := range ids {
		g := c.groups[id]
		runs, err := g.builder.Finish()
		if err != nil {
			_ = c.Abort()
			return "", nil, err
		}
		item := txHashRunManifest{IndexID: id, PayloadBase: g.meta.PayloadBase, FirstLedger: g.meta.FirstLedger, LastLedger: g.meta.LastLedger, Entries: g.builder.Count()}
		for _, run := range runs {
			rel, err := filepath.Rel(c.attemptDir, run.Path)
			if err != nil {
				return "", nil, err
			}
			item.Runs = append(item.Runs, rel)
		}
		manifest.Groups = append(manifest.Groups, item)
	}
	body, err := json.Marshal(manifest)
	if err != nil {
		return "", nil, err
	}
	manifest.SHA256 = fmt.Sprintf("%x", sha256.Sum256(body))
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return "", nil, err
	}
	path := filepath.Join(c.root, "runs-manifest.json")
	if err := atomicWrite(path, append(data, '\n')); err != nil {
		return "", nil, err
	}
	return path, manifest.Groups, nil
}

func (c *txHashRunCollector) Abort() error {
	for _, g := range c.groups {
		_ = g.builder.Abort()
	}
	return os.RemoveAll(c.root)
}

func atomicWrite(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

func (m txHashRunsManifest) validate() error {
	if m.Schema != txHashRunsSchema || m.Network == "" || m.RangeStart == 0 || m.RangeEnd < m.RangeStart {
		return fmt.Errorf("invalid transaction index run manifest")
	}
	return nil
}
