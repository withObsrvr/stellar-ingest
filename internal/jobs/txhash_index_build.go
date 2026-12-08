package jobs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/withObsrvr/stellar-ingest/internal/domain"
	txindex "github.com/withObsrvr/stellar-tx-index"
)

const txHashIndexManifestSchema = "stellar.tx_index.manifest.v1"

type txHashIndexManifest struct {
	Schema     string                       `json:"schema"`
	Network    string                       `json:"network"`
	RangeStart uint32                       `json:"range_start"`
	RangeEnd   uint32                       `json:"range_end"`
	Indexes    []domain.TxHashIndexArtifact `json:"indexes"`
}

// BuildTxHashIndexesFromRuns builds window-sized MPHFs from durable per-shard
// sorted runs. It never rereads ledgers or Parquet.
func BuildTxHashIndexesFromRuns(ctx context.Context, outputDir string, start, end uint32, network string, catalogSecret [32]byte, manifests []string) ([]domain.TxHashIndexArtifact, error) {
	if start < 2 || end < start || network == "" {
		return nil, fmt.Errorf("invalid transaction index coverage or network")
	}
	if len(manifests) == 0 {
		return nil, fmt.Errorf("transaction index has no sorted-run manifests")
	}
	windowRuns := make(map[uint32][]txindex.SortedRun)
	windowCounts := make(map[uint32]uint64)
	for _, path := range manifests {
		m, attemptDir, err := readTxHashRunsManifest(path)
		if err != nil {
			return nil, err
		}
		if m.Network != network || m.RangeStart < start || m.RangeEnd > end {
			return nil, fmt.Errorf("run manifest %s has incompatible network or coverage", path)
		}
		for _, group := range m.Groups {
			if group.FirstLedger < 2 || group.IndexID != (group.FirstLedger-2)/txHashWindowLedgers || uint64(group.PayloadBase) != uint64(group.IndexID)*uint64(txHashWindowLedgers)+2 {
				return nil, fmt.Errorf("run manifest %s has inconsistent window metadata", path)
			}
			if group.FirstLedger < start || group.LastLedger > end || group.LastLedger < group.FirstLedger {
				return nil, fmt.Errorf("run manifest %s coverage is outside requested range", path)
			}
			secret, err := txindex.DeriveRoutingSecret(catalogSecret[:], group.IndexID)
			if err != nil {
				return nil, err
			}
			meta := txindex.Metadata{Network: network, PayloadBase: group.PayloadBase, FirstLedger: group.FirstLedger, LastLedger: group.LastLedger, RoutingSecret: secret}
			for _, relative := range group.Runs {
				clean := filepath.Clean(relative)
				if filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
					return nil, fmt.Errorf("run manifest %s contains an unsafe path", path)
				}
				runPath := filepath.Join(attemptDir, clean)
				windowRuns[group.IndexID] = append(windowRuns[group.IndexID], txindex.SortedRun{Path: runPath, Metadata: meta})
			}
			windowCounts[group.IndexID] += group.Entries
		}
	}
	if err := os.MkdirAll(filepath.Join(outputDir, "txhash", "indexes"), 0o755); err != nil {
		return nil, err
	}
	firstID, lastID := (start-2)/txHashWindowLedgers, (end-2)/txHashWindowLedgers
	var artifacts []domain.TxHashIndexArtifact
	for id := firstID; ; id++ {
		base64 := uint64(id)*uint64(txHashWindowLedgers) + 2
		first := max(uint64(start), base64)
		last := min(uint64(end), base64+uint64(txHashWindowLedgers)-1)
		secret, err := txindex.DeriveRoutingSecret(catalogSecret[:], id)
		if err != nil {
			return nil, err
		}
		meta := txindex.Metadata{Network: network, PayloadBase: uint32(base64), FirstLedger: uint32(first), LastLedger: uint32(last), RoutingSecret: secret}
		runs := windowRuns[id]
		if len(runs) == 0 {
			return nil, fmt.Errorf("no sorted runs found for transaction index window %d", id)
		}
		path := filepath.Join(outputDir, "txhash", "indexes", fmt.Sprintf("index_%08d_%d_%d.stx", id, first, last))
		if _, err := os.Stat(path); err == nil {
			gotMeta, gotCount, validateErr := txindex.Validate(path)
			if validateErr != nil || gotMeta != meta || gotCount != windowCounts[id] {
				return nil, fmt.Errorf("existing transaction index %s does not match run manifests", path)
			}
		} else if !os.IsNotExist(err) {
			return nil, err
		} else if err := txindex.BuildFromRuns(ctx, path, runs, meta, txindex.BuildOptions{}); err != nil {
			return nil, fmt.Errorf("build transaction index window %d: %w", id, err)
		}
		_, count, err := txindex.Validate(path)
		if err != nil {
			return nil, fmt.Errorf("validate transaction index window %d: %w", id, err)
		}
		if count != windowCounts[id] {
			return nil, fmt.Errorf("transaction index window %d contains %d entries, want %d", id, count, windowCounts[id])
		}
		checksum, err := fileSHA256(path)
		if err != nil {
			return nil, err
		}
		relative, err := filepath.Rel(outputDir, path)
		if err != nil {
			return nil, err
		}
		artifacts = append(artifacts, domain.TxHashIndexArtifact{IndexID: id, Path: relative, FirstLedger: uint32(first), LastLedger: uint32(last), Entries: count, SHA256: checksum})
		if id == lastID {
			break
		}
	}
	manifest := txHashIndexManifest{Schema: txHashIndexManifestSchema, Network: network, RangeStart: start, RangeEnd: end, Indexes: artifacts}
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := atomicWrite(filepath.Join(outputDir, "txhash", "index-manifest.json"), append(data, '\n')); err != nil {
		return nil, err
	}
	return artifacts, nil
}

// BuildChunkedTxHashIndexes combines the completed child attempts after their
// ledgers have been processed. A retry can reuse the same per-chunk run files.
func BuildChunkedTxHashIndexes(ctx context.Context, outputDir string, start, end, chunkSize uint32, network string, secret [32]byte) ([]domain.TxHashIndexArtifact, error) {
	if chunkSize == 0 {
		return nil, fmt.Errorf("chunk size must be positive")
	}
	var manifests []string
	for current := start; ; {
		boundary := (uint64(current)/uint64(chunkSize) + 1) * uint64(chunkSize)
		chunkEnd := uint32(min(uint64(end), boundary-1))
		chunkDir := filepath.Join(outputDir, "chunks", fmt.Sprintf("%d-%d", current, chunkEnd))
		checkpointBytes, err := os.ReadFile(filepath.Join(chunkDir, "checkpoint.json"))
		if err != nil {
			return nil, fmt.Errorf("read chunk checkpoint %s: %w", chunkDir, err)
		}
		var checkpoint struct {
			AttemptID string `json:"attempt_id"`
		}
		if err := json.Unmarshal(checkpointBytes, &checkpoint); err != nil || checkpoint.AttemptID == "" {
			return nil, fmt.Errorf("invalid chunk checkpoint %s", chunkDir)
		}
		attemptDir := filepath.Join(chunkDir, "attempts", checkpoint.AttemptID)
		manifestPath := filepath.Join(attemptDir, "manifest.json")
		manifestBytes, err := os.ReadFile(manifestPath)
		if err != nil {
			return nil, fmt.Errorf("read completed chunk manifest %s: %w", manifestPath, err)
		}
		var attempt domain.AttemptManifest
		if err := json.Unmarshal(manifestBytes, &attempt); err != nil {
			return nil, err
		}
		if attempt.Status != "validated" || attempt.RangeStart != current || attempt.RangeEnd != chunkEnd {
			return nil, fmt.Errorf("chunk attempt manifest %s does not match requested range", manifestPath)
		}
		for _, relative := range attempt.TxHashRunManifests {
			clean := filepath.Clean(relative)
			if filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
				return nil, fmt.Errorf("chunk manifest contains unsafe transaction run manifest path")
			}
			manifests = append(manifests, filepath.Join(attemptDir, clean))
		}
		if chunkEnd == end {
			break
		}
		current = chunkEnd + 1
	}
	return BuildTxHashIndexesFromRuns(ctx, outputDir, start, end, network, secret, manifests)
}

func readTxHashRunsManifest(path string) (txHashRunsManifest, string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return txHashRunsManifest{}, "", err
	}
	var manifest txHashRunsManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return manifest, "", err
	}
	if err := manifest.validate(); err != nil {
		return manifest, "", err
	}
	want := manifest.SHA256
	manifest.SHA256 = ""
	encoded, err := json.Marshal(manifest)
	if err != nil {
		return manifest, "", err
	}
	if got := fmt.Sprintf("%x", sha256.Sum256(encoded)); got != want {
		return manifest, "", fmt.Errorf("transaction index run manifest %s checksum mismatch", path)
	}
	return manifest, filepath.Dir(filepath.Dir(filepath.Dir(filepath.Dir(path)))), nil
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
