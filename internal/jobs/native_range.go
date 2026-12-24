package jobs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/xdr"
	extract "github.com/withObsrvr/stellar-extract"
	"github.com/withObsrvr/stellar-ingest/internal/adapters"
	"github.com/withObsrvr/stellar-ingest/internal/domain"
)

type NativeRangeRequest struct {
	File              string
	OutputDir         string
	DuckLakeExtension string
	NetworkPassphrase string
	Epoch             string
	Start             uint32
	End               uint32
	SourceDigest      [32]byte
	EndHash           xdr.Hash
}

type NativeArtifact struct {
	Rows   uint64 `json:"rows"`
	SHA256 string `json:"sha256"`
}

type NativeRangeResult struct {
	Schema           string                    `json:"schema"`
	Contract         string                    `json:"contract"`
	Coordinates      string                    `json:"coordinates"`
	NetworkID        string                    `json:"network_id"`
	ChainEpoch       string                    `json:"chain_epoch"`
	Start            uint32                    `json:"start"`
	End              uint32                    `json:"end"`
	SourceSHA256     string                    `json:"source_sha256"`
	EndLedgerHash    string                    `json:"end_ledger_hash"`
	ProducerBuild    string                    `json:"producer_build"`
	DuckLakeVerified bool                      `json:"ducklake_verified"`
	Artifacts        map[string]NativeArtifact `json:"artifacts"`
}

func BuildNativeRange(ctx context.Context, req NativeRangeRequest) (*NativeRangeResult, error) {
	if req.Start == 0 || req.End < req.Start || req.Start/10000 != req.End/10000 ||
		req.OutputDir == "" || req.File == "" || req.Epoch == "" || req.NetworkPassphrase == "" ||
		req.SourceDigest == [32]byte{} || req.EndHash == (xdr.Hash{}) {
		return nil, fmt.Errorf("native range requires a source file, verified scope and anchors, output directory, and inclusive bounds within one 10,000-ledger bucket")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	destination, err := filepath.Abs(req.OutputDir)
	if err != nil {
		return nil, err
	}
	networkID := network.ID(req.NetworkPassphrase)
	expected := NativeRangeResult{
		Schema: "stellar-ingest.native-local/v1", Contract: extract.NativeBronzeVersion, Coordinates: extract.NativeCoordinateVersion,
		NetworkID: hex.EncodeToString(networkID[:]), ChainEpoch: req.Epoch, Start: req.Start, End: req.End,
		SourceSHA256: hex.EncodeToString(req.SourceDigest[:]), EndLedgerHash: hex.EncodeToString(req.EndHash[:]),
		ProducerBuild: domain.Version, DuckLakeVerified: req.DuckLakeExtension != "",
	}
	if _, err := os.Lstat(destination); err == nil {
		return resumeNativeRange(destination, expected)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	source, err := os.Open(req.File)
	if err != nil {
		return nil, err
	}
	defer source.Close()

	parent := filepath.Dir(destination)
	if err := os.MkdirAll(parent, 0755); err != nil {
		return nil, err
	}
	stage, err := os.MkdirTemp(parent, ".native-attempt-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(stage)
	output := filepath.Join(stage, "artifacts")
	if err := os.Mkdir(output, 0755); err != nil {
		return nil, err
	}
	sink, err := adapters.OpenNativeParquet(ctx, stage, domain.Version)
	if err != nil {
		return nil, err
	}
	defer sink.Close()
	if err := writeNativeSource(ctx, req, source, networkID, sink); err != nil {
		return nil, err
	}
	counts, err := sink.Seal(ctx, output)
	if err != nil {
		return nil, err
	}
	if req.DuckLakeExtension != "" {
		if err := sink.VerifyDuckLake(ctx, req.DuckLakeExtension, stage, output); err != nil {
			return nil, err
		}
	}
	if err := sink.Close(); err != nil {
		return nil, err
	}
	expected.Artifacts = make(map[string]NativeArtifact, len(counts))
	for name, count := range counts {
		digest, err := nativeFileDigest(filepath.Join(output, name+".parquet"), true)
		if err != nil {
			return nil, err
		}
		expected.Artifacts[name] = NativeArtifact{Rows: count, SHA256: digest}
	}
	manifest, err := json.MarshalIndent(expected, "", "  ")
	if err != nil {
		return nil, err
	}
	manifestPath := filepath.Join(output, "manifest.json")
	if err := os.WriteFile(manifestPath, append(manifest, '\n'), 0644); err != nil {
		return nil, err
	}
	if err := syncNativePath(manifestPath); err != nil {
		return nil, err
	}
	if err := syncNativePath(output); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := os.Rename(output, destination); err != nil {
		// A concurrent identical attempt may have finished while this one staged.
		if existing, readErr := resumeNativeRange(destination, expected); readErr == nil {
			return existing, nil
		}
		return nil, fmt.Errorf("seal local artifacts: %w", err)
	}
	if err := syncNativePath(parent); err != nil {
		return nil, err
	}
	return &expected, nil
}

func writeNativeSource(ctx context.Context, req NativeRangeRequest, source io.Reader, networkID [32]byte, sink *adapters.NativeParquet) error {
	digest := sha256.New()
	reader := adapters.NewNativeFileReader(io.TeeReader(source, digest))
	var previous xdr.Hash
	for seq := req.Start; ; seq++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw, header, err := reader.Next()
		if err != nil {
			return fmt.Errorf("read expected ledger %d: %w", seq, err)
		}
		if seq != req.Start && header.Header.PreviousLedgerHash != previous {
			return fmt.Errorf("broken source chain at ledger %d", seq)
		}
		identity := extract.NativeSource{
			NetworkPassphrase: req.NetworkPassphrase, NetworkID: networkID, ChainEpoch: req.Epoch,
			Sequence: seq, LedgerHash: header.Hash, Digest: sha256.Sum256(raw),
			Reference: "sha256:" + hex.EncodeToString(req.SourceDigest[:]),
		}
		ledger, err := extract.ExtractNativeLedger(ctx, identity, raw)
		if err != nil {
			return fmt.Errorf("extract native ledger %d: %w", seq, err)
		}
		if err := sink.WriteLedger(ctx, ledger); err != nil {
			return fmt.Errorf("stage native ledger %d: %w", seq, err)
		}
		previous = header.Hash
		if seq == req.End {
			break
		}
	}
	if _, _, err := reader.Next(); err != io.EOF {
		return fmt.Errorf("source contains data after ledger %d: %v", req.End, err)
	}
	if [32]byte(digest.Sum(nil)) != req.SourceDigest || previous != req.EndHash {
		return fmt.Errorf("source file SHA-256 or end-ledger anchor mismatch")
	}
	return nil
}

func resumeNativeRange(dir string, expected NativeRangeResult) (*NativeRangeResult, error) {
	data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return nil, fmt.Errorf("existing output needs a complete native manifest: %w", err)
	}
	var actual NativeRangeResult
	if err := json.Unmarshal(data, &actual); err != nil {
		return nil, fmt.Errorf("read native manifest: %w", err)
	}
	names := adapters.NativeDatasetNames()
	if actual.Schema != expected.Schema || actual.Contract != expected.Contract || actual.Coordinates != expected.Coordinates ||
		actual.NetworkID != expected.NetworkID || actual.ChainEpoch != expected.ChainEpoch || actual.Start != expected.Start ||
		actual.End != expected.End || actual.SourceSHA256 != expected.SourceSHA256 || actual.EndLedgerHash != expected.EndLedgerHash ||
		actual.ProducerBuild != expected.ProducerBuild || (expected.DuckLakeVerified && !actual.DuckLakeVerified) || len(actual.Artifacts) != len(names) {
		return nil, fmt.Errorf("output already exists for a different or incomplete native range")
	}
	for _, name := range names {
		artifact, ok := actual.Artifacts[name]
		if !ok {
			return nil, fmt.Errorf("native manifest is missing %s", name)
		}
		digest, err := nativeFileDigest(filepath.Join(dir, name+".parquet"), false)
		if err != nil {
			return nil, err
		}
		if digest != artifact.SHA256 {
			return nil, fmt.Errorf("checksum mismatch on resume for %s", name)
		}
	}
	return &actual, nil
}

func nativeFileDigest(path string, sync bool) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return "", err
	}
	if sync {
		if err := file.Sync(); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func syncNativePath(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Sync()
}
