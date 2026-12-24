package adapters

import (
	"bufio"
	"bytes"
	"fmt"
	"io"

	"github.com/stellar/go-stellar-sdk/xdr"
)

// A local source file contains consecutive bare canonical LCM records.
type NativeFileReader struct {
	reader *bufio.Reader
}

func NewNativeFileReader(file io.Reader) *NativeFileReader {
	return &NativeFileReader{reader: bufio.NewReader(file)}
}

func (r *NativeFileReader) Next() ([]byte, xdr.LedgerHeaderHistoryEntry, error) {
	if _, err := r.reader.Peek(1); err != nil {
		return nil, xdr.LedgerHeaderHistoryEntry{}, err
	}
	const maxLedgerBytes = 256 << 20
	var raw bytes.Buffer
	var meta xdr.LedgerCloseMeta
	limited := io.LimitReader(r.reader, maxLedgerBytes)
	// Match the SDK default depth with an explicit byte and allocation bound.
	options := xdr.DecodeOptions{MaxDepth: 1500, MaxInputLen: maxLedgerBytes, MaxMemoryBytes: 2 * maxLedgerBytes}
	if _, err := xdr.UnmarshalWithOptions(io.TeeReader(limited, &raw), &meta, options); err != nil {
		return nil, xdr.LedgerHeaderHistoryEntry{}, fmt.Errorf("decode bare ledger record: %w", err)
	}
	return raw.Bytes(), meta.LedgerHeaderHistoryEntry(), nil
}
