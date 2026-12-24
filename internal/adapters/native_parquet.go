package adapters

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/stellar/go-stellar-sdk/toid"
	"github.com/stellar/go-stellar-sdk/xdr"
	extract "github.com/withObsrvr/stellar-extract"
)

type nativeTable struct {
	name   string
	fields string
	key    string
}

var nativeTables = []nativeTable{
	{"ledgers_v1", "ledger_hash BLOB NOT NULL, previous_ledger_hash BLOB NOT NULL, ledger_header_xdr BLOB NOT NULL, lcm_version INTEGER NOT NULL, protocol_version UINTEGER NOT NULL, close_time_native UBIGINT NOT NULL, close_time_unit VARCHAR NOT NULL, closed_at_ms TIMESTAMP, base_fee UINTEGER NOT NULL, base_reserve UINTEGER NOT NULL, max_tx_set_size UINTEGER NOT NULL, total_coins BIGINT NOT NULL, fee_pool BIGINT NOT NULL, source_ref VARCHAR NOT NULL, native_metadata_xdr BLOB, live_soroban_state_size UBIGINT", ""},
	{"transactions_v1", "tx_index UINTEGER NOT NULL, tx_id BIGINT NOT NULL, tx_hash BLOB NOT NULL, inner_tx_hash BLOB, envelope_xdr BLOB NOT NULL, result_xdr BLOB NOT NULL, transaction_meta_xdr BLOB NOT NULL, fee_meta_xdr BLOB NOT NULL, post_apply_fee_meta_xdr BLOB, envelope_type INTEGER NOT NULL, result_code INTEGER NOT NULL, source_path VARCHAR NOT NULL, source_account_key BLOB NOT NULL, fee_source_key BLOB NOT NULL, inner_source_key BLOB, source_account_muxed_id UBIGINT, fee_source_muxed_id UBIGINT, fee_charged_atomic BIGINT NOT NULL, fee_bid_atomic BIGINT NOT NULL, memo_type INTEGER NOT NULL, memo_raw BLOB, account_sequence BIGINT NOT NULL, preconditions_xdr BLOB NOT NULL, declared_resources_xdr BLOB", "tx_index"},
	{"operations_v1", "tx_index UINTEGER NOT NULL, op_index UINTEGER NOT NULL, tx_id BIGINT NOT NULL, operation_id BIGINT NOT NULL, operation_type INTEGER NOT NULL, operation_xdr BLOB NOT NULL, result_xdr BLOB, result_code INTEGER, result_present BOOLEAN NOT NULL, source_path VARCHAR NOT NULL, op_source_account_key BLOB", "tx_index, op_index"},
	{"ledger_entry_changes_v1", "source_container_path VARCHAR NOT NULL, change_index UINTEGER NOT NULL, tx_index UINTEGER, op_index UINTEGER, change_scope VARCHAR NOT NULL, change_discriminant INTEGER NOT NULL, entry_type INTEGER NOT NULL, ledger_key_xdr BLOB NOT NULL, ledger_key_hash BLOB NOT NULL, raw_change_xdr BLOB NOT NULL, ledger_entry_xdr BLOB, last_modified_ledger UINTEGER, source_presence VARCHAR NOT NULL, tx_id BIGINT", "source_container_path, change_index"},
	{"contract_events_v1", "tx_index UINTEGER NOT NULL, tx_id BIGINT NOT NULL, op_index UINTEGER, event_stream VARCHAR NOT NULL, source_event_container_path VARCHAR NOT NULL, source_event_index UINTEGER NOT NULL, event_type INTEGER NOT NULL, contract_address BLOB, raw_event_xdr BLOB NOT NULL, raw_diagnostic_wrapper_xdr BLOB, event_stage INTEGER, in_successful_contract_call BOOLEAN, tx_successful BOOLEAN NOT NULL, topics_xdr BLOB NOT NULL, data_xdr BLOB NOT NULL", "tx_index, source_event_container_path, source_event_index"},
	{"trade_claims_v1", "tx_index UINTEGER NOT NULL, op_index UINTEGER NOT NULL, claim_container_path VARCHAR NOT NULL, claim_index UINTEGER NOT NULL, claim_discriminant INTEGER NOT NULL, raw_claim_xdr BLOB NOT NULL, tx_id BIGINT NOT NULL, selling_asset BLOB NOT NULL, buying_asset BLOB NOT NULL, amount_sold BIGINT NOT NULL, amount_bought BIGINT NOT NULL, offer_id BIGINT, offer_account BLOB, pool_id BLOB", "tx_index, op_index, claim_container_path, claim_index"},
	{"evictions_v1", "native_eviction_container_path VARCHAR NOT NULL, occurrence_index UINTEGER NOT NULL, entry_type INTEGER NOT NULL, raw_eviction_xdr BLOB NOT NULL, ledger_key_hash BLOB NOT NULL, ledger_key_xdr BLOB NOT NULL, eviction_class INTEGER, archived_entry_xdr BLOB", "native_eviction_container_path, occurrence_index"},
	{"restorations_v1", "native_restoration_container_path VARCHAR NOT NULL, occurrence_index UINTEGER NOT NULL, tx_index UINTEGER, op_index UINTEGER, ledger_key_xdr BLOB NOT NULL, raw_restoration_xdr BLOB NOT NULL, restored_entry_xdr BLOB NOT NULL, restored_from_ledger UINTEGER", "native_restoration_container_path, occurrence_index"},
	{"ledger_upgrades_v1", "native_upgrade_collection_path VARCHAR NOT NULL, occurrence_index UINTEGER NOT NULL, upgrade_discriminant INTEGER NOT NULL, raw_upgrade_xdr BLOB NOT NULL, change_container_path VARCHAR", "native_upgrade_collection_path, occurrence_index"},
}

const nativeCommonFields = "network_id BLOB NOT NULL, chain_epoch VARCHAR NOT NULL, ledger_sequence UINTEGER NOT NULL, partition_id UINTEGER NOT NULL, source_lcm_digest BLOB NOT NULL, bronze_schema_version VARCHAR NOT NULL, producer_build VARCHAR NOT NULL, closed_at TIMESTAMP NOT NULL"
const nativeCommonKey = "network_id, chain_epoch, ledger_sequence"

func NativeDatasetNames() []string {
	names := make([]string, 0, len(nativeTables))
	for _, table := range nativeTables {
		names = append(names, table.name)
	}
	return names
}

func (table nativeTable) columns() string {
	var names []string
	for _, field := range strings.Split(nativeCommonFields+", "+table.fields, ", ") {
		name, _, _ := strings.Cut(field, " ")
		names = append(names, name)
	}
	return strings.Join(names, ", ")
}

func (table nativeTable) order() string {
	if table.key == "" {
		return nativeCommonKey
	}
	return nativeCommonKey + ", " + table.key
}

// NativeParquet stages typed rows in a private on-disk DuckDB database. A
// ledger is committed to staging only when every row has been accepted.
type NativeParquet struct {
	db    *sql.DB
	build string
}

func OpenNativeParquet(ctx context.Context, workDir, build string) (*NativeParquet, error) {
	db, err := sql.Open("duckdb", filepath.Join(workDir, "stage.duckdb"))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	for _, table := range nativeTables {
		if _, err := db.ExecContext(ctx, "CREATE TABLE "+table.name+" ("+nativeCommonFields+", "+table.fields+")"); err != nil {
			db.Close()
			return nil, fmt.Errorf("create %s: %w", table.name, err)
		}
	}
	return &NativeParquet{db: db, build: build}, nil
}

func (p *NativeParquet) Close() error { return p.db.Close() }

type nativeRowBinder struct {
	err error
}

func (b *nativeRowBinder) xdr(value encoding.BinaryMarshaler) []byte {
	if b.err != nil {
		return nil
	}
	raw, err := value.MarshalBinary()
	if err != nil {
		b.err = err
	}
	return raw
}

func (p *NativeParquet) WriteLedger(ctx context.Context, ledger *extract.NativeLedger) error {
	if ledger.Source.Sequence > math.MaxInt32 || len(ledger.Transactions) > toid.TransactionMask {
		return fmt.Errorf("ledger sequence or transaction count exceeds the supported compact ID range")
	}
	connection, err := p.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer connection.Close()

	tx, err := connection.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	err = connection.Raw(func(raw any) (err error) {
		appenders := make(map[string]*duckdb.Appender, len(nativeTables))
		defer func() {
			for _, appender := range appenders {
				err = errors.Join(err, appender.CloseWithCancel(ctx))
			}
		}()
		for _, table := range nativeTables {
			appender, err := duckdb.NewAppenderWithColumns(raw.(driver.Conn), "", "main", table.name, strings.Split(table.columns(), ", "))
			if err != nil {
				return fmt.Errorf("open appender for %s: %w", table.name, err)
			}
			appenders[table.name] = appender
		}
		return p.appendNativeLedger(ctx, ledger, appenders)
	})
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (p *NativeParquet) appendNativeLedger(ctx context.Context, ledger *extract.NativeLedger, appenders map[string]*duckdb.Appender) error {
	builder := nativeRowBinder{}
	header := ledger.Header.Header
	closeMS, err := header.ScpValue.CloseTimeMs()
	if err != nil {
		return err
	}
	closeAt := time.UnixMilli(closeMS).UTC()
	nativeTime, timeUnit, projectedMS := uint64(header.ScpValue.CloseTime), "seconds", any(nil)
	switch header.ScpValue.Ext.V {
	case xdr.StellarValueTypeStellarValueSignedMs, xdr.StellarValueTypeStellarValueEmptyTxSetMs:
		nativeTime, timeUnit, projectedMS = uint64(closeMS), "milliseconds", closeAt
	}
	source := ledger.Source
	common := []any{bytes.Clone(source.NetworkID[:]), source.ChainEpoch, source.Sequence, source.Sequence / 10000,
		bytes.Clone(source.Digest[:]), extract.NativeBronzeVersion, p.build, closeAt}
	args := make([]driver.Value, len(common), len(common)+32)
	for i, value := range common {
		args[i] = value
	}
	write := func(dataset string, values ...any) {
		if builder.err != nil {
			return
		}
		if err := ctx.Err(); err != nil {
			builder.err = err
			return
		}
		args = args[:len(common)]
		for _, value := range values {
			args = append(args, value)
		}
		if err := appenders[dataset].AppendRow(args...); err != nil {
			builder.err = fmt.Errorf("write %s: %w", dataset, err)
		}
	}
	txID := func(index uint32) int64 { return toid.New(int32(source.Sequence), int32(index+1), 0).ToInt64() }
	var closeExtension, liveStateSize any
	if ledger.CloseExtension != nil {
		closeExtension = builder.xdr(ledger.CloseExtension)
		liveStateSize = *ledger.LiveSorobanStateSize
	}
	write("ledgers_v1", ledger.Header.Hash[:], header.PreviousLedgerHash[:], builder.xdr(header), ledger.CloseVersion,
		uint32(header.LedgerVersion), nativeTime, timeUnit, projectedMS, uint32(header.BaseFee), uint32(header.BaseReserve),
		uint32(header.MaxTxSetSize), int64(header.TotalCoins), int64(header.FeePool), source.Reference, closeExtension, liveStateSize)
	for _, row := range ledger.Transactions {
		var inner, post []byte
		if pair, ok := row.Result.Result.Result.GetInnerResultPair(); ok {
			inner = pair.TransactionHash[:]
		}
		if row.PostApplyFee != nil {
			post = builder.xdr(row.PostApplyFee)
		}
		sourceAccount, feeAccount := row.Envelope.SourceAccount(), row.Envelope.FeeAccount()
		rawSource, rawFee := builder.xdr(sourceAccount), builder.xdr(feeAccount)
		var innerSource, resources any
		bid := int64(row.Envelope.Fee())
		envelope := row.Envelope.V1
		if row.Envelope.IsFeeBump() {
			innerSource, bid = rawSource, row.Envelope.FeeBumpFee()
			envelope = row.Envelope.FeeBump.Tx.InnerTx.V1
		}
		if envelope != nil && envelope.Tx.Ext.SorobanData != nil {
			resources = builder.xdr(envelope.Tx.Ext.SorobanData)
		}
		memo := row.Envelope.Memo()
		write("transactions_v1", row.Index, txID(row.Index), row.Result.TransactionHash[:], optionalNativeBytes(inner),
			builder.xdr(row.Envelope), builder.xdr(row.Result.Result), builder.xdr(row.Meta), builder.xdr(row.FeeChanges),
			optionalNativeBytes(post), int32(row.Envelope.Type), int32(row.Result.Result.Result.Code), fmt.Sprintf("tx_processing/%d", row.Index),
			rawSource, rawFee, innerSource, nativeMuxedID(sourceAccount), nativeMuxedID(feeAccount),
			int64(row.Result.Result.FeeCharged), bid, int32(memo.Type), builder.memo(memo), row.Envelope.SeqNum(),
			builder.xdr(row.Envelope.Preconditions()), resources)
	}
	for _, row := range ledger.Operations {
		var raw []byte
		var code any
		if row.Result != nil {
			raw, code = builder.xdr(row.Result), int32(row.Result.Code)
		}
		if row.Index >= toid.OperationMask {
			return fmt.Errorf("operation index exceeds the supported compact ID range")
		}
		var declaredSource any
		if row.Operation.SourceAccount != nil {
			declaredSource = builder.xdr(row.Operation.SourceAccount)
		}
		operationID := toid.New(int32(source.Sequence), int32(row.TransactionIndex+1), int32(row.Index+1)).ToInt64()
		write("operations_v1", row.TransactionIndex, row.Index, txID(row.TransactionIndex), operationID,
			int32(row.Operation.Body.Type), builder.xdr(row.Operation), optionalNativeBytes(raw), code, row.Result != nil,
			fmt.Sprintf("tx_processing/%d/envelope/operations/%d", row.TransactionIndex, row.Index), declaredSource)
	}
	for _, row := range ledger.Changes {
		path, txIndex, opIndex := nativeChangePath(row.Position)
		key := builder.xdr(row.Key)
		hash := sha256.Sum256(key)
		var entry []byte
		var modified any
		for _, payload := range []*xdr.LedgerEntry{row.Change.Created, row.Change.Updated, row.Change.State, row.Change.Restored} {
			if payload != nil {
				entry, modified = builder.xdr(payload), uint32(payload.LastModifiedLedgerSeq)
				break
			}
		}
		presence := "key_only"
		if entry != nil {
			presence = "entry"
		}
		var parent any
		if txIndex != nil {
			parent = txID(row.Position.TransactionIndex)
		}
		write("ledger_entry_changes_v1", path, row.Position.ChangeIndex, txIndex, opIndex, string(row.Position.Scope),
			int32(row.Change.Type), int32(row.Key.Type), key, hash[:], builder.xdr(row.Change), optionalNativeBytes(entry), modified, presence, parent)
	}
	for _, row := range ledger.Events {
		var rawDiagnostic []byte
		var successful, stage, contract, op any
		if row.Diagnostic != nil {
			rawDiagnostic = builder.xdr(row.Diagnostic)
			successful = bool(row.Diagnostic.InSuccessfulContractCall)
		}
		if row.Stage != nil {
			stage = int32(*row.Stage)
		}
		if row.Event.ContractId != nil {
			contract = row.Event.ContractId[:]
		}
		path := fmt.Sprintf("tx_processing/%d/%s", row.TransactionIndex, row.Stream)
		if row.OperationIndex != nil {
			op = *row.OperationIndex
			path = fmt.Sprintf("tx_processing/%d/operations/%d/%s", row.TransactionIndex, *row.OperationIndex, row.Stream)
		}
		body := row.Event.Body.MustV0()
		topics, err := xdr.ScVec(body.Topics).MarshalBinary()
		if err != nil {
			return fmt.Errorf("encode topics at %s/%d: %w", path, row.Index, err)
		}
		write("contract_events_v1", row.TransactionIndex, txID(row.TransactionIndex), op, row.Stream, path, row.Index,
			int32(row.Event.Type), contract, builder.xdr(row.Event), optionalNativeBytes(rawDiagnostic), stage, successful, row.TxSuccessful, topics, builder.xdr(body.Data))
	}
	for _, row := range ledger.Claims {
		path := fmt.Sprintf("tx_processing/%d/results/%d/claims", row.TransactionIndex, row.OperationIndex)
		values := []any{row.TransactionIndex, row.OperationIndex, path, row.Index, int32(row.Claim.Type), builder.xdr(row.Claim), txID(row.TransactionIndex)}
		write("trade_claims_v1", append(values, builder.claimFields(row.Claim)...)...)
	}
	for _, row := range ledger.Evictions {
		key := builder.xdr(row.Key)
		hash := sha256.Sum256(key)
		write("evictions_v1", fmt.Sprintf("lcm_v%d/evicted_keys", ledger.CloseVersion), row.Index, int32(row.Key.Type), key, hash[:], key, nil, nil)
	}
	for _, row := range ledger.Restorations {
		path, txIndex, opIndex := nativeChangePath(row.Position)
		write("restorations_v1", path, row.Position.ChangeIndex, txIndex, opIndex, builder.xdr(row.Key),
			builder.xdr(row.Change), builder.xdr(row.Change.Restored), nil)
	}
	for _, row := range ledger.Upgrades {
		path := "header/scp_value/upgrades"
		var changes any
		if row.Applied {
			path = "upgrades_processing"
			changes = fmt.Sprintf("upgrades_processing/%d/changes", row.Index)
		}
		write("ledger_upgrades_v1", path, row.Index, int32(row.Upgrade.Type), builder.xdr(row.Upgrade), changes)
	}
	return builder.err
}

func optionalNativeBytes(value []byte) any {
	if value == nil {
		return nil
	}
	return value
}

func nativeChangePath(position extract.NativeChangePosition) (string, any, any) {
	switch position.Scope {
	case extract.NativeUpgradeChanges:
		return fmt.Sprintf("upgrades_processing/%d/changes", position.UpgradeIndex), nil, nil
	case extract.NativeOperationChanges:
		return fmt.Sprintf("tx_processing/%d/operations/%d/changes", position.TransactionIndex, position.OperationIndex),
			position.TransactionIndex, position.OperationIndex
	default:
		return fmt.Sprintf("tx_processing/%d/%s", position.TransactionIndex, position.Scope), position.TransactionIndex, nil
	}
}

// Seal exports all nine schemas, including those with zero occurrences. An
// exact multiset comparison checks named typed columns through Parquet readback.
func (p *NativeParquet) Seal(ctx context.Context, outputDir string) (map[string]uint64, error) {
	counts := make(map[string]uint64, len(nativeTables))
	for _, table := range nativeTables {
		path := filepath.Join(outputDir, table.name+".parquet")
		quoted := "'" + strings.ReplaceAll(path, "'", "''") + "'"
		columns := table.columns()
		if _, err := p.db.ExecContext(ctx, "COPY (SELECT "+columns+" FROM "+table.name+" ORDER BY "+table.order()+") TO "+
			quoted+" (FORMAT PARQUET, COMPRESSION ZSTD)"); err != nil {
			return nil, fmt.Errorf("export %s: %w", table.name, err)
		}
		left := "SELECT " + columns + " FROM " + table.name
		right := "SELECT " + columns + " FROM read_parquet(" + quoted + ")"
		if err := p.verifyNativeReadback(ctx, table.name, left, right); err != nil {
			return nil, err
		}
		var duplicates bool
		keys := table.order()
		if err := p.db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM "+table.name+
			" GROUP BY "+keys+" HAVING count(*) > 1)").Scan(&duplicates); err != nil {
			return nil, fmt.Errorf("check keys in %s: %w", table.name, err)
		}
		if duplicates {
			return nil, fmt.Errorf("duplicate native key in %s", table.name)
		}
		var count uint64
		if err := p.db.QueryRowContext(ctx, "SELECT count(*) FROM "+table.name).Scan(&count); err != nil {
			return nil, fmt.Errorf("count %s: %w", table.name, err)
		}
		counts[table.name] = count
	}
	return counts, nil
}

func nativeMuxedID(account xdr.MuxedAccount) any {
	if med, ok := account.GetMed25519(); ok {
		return uint64(med.Id)
	}
	return nil
}

func (b *nativeRowBinder) memo(memo xdr.Memo) any {
	if memo.Type == xdr.MemoTypeMemoNone {
		return nil
	}
	raw := b.xdr(memo)
	if raw == nil {
		return nil
	}
	// Strip the union discriminant. Retain the exact encoding of the active
	// arm, including the string length and padding for opaque text.
	return raw[4:]
}

func (b *nativeRowBinder) claimFields(claim xdr.ClaimAtom) []any {
	switch {
	case claim.V0 != nil:
		v := claim.V0
		return []any{b.xdr(v.AssetSold), b.xdr(v.AssetBought), int64(v.AmountSold), int64(v.AmountBought),
			int64(v.OfferId), v.SellerEd25519[:], nil}
	case claim.OrderBook != nil:
		v := claim.OrderBook
		return []any{b.xdr(v.AssetSold), b.xdr(v.AssetBought), int64(v.AmountSold), int64(v.AmountBought),
			int64(v.OfferId), b.xdr(v.SellerId), nil}
	case claim.LiquidityPool != nil:
		v := claim.LiquidityPool
		return []any{b.xdr(v.AssetSold), b.xdr(v.AssetBought), int64(v.AmountSold), int64(v.AmountBought),
			nil, nil, v.LiquidityPoolId[:]}
	default:
		b.err = fmt.Errorf("unsupported claim discriminant %d", claim.Type)
		return nil
	}
}

// VerifyDuckLake imports a private copy using the same explicit schema and
// named mappings. The caller owns the scratch directory and its artifacts.
func (p *NativeParquet) VerifyDuckLake(ctx context.Context, extension, workDir, parquetDir string) error {
	literal := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
	catalog := filepath.Join(workDir, "native.ducklake")
	path := filepath.Join(workDir, "lake-data") + "/"
	setup := []string{
		"LOAD " + literal(extension),
		"ATTACH " + literal("ducklake:"+catalog) + " AS candidate (DATA_PATH " + literal(path) + ")",
		"CREATE SCHEMA candidate.bronze_store",
		"CREATE SCHEMA candidate.bronze",
	}
	for _, statement := range setup {
		if _, err := p.db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("prepare private DuckLake: %w", err)
		}
	}
	for _, table := range nativeTables {
		storage := "candidate.bronze_store." + table.name
		view := "candidate.bronze." + table.name
		columns := table.columns()
		file := literal(filepath.Join(parquetDir, table.name+".parquet"))
		statements := []string{
			"CREATE TABLE " + storage + " (" + nativeCommonFields + ", " + table.fields + ")",
			"INSERT INTO " + storage + " (" + columns + ") SELECT " + columns + " FROM read_parquet(" + file + ")",
			"CREATE VIEW " + view + " AS SELECT " + columns + " FROM " + storage,
		}
		for _, statement := range statements {
			if _, err := p.db.ExecContext(ctx, statement); err != nil {
				return fmt.Errorf("write private DuckLake %s: %w", table.name, err)
			}
		}
		left := "SELECT " + columns + " FROM " + table.name
		right := "SELECT " + columns + " FROM " + view
		if err := p.verifyNativeReadback(ctx, table.name, left, right); err != nil {
			return err
		}
	}
	_, err := p.db.ExecContext(ctx, "DETACH candidate")
	return err
}

func (p *NativeParquet) verifyNativeReadback(ctx context.Context, name, left, right string) error {
	var different bool
	compare := "SELECT EXISTS ((" + left + " EXCEPT ALL " + right + ") UNION ALL (" + right + " EXCEPT ALL " + left + "))"
	if err := p.db.QueryRowContext(ctx, compare).Scan(&different); err != nil {
		return fmt.Errorf("read back %s: %w", name, err)
	}
	if different {
		return fmt.Errorf("stored facts differ for %s", name)
	}
	return nil
}
