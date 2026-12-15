package adapters

// Guard the handoff from Parquet file to DuckLake table.
//
// The loader writes Parquet, then ducklake.go inserts it by naming the
// columns it finds in the file. That makes the two schemas a contract:
//
//   - a Parquet column the Bronze table lacks fails the insert outright
//   - a Bronze column the Parquet file lacks is silently stored NULL, which
//     is indistinguishable downstream from the ledger not carrying the value
//
// The second is the one worth a test. Six columns reached this repository
// with stellar-extract v0.3.2 — liquidity_pool_id, executable_type,
// external_ref_owner, external_ref_tag, event_stream and event_index — and
// every one of them had to be added to a Parquet struct by hand after the
// library bump compiled cleanly without them.

import (
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// parquetRowTypes maps each Bronze table to the struct written to its files.
var parquetRowTypes = map[string]any{
	"ledgers_row_v2":                 ParquetLedger{},
	"transactions_row_v2":            ParquetTransaction{},
	"operations_row_v2":              ParquetOperation{},
	"effects_row_v1":                 ParquetEffect{},
	"trades_row_v1":                  ParquetTrade{},
	"accounts_snapshot_v1":           ParquetAccount{},
	"offers_snapshot_v1":             ParquetOffer{},
	"trustlines_snapshot_v1":         ParquetTrustline{},
	"account_signers_snapshot_v1":    ParquetAccountSigner{},
	"claimable_balances_snapshot_v1": ParquetClaimableBalance{},
	"liquidity_pools_snapshot_v1":    ParquetLiquidityPool{},
	"config_settings_snapshot_v1":    ParquetConfigSetting{},
	"ttl_snapshot_v1":                ParquetTTL{},
	"evicted_keys_state_v1":          ParquetEvictedKey{},
	"contract_events_stream_v1":      ParquetContractEvent{},
	"contract_data_snapshot_v1":      ParquetContractData{},
	"contract_code_snapshot_v1":      ParquetContractCode{},
	"native_balances_snapshot_v1":    ParquetNativeBalance{},
	"restored_keys_state_v1":         ParquetRestoredKey{},
	"contract_creations_v1":          ParquetContractCreation{},
	"token_transfers_stream_v1":      ParquetTokenTransfer{},
}

func TestParquetColumnsMatchBronzeSchema(t *testing.T) {
	schema := bronzeSchemaColumns(t)
	for table := range schema {
		if _, ok := parquetRowTypes[table]; !ok {
			t.Errorf("%s exists in v3_bronze_schema.sql but has no Parquet row type", table)
		}
	}

	for table, row := range parquetRowTypes {
		want, ok := schema[table]
		if !ok {
			t.Errorf("%s has a Parquet row type but v3_bronze_schema.sql does not define it", table)
			continue
		}
		got := parquetStructColumns(row)

		for _, c := range sortedColumnKeys(want) {
			if got[c] {
				continue
			}
			t.Errorf("%s.%s is a Bronze column but no Parquet field writes it, "+
				"so it is stored NULL for every row this loader produces",
				table, c)
		}
		for _, c := range sortedColumnKeys(got) {
			if !want[c] {
				t.Errorf("%s.%s is written to Parquet but v3_bronze_schema.sql has no such column; "+
					"the DuckLake insert will fail", table, c)
			}
		}
	}

}

func parquetStructColumns(row any) map[string]bool {
	out := map[string]bool{}
	rt := reflect.TypeOf(row)
	for i := 0; i < rt.NumField(); i++ {
		tag := rt.Field(i).Tag.Get("parquet")
		if tag == "" || tag == "-" {
			continue
		}
		out[strings.Split(tag, ",")[0]] = true
	}
	return out
}

func bronzeSchemaColumns(t *testing.T) map[string]map[string]bool {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(".", "v3_bronze_schema.sql"))
	if err != nil {
		t.Fatalf("read v3_bronze_schema.sql: %v", err)
	}
	table := regexp.MustCompile(`(?s)CREATE TABLE IF NOT EXISTS bronze_store\.(\w+)\s*\((.*?)\n\);`)
	column := regexp.MustCompile(`^"?([a-z_0-9]+)"?\s+[A-Z]`)

	out := map[string]map[string]bool{}
	for _, m := range table.FindAllStringSubmatch(string(raw), -1) {
		cols := map[string]bool{}
		for _, line := range strings.Split(m[2], "\n") {
			if c := column.FindStringSubmatch(strings.TrimSpace(line)); c != nil {
				cols[c[1]] = true
			}
		}
		out[m[1]] = cols
	}
	if len(out) < 20 {
		t.Fatalf("parsed %d tables from v3_bronze_schema.sql; the parser is broken", len(out))
	}
	return out
}

func sortedColumnKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
