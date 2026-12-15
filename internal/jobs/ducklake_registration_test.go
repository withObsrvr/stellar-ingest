package jobs

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/withObsrvr/stellar-ingest/internal/adapters"
	"github.com/withObsrvr/stellar-ingest/internal/domain"
	"github.com/withObsrvr/stellar-ingest/internal/fixtures"
)

// TestDuckLakeRegistrationProbe compares the existing named-column insert
// with strict registration of the same files, using isolated file catalogs.
// Set DUCKLAKE_REGISTRATION_EXTENSION to a matching ducklake extension file.
func TestDuckLakeRegistrationProbe(t *testing.T) {
	extension := os.Getenv("DUCKLAKE_REGISTRATION_EXTENSION")
	if extension == "" {
		t.Skip("set DUCKLAKE_REGISTRATION_EXTENSION to run the DuckLake registration probe")
	}
	scrubEnv(t)
	for _, fixture := range fixtures.Names(t) {
		t.Run(fixture, func(t *testing.T) {
			probeDuckLakeRegistration(t, extension, fixture)
		})
	}
}

func probeDuckLakeRegistration(t *testing.T, extension, fixture string) {
	t.Helper()
	root := t.TempDir()
	fixtureDir := filepath.Join("..", "..", "testdata", "fixtures", fixture)
	meta, _ := fixtures.LoadMeta(t, fixture)
	raw := fixtures.Materialize(t, fixtureDir, root)
	bronze := runFixture(t, meta, raw, filepath.Join(root, "output"))
	attempt := filepath.Dir(bronze)
	manifest, err := domain.ReadAttemptManifest(filepath.Join(attempt, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	schema, err := os.ReadFile(filepath.Join("..", "adapters", "v3_bronze_schema.sql"))
	if err != nil {
		t.Fatal(err)
	}
	db, err := adapters.OpenDuckDB()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	exec := func(stmt string) {
		t.Helper()
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	exec("SET memory_limit = '1GiB'")
	exec("SET threads = 2")
	exec("SET temp_directory = " + quoteLiteral(filepath.Join(root, "spill")))
	exec("SET max_temp_directory_size = '8GiB'")
	exec("LOAD " + quoteLiteral(extension))
	var engineVersion, extensionVersion string
	if err := db.QueryRow("SELECT version(), extension_version FROM duckdb_extensions() WHERE extension_name = 'ducklake' AND loaded").
		Scan(&engineVersion, &extensionVersion); err != nil {
		t.Fatal(err)
	}
	t.Logf("DuckDB %s, DuckLake %s", engineVersion, extensionVersion)
	for _, catalog := range []string{"inserted", "registered"} {
		exec(fmt.Sprintf("ATTACH %s AS %s (DATA_PATH %s)",
			quoteLiteral("ducklake:"+filepath.Join(root, catalog+".db")), catalog,
			quoteLiteral(filepath.Join(root, catalog))))
		exec("CREATE SCHEMA " + catalog + ".bronze_store")
		exec(strings.ReplaceAll(string(schema), "bronze_store.", catalog+".bronze_store."))
	}
	for _, output := range sortedKeys(manifest.Tables) {
		table := manifest.Tables[output]
		if table.Rows == 0 {
			continue
		}
		name := domain.MapToDuckLakeTable(output)
		if name == "" {
			t.Fatalf("missing target table for %s", output)
		}
		baseline, candidate := "inserted.bronze_store."+name, "registered.bronze_store."+name
		exec("ALTER TABLE " + baseline + " SET PARTITIONED BY (ledger_range)")
		exec("ALTER TABLE " + candidate + " SET PARTITIONED BY (ledger_range)")

		files := make([]string, 0, len(table.Files))
		for _, file := range table.Files {
			files = append(files, quoteLiteral(filepath.Join(attempt, file.Path)))
		}
		fileList := "[" + strings.Join(files, ", ") + "]"
		exec(fmt.Sprintf("INSERT INTO %s BY NAME SELECT * FROM read_parquet(%s, hive_partitioning = false)", baseline, fileList))
		exec(fmt.Sprintf("CALL ducklake_add_data_files('registered', %s, %s, schema => 'bronze_store', hive_partitioning => true)",
			quoteLiteral(name), fileList))

		var count, differences int64
		query := fmt.Sprintf(`SELECT (SELECT count(*) FROM %[1]s), (
			SELECT count(*) FROM (
				(SELECT * FROM %[1]s EXCEPT ALL SELECT * FROM %[2]s)
				UNION ALL
				(SELECT * FROM %[2]s EXCEPT ALL SELECT * FROM %[1]s)
			))`, candidate, baseline)
		if err := db.QueryRow(query).Scan(&count, &differences); err != nil {
			t.Fatal(err)
		}
		if count != table.Rows || differences != 0 {
			t.Fatalf("%s: registered %d rows, manifest has %d, %d rows differ from insert", name, count, table.Rows, differences)
		}
	}
}
