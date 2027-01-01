package collector

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/marcboeker/go-duckdb/v2"
	"github.com/turbot/pipe-fittings/v2/app_specific"
	"github.com/turbot/pipe-fittings/v2/workspace_profile"
	"github.com/turbot/tailpipe-plugin-sdk/events"
	"github.com/turbot/tailpipe-plugin-sdk/schema"
	"github.com/turbot/tailpipe-plugin-sdk/table"
	"github.com/turbot/tailpipe/internal/config"
	"github.com/turbot/tailpipe/internal/database"
)

func newRawFileTestCollector(t *testing.T, withSchema bool) *Collector {
	t.Helper()
	dir := t.TempDir()
	p := &config.Partition{TableName: "my_table"}
	p.ShortName = "my_part"
	c := &Collector{partition: p, sourcePath: dir, collectionTempDir: dir}
	if withSchema {
		c.rawFileSchema = &schema.TableSchema{Columns: []*schema.ColumnSchema{
			{ColumnName: "who", SourceName: "Name", Type: "varchar"},
		}}
	}
	t.Cleanup(func() { c.rawFileConverter.Close() })
	return c
}

func Test_handleRawFileChunk_writesTheChunkJSONL(t *testing.T) {
	c := newRawFileTestCollector(t, true)
	raw := filepath.Join(t.TempDir(), "in.csv")
	if err := os.WriteFile(raw, []byte("Name\nalice\nbob\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ev := events.NewRawFileChunkEvent("exec1", 3, &events.RawFile{
		Path: raw, OriginalName: "in.csv", FormatType: "delimited", ReadOptions: []string{"header=true"},
	})
	if err := c.handleRawFileChunk(context.Background(), ev); err != nil {
		t.Fatal(err)
	}

	// the file is where the parquet converter looks for chunk 3 of this execution
	out, err := os.ReadFile(filepath.Join(c.sourcePath, table.ExecutionIdToJsonlFileName("exec1", 3)))
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(out), "\n"); n != 2 {
		t.Errorf("want 2 rows, got %d: %s", n, out)
	}
	if !strings.Contains(string(out), `"who":"alice"`) || !strings.Contains(string(out), `"tp_partition":"my_part"`) {
		t.Errorf("unexpected rows: %s", out)
	}
	// the user's file is untouched
	if _, err := os.Stat(raw); err != nil {
		t.Errorf("raw file should be left alone: %v", err)
	}
	// the rows are counted, and add to what the plugin reports
	if got := c.status.rowsReceived(); got != 2 {
		t.Errorf("rows received = %d", got)
	}
	c.status.RowsReceived = 5
	if got := c.status.rowsEnriched(); got != 2 {
		t.Errorf("rows enriched = %d", got)
	}
	if got := c.status.rowsReceived(); got != 7 {
		t.Errorf("rows received = %d", got)
	}
}

func Test_handleRawFileChunk_notACSVOrJSONLTable(t *testing.T) {
	c := newRawFileTestCollector(t, false)
	ev := events.NewRawFileChunkEvent("exec1", 0, &events.RawFile{Path: "x", FormatType: "delimited"})
	err := c.handleRawFileChunk(context.Background(), ev)
	if err == nil || !strings.Contains(err.Error(), "before the table was set up") {
		t.Fatalf("got %v", err)
	}
}

func Test_handleRawFileChunk_unreadableFile(t *testing.T) {
	c := newRawFileTestCollector(t, true)
	ev := events.NewRawFileChunkEvent("exec1", 0, &events.RawFile{Path: filepath.Join(t.TempDir(), "gone.csv"), OriginalName: "gone.csv", FormatType: "delimited"})
	err := c.handleRawFileChunk(context.Background(), ev)
	if err == nil || !strings.Contains(err.Error(), "gone.csv") {
		t.Fatalf("got %v", err)
	}
	if got := c.status.rowsReceived(); got != 0 {
		t.Errorf("a failed file has no rows: %d", got)
	}
}

// a cancelled collection still converts the raw files it has received: the plugin has already saved its collection
// state past them, so a dropped file is never collected again
func Test_handleRawFileChunk_convertsAfterCancel(t *testing.T) {
	c := newRawFileTestCollector(t, true)
	raw := filepath.Join(t.TempDir(), "in.csv")
	if err := os.WriteFile(raw, []byte("Name\nalice\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ev := events.NewRawFileChunkEvent("exec1", 0, &events.RawFile{Path: raw, FormatType: "delimited", ReadOptions: []string{"header=true"}})
	if err := c.handleRawFileChunk(ctx, ev); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(c.sourcePath, table.ExecutionIdToJsonlFileName("exec1", 0))); err != nil {
		t.Fatalf("the chunk was not converted: %v", err)
	}
}

// A raw chunk event is converted, for a table whatever its format block says (a plugin's own table has none), and
// then handed to the parquet convertor as the chunk of that name. The DuckDB here has no DuckLake, so the convertor's
// own work fails at creating the table, after the raw file was converted and the schema was set for it.
func Test_handlePluginEvent_rawChunkWithNoFormatBlock(t *testing.T) {
	prevDir, prevProfile := app_specific.InstallDir, config.GlobalWorkspaceProfile
	app_specific.InstallDir = t.TempDir()
	config.GlobalWorkspaceProfile = &workspace_profile.TailpipeWorkspaceProfile{ProfileName: "test"}
	t.Cleanup(func() { app_specific.InstallDir, config.GlobalWorkspaceProfile = prevDir, prevProfile })

	sqlDb, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDb.Close()
	db := &database.DuckDb{DB: sqlDb}

	c := newRawFileTestCollector(t, false)
	// the partition has no format and no custom table, as a plugin's own table does not
	if c.partition.GetFormat() != nil {
		t.Fatal("the test partition should have no format")
	}
	c.pluginSchema = &schema.TableSchema{Columns: []*schema.ColumnSchema{
		{ColumnName: "who", SourceName: "Name", Type: "varchar"},
	}}
	c.execution = &execution{completionChan: make(chan error, 1)}
	c.parquetConvertor, err = database.NewParquetConverter(context.Background(), func() {}, "exec1", c.partition, c.sourcePath, c.pluginSchema, c.updateRowCount, db)
	if err != nil {
		t.Fatal(err)
	}

	raw := filepath.Join(t.TempDir(), "in.csv")
	if err := os.WriteFile(raw, []byte("Name\nalice\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ev := events.NewRawFileChunkEvent("exec1", 0, &events.RawFile{Path: raw, FormatType: "delimited", ReadOptions: []string{"header=true"}})
	c.handlePluginEvent(context.Background(), ev)

	if c.rawFileSchema == nil || c.rawFileSchema.Columns[0].SourceName != "Name" {
		t.Errorf("the raw file schema should keep the source names: %+v", c.rawFileSchema)
	}
	if _, err := os.Stat(filepath.Join(c.sourcePath, table.ExecutionIdToJsonlFileName("exec1", 0))); err != nil {
		t.Errorf("the chunk was not converted: %v", err)
	}
	if got := c.status.rowsReceived(); got != 1 {
		t.Errorf("rows received = %d", got)
	}
	if c.execution.error != nil && strings.Contains(c.execution.error.Error(), "before the table was set up") {
		t.Errorf("the raw file was refused: %v", c.execution.error)
	}
}
