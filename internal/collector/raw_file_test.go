package collector

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/turbot/tailpipe-plugin-sdk/events"
	"github.com/turbot/tailpipe-plugin-sdk/schema"
	"github.com/turbot/tailpipe-plugin-sdk/table"
	"github.com/turbot/tailpipe/internal/config"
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
	if err == nil || !strings.Contains(err.Error(), "not a CSV or JSONL table") {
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
