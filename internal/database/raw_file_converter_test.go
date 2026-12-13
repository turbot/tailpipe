package database

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/turbot/tailpipe-plugin-sdk/events"
	"github.com/turbot/tailpipe-plugin-sdk/schema"
)

func writeTestFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func readJsonl(t *testing.T, path string) []map[string]any {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var rows []map[string]any
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var row map[string]any
		if err := json.Unmarshal(sc.Bytes(), &row); err != nil {
			t.Fatalf("bad JSONL line %q: %v", sc.Text(), err)
		}
		rows = append(rows, row)
	}
	return rows
}

func testEnrichment() *schema.SourceEnrichment {
	e := &schema.SourceEnrichment{}
	e.CommonFields.TpSourceType = "test_source"
	name := "my-file.csv"
	e.CommonFields.TpSourceName = &name
	return e
}

func convertForTest(t *testing.T, raw *events.RawFile, s *schema.TableSchema) ([]map[string]any, int64, error) {
	t.Helper()
	c, err := NewRawFileConverter(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	dest := filepath.Join(t.TempDir(), "out.jsonl")
	n, err := c.Convert(context.Background(), raw, s, "my_table", "my_partition", dest, time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	if err != nil {
		return nil, 0, err
	}
	return readJsonl(t, dest), n, nil
}

func Test_RawFileConverter_CSV(t *testing.T) {
	dir := t.TempDir()
	// a quote in the file name and a non-default delimiter and header
	path := writeTestFile(t, dir, "it's a file.csv", "id;when;Name;extra\n1;2026-03-04;alice;x\n2;2026-03-05;bob;y\n")
	raw := &events.RawFile{
		Path:             path,
		OriginalName:     "it's a file.csv",
		FormatType:       "delimited",
		ReadOptions:      []string{"delim=';'", "header=true", "all_varchar=true"},
		SourceEnrichment: testEnrichment(),
	}
	s := &schema.TableSchema{Columns: []*schema.ColumnSchema{
		{ColumnName: "id", SourceName: "id", Type: "integer"},
		{ColumnName: "user_name", SourceName: "Name", Type: "varchar"},
		{ColumnName: "tp_timestamp", Transform: "strptime(\"when\", '%Y-%m-%d')", Type: "timestamp"},
		{ColumnName: "missing_col", SourceName: "not_in_file", Type: "varchar"},
		{ColumnName: "tp_id", SourceName: "tp_id", Type: "varchar"},
	}}

	rows, n, err := convertForTest(t, raw, s)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 || len(rows) != 2 {
		t.Fatalf("want 2 rows, got count %d, rows %d", n, len(rows))
	}
	r := rows[0]
	// mapped column
	if r["user_name"] != "alice" {
		t.Errorf("user_name = %v", r["user_name"])
	}
	// as the plugin SDK did, the source column of a mapping stays in the output too (the converter ignores it)
	if r["Name"] != "alice" {
		t.Errorf("source column Name should pass through: %v", r)
	}
	// unmapped source columns pass through, and all_varchar is honoured
	if r["extra"] != "x" || r["id"] != "1" {
		t.Errorf("pass through / all_varchar wrong: %v", r)
	}
	// transform
	if !strings.HasPrefix(r["tp_timestamp"].(string), "2026-03-04") {
		t.Errorf("tp_timestamp = %v", r["tp_timestamp"])
	}
	// a column missing from the file is left out
	if _, ok := r["missing_col"]; ok {
		t.Errorf("missing_col should not be set: %v", r)
	}
	// tp columns
	if r["tp_table"] != "my_table" || r["tp_partition"] != "my_partition" {
		t.Errorf("hive fields wrong: %v", r)
	}
	if r["tp_ingest_timestamp"] != "2026-01-02T03:04:05Z" {
		t.Errorf("tp_ingest_timestamp = %v", r["tp_ingest_timestamp"])
	}
	if id, _ := r["tp_id"].(string); len(id) != 36 {
		t.Errorf("tp_id should be a generated uuid: %v", r["tp_id"])
	}
	if r["tp_source_type"] != "test_source" || r["tp_source_name"] != "my-file.csv" {
		t.Errorf("source enrichment not applied: %v", r)
	}
	// the raw file is left as it was
	if b, _ := os.ReadFile(path); !strings.HasPrefix(string(b), "id;when") {
		t.Errorf("raw file changed")
	}
}

func Test_RawFileConverter_SourceEnrichmentOverridesFile(t *testing.T) {
	dir := t.TempDir()
	path := writeTestFile(t, dir, "a.csv", "a,tp_source_name\n1,from_file\n")
	raw := &events.RawFile{Path: path, FormatType: "delimited", ReadOptions: []string{"delim=','", "header=true"}, SourceEnrichment: testEnrichment()}
	rows, _, err := convertForTest(t, raw, &schema.TableSchema{})
	if err != nil {
		t.Fatal(err)
	}
	if rows[0]["tp_source_name"] != "my-file.csv" {
		t.Errorf("a source value should replace the file's: %v", rows[0])
	}
}

func Test_RawFileConverter_NoSourceEnrichment(t *testing.T) {
	dir := t.TempDir()
	path := writeTestFile(t, dir, "a.csv", "a\n1\n")
	raw := &events.RawFile{Path: path, FormatType: "delimited", ReadOptions: []string{"header=true"}}
	rows, _, err := convertForTest(t, raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rows[0]["tp_table"] != "my_table" {
		t.Errorf("%v", rows[0])
	}
}

func Test_RawFileConverter_JSONL(t *testing.T) {
	dir := t.TempDir()
	path := writeTestFile(t, dir, "a.jsonl", `{"id": 1, "who": "alice", "nested": {"a": 1}}`+"\n"+`{"id": 2, "who": "bob", "nested": {"a": 2}}`+"\n")
	raw := &events.RawFile{Path: path, FormatType: "jsonl", ReadOptions: []string{"format='newline_delimited'"}, SourceEnrichment: testEnrichment()}
	s := &schema.TableSchema{Columns: []*schema.ColumnSchema{
		{ColumnName: "who_upper", Transform: `upper(who)`, Type: "varchar"},
	}}
	rows, n, err := convertForTest(t, raw, s)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("rows = %d", n)
	}
	if rows[1]["who_upper"] != "BOB" || rows[1]["who"] != "bob" {
		t.Errorf("%v", rows[1])
	}
	if nested, _ := rows[0]["nested"].(map[string]any); nested["a"] != float64(1) {
		t.Errorf("nested value lost: %v", rows[0])
	}
}

func Test_RawFileConverter_Errors(t *testing.T) {
	dir := t.TempDir()
	path := writeTestFile(t, dir, "a.csv", "a\n1\n")
	tests := []struct {
		name    string
		raw     *events.RawFile
		wantErr string
	}{
		{"unknown format", &events.RawFile{Path: path, OriginalName: "a.csv", FormatType: "regex"}, "does not convert files of format 'regex'"},
		{"no path", &events.RawFile{OriginalName: "a.csv", FormatType: "delimited"}, "no file path"},
		{"option with trailing sql", &events.RawFile{Path: path, FormatType: "delimited", ReadOptions: []string{"header=true) ; drop table x; --"}}, ""},
		{"option injection", &events.RawFile{Path: path, FormatType: "delimited", ReadOptions: []string{"x') from read_csv('/etc/passwd"}}, "invalid read option"},
		{"missing file", &events.RawFile{Path: filepath.Join(dir, "gone.csv"), OriginalName: "gone.csv", FormatType: "delimited"}, "gone.csv"},
		{"bad option value", &events.RawFile{Path: path, OriginalName: "a.csv", FormatType: "delimited", ReadOptions: []string{"nonsense_option=1"}}, "a.csv"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := convertForTest(t, tt.raw, &schema.TableSchema{})
			if err == nil {
				t.Fatal("expected an error")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error %q should contain %q", err, tt.wantErr)
			}
		})
	}
}

func Test_RawFileConverter_ClosedAndReused(t *testing.T) {
	dir := t.TempDir()
	path := writeTestFile(t, dir, "a.csv", "a\n1\n")
	raw := &events.RawFile{Path: path, FormatType: "delimited", ReadOptions: []string{"header=true"}}
	c, err := NewRawFileConverter("")
	if err != nil {
		t.Fatal(err)
	}
	// one converter converts file after file: the temp table of one never leaks into the next
	for i := 0; i < 3; i++ {
		dest := filepath.Join(dir, "out"+string(rune('a'+i))+".jsonl")
		if n, err := c.Convert(context.Background(), raw, nil, "t", "p", dest, time.Now()); err != nil || n != 1 {
			t.Fatalf("round %d: n=%d err=%v", i, n, err)
		}
	}
	c.Close()
	if _, err := c.Convert(context.Background(), raw, nil, "t", "p", filepath.Join(dir, "x.jsonl"), time.Now()); err == nil {
		t.Error("a closed converter should return an error")
	}
	// closing again, or a nil converter, is fine
	c.Close()
	var nilConv *RawFileConverter
	nilConv.Close()
}
