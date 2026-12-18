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
	"github.com/turbot/tailpipe-plugin-sdk/formats"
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
	n, invalid, err := c.Convert(context.Background(), raw, s, "my_table", "my_partition", dest, time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	if err != nil {
		return nil, 0, err
	}
	if invalid != nil {
		t.Fatalf("unexpected invalid rows: %v", invalid)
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
		if n, _, err := c.Convert(context.Background(), raw, nil, "t", "p", dest, time.Now()); err != nil || n != 1 {
			t.Fatalf("round %d: n=%d err=%v", i, n, err)
		}
	}
	c.Close()
	if _, _, err := c.Convert(context.Background(), raw, nil, "t", "p", filepath.Join(dir, "x.jsonl"), time.Now()); err == nil {
		t.Error("a closed converter should return an error")
	}
	// closing again, or a nil converter, is fine
	c.Close()
	var nilConv *RawFileConverter
	nilConv.Close()
}

func ptr[T any](v T) *T { return &v }

// every option of the delimited format the docs list is passed to read_csv as the plugin SDK writes it
func Test_RawFileConverter_EveryDelimitedOption(t *testing.T) {
	dir := t.TempDir()
	// a header, a comment line, a NULL marker, a quoted NULL, a short row, a date, a timestamp,
	// a decimal with a comma, and a field with an escaped quote
	csv := "# a comment\n" +
		"Id|Full Name|Born|Seen|Score|Note|Missing\n" +
		"1|\"al\\\"ice\"|04/03/2026|2026-03-04 05:06:07|1,5|NULL|\n" +
		"2|bob|05/03/2026|2026-03-05 05:06:07|2,25\n" +
		"3|carol|06/03/2026|2026-03-06 05:06:07|3,5|n|m\n"
	path := writeTestFile(t, dir, "all.csv", csv)

	d := &formats.Delimited{
		AllVarchar:       ptr(false),
		AllowQuotedNulls: ptr(true),
		Comment:          ptr("#"),
		DateFormat:       ptr("%d/%m/%Y"),
		DecimalSeparator: ptr(","),
		Delimiter:        ptr("|"),
		Escape:           ptr("\\"),
		Filename:         ptr(true),
		Header:           ptr(true),
		IgnoreErrors:     ptr(true),
		MaxLineSize:      ptr(1048576),
		NewLine:          ptr(`\n`),
		NormalizeNames:   ptr(true),
		NullPadding:      ptr(true),
		NullStr:          ptr("NULL"),
		Quote:            ptr("\""),
		SampleSize:       ptr(100),
		TimestampFormat:  ptr("%Y-%m-%d %H:%M:%S"),
	}
	raw := &events.RawFile{Path: path, OriginalName: "all.csv", FormatType: "delimited", ReadOptions: d.GetCsvOpts()}

	rows, n, err := convertForTest(t, raw, &schema.TableSchema{})
	if err != nil {
		t.Fatal(err)
	}
	if n != 3 || len(rows) != 3 {
		t.Fatalf("want 3 rows, got count %d rows %v", n, rows)
	}
	r := rows[0]
	// normalize_names, quote and escape
	if r["full_name"] != `al"ice` {
		t.Errorf("full_name = %v (row %v)", r["full_name"], r)
	}
	// null_str
	if v, ok := r["note"]; !ok || v != nil {
		t.Errorf("note should be null: %v", r)
	}
	// date_format and timestamp_format
	if !strings.HasPrefix(r["born"].(string), "2026-03-04") || !strings.HasPrefix(r["seen"].(string), "2026-03-04") {
		t.Errorf("date parsing: %v", r)
	}
	// decimal_separator
	if r["score"] != 1.5 {
		t.Errorf("score = %v", r["score"])
	}
	// filename
	if !strings.HasSuffix(r["filename"].(string), "all.csv") {
		t.Errorf("filename = %v", r["filename"])
	}
	// null_padding
	if rows[1]["missing"] != nil {
		t.Errorf("short row not padded: %v", rows[1])
	}
}

// force_not_null: a value of the listed columns which matches null_str is kept as an empty value.
// The plugin SDK writes the option as force_not_null=a,b: DuckDB takes a list
func Test_RawFileConverter_ForceNotNull(t *testing.T) {
	dir := t.TempDir()
	path := writeTestFile(t, dir, "f.csv", "a,b,c\n,,\n")
	d := &formats.Delimited{ForceNotNull: &[]string{"a", "c"}}
	raw := &events.RawFile{Path: path, FormatType: "delimited", ReadOptions: d.GetCsvOpts()}
	rows, _, err := convertForTest(t, raw, &schema.TableSchema{})
	if err != nil {
		t.Fatal(err)
	}
	if rows[0]["a"] != "" || rows[0]["b"] != nil || rows[0]["c"] != "" {
		t.Errorf("force_not_null: %v", rows[0])
	}
}

// both options of the JSONL format
func Test_RawFileConverter_EveryJsonlOption(t *testing.T) {
	dir := t.TempDir()
	path := writeTestFile(t, dir, "a.jsonl", `{"id": 1, "when": "04/03/2026"}`+"\n"+`{"id": 2, "when": "05/03/2026"}`+"\n")
	j := &formats.JsonLines{SampleSize: ptr(-1), DateFormat: ptr("%d/%m/%Y")}
	raw := &events.RawFile{Path: path, FormatType: "jsonl", ReadOptions: j.GetReadJsonOpts()}
	rows, n, err := convertForTest(t, raw, &schema.TableSchema{})
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 || !strings.HasPrefix(rows[0]["when"].(string), "2026-03-04") {
		t.Errorf("date_format not applied: %v", rows)
	}
}

func Test_normaliseCsvReadOption(t *testing.T) {
	tests := map[string]string{
		"date_format='%d/%m/%Y'": "dateformat='%d/%m/%Y'",
		"timestamp_format='%Y'":  "timestampformat='%Y'",
		"null_str='NULL'":        "nullstr='NULL'",
		"force_not_null=a,b":     "force_not_null=['a', 'b']",
		"force_not_null=it's":    "force_not_null=['it''s']",
		"force_not_null=['a']":   "force_not_null=['a']",
		"delim=','":              "delim=','",
		"header=true":            "header=true",
		"no equals sign":         "no equals sign",
	}
	for in, want := range tests {
		if got := normaliseCsvReadOption(in); got != want {
			t.Errorf("%q -> %q, want %q", in, got, want)
		}
	}
}
