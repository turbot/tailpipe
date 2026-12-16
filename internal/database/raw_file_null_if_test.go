package database

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/turbot/tailpipe-plugin-sdk/events"
	"github.com/turbot/tailpipe-plugin-sdk/schema"
)

// convertRawForNullIf converts a raw file and returns the JSONL rows written, the invalid rows error and the JSONL path
func convertRawForNullIf(t *testing.T, raw *events.RawFile, s *schema.TableSchema) ([]map[string]any, int64, *ConversionError, string) {
	t.Helper()
	c, err := NewRawFileConverter(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	dest := filepath.Join(t.TempDir(), "out.jsonl")
	n, invalid, err := c.Convert(context.Background(), raw, s, "my_table", "my_partition", dest, time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	return readJsonl(t, dest), n, invalid, dest
}

// readAsTyped reads the JSONL the way the Converter does, with the types of the columns: a value that cannot be cast fails it
func readAsTyped(t *testing.T, jsonlPath string, columns map[string]string) error {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var defs []string
	for name, typ := range columns {
		defs = append(defs, fmt.Sprintf(`"%s": '%s'`, name, typ))
	}
	rows, err := db.Query(fmt.Sprintf("select * from read_ndjson('%s', columns = {%s})", escapeSqlString(jsonlPath), strings.Join(defs, ", ")))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
	}
	return rows.Err()
}

func delimitedForTest(t *testing.T, name, content string, opts ...string) *events.RawFile {
	t.Helper()
	path := writeTestFile(t, t.TempDir(), name, content)
	return &events.RawFile{Path: path, OriginalName: name, FormatType: "delimited", ReadOptions: append([]string{"delim=','", "header=true"}, opts...)}
}

const nullIfCsv = "id,ts,status,host\n1,2026-06-05 12:00:00,200,a.example\n2,2026-06-05 12:00:01,-,b.example\n3,2026-06-05 12:00:02,404,-\n"

// the table's null_if value is null in a typed column, so the file's other rows are saved (the file is read as typed)
func Test_RawFileConverter_NullIf_TypedColumn(t *testing.T) {
	s := &schema.TableSchema{NullIf: "-", Columns: []*schema.ColumnSchema{
		{ColumnName: "id", SourceName: "id", Type: "integer"},
		{ColumnName: "status", SourceName: "status", Type: "integer"},
		{ColumnName: "host", SourceName: "host", Type: "varchar"},
	}}
	rows, n, invalid, dest := convertRawForNullIf(t, delimitedForTest(t, "a.csv", nullIfCsv), s)
	if invalid != nil || n != 3 || len(rows) != 3 {
		t.Fatalf("want 3 rows and no invalid rows, got n=%d rows=%d invalid=%v", n, len(rows), invalid)
	}
	// the file's status column holds a `-`, so it was read as text: the values are the text of the file
	if rows[0]["status"] != "200" || rows[1]["status"] != nil || rows[2]["status"] != "404" {
		t.Errorf("status: %v %v %v", rows[0]["status"], rows[1]["status"], rows[2]["status"])
	}
	if err := readAsTyped(t, dest, map[string]string{"id": "integer", "status": "integer", "host": "varchar"}); err != nil {
		t.Errorf("the converted file should read as typed: %v", err)
	}
}

// a text column's null_if value is null too, and a value that merely contains it is not
func Test_RawFileConverter_NullIf_TextColumn(t *testing.T) {
	csv := "host,note\na.example,x\n-,-\n-b,a-\n"
	s := &schema.TableSchema{NullIf: "-", Columns: []*schema.ColumnSchema{{ColumnName: "host", SourceName: "host", Type: "varchar"}}}
	rows, _, _, _ := convertRawForNullIf(t, delimitedForTest(t, "a.csv", csv), s)
	if rows[0]["host"] != "a.example" || rows[1]["host"] != nil || rows[2]["host"] != "-b" {
		t.Errorf("host: %v", rows)
	}
	// a column of the file that is not in the schema is read with the table's null_if value too
	if rows[1]["note"] != nil || rows[2]["note"] != "a-" {
		t.Errorf("note: %v", rows)
	}
}

// a column the file's reader gave a number type is compared as the text of its value
func Test_RawFileConverter_NullIf_NumberColumn(t *testing.T) {
	csv := "id,score\n1,5\n2,0\n3,7\n"
	s := &schema.TableSchema{Columns: []*schema.ColumnSchema{
		{ColumnName: "score", SourceName: "score", Type: "integer", NullIf: "0"},
	}}
	rows, _, invalid, _ := convertRawForNullIf(t, delimitedForTest(t, "a.csv", csv), s)
	if invalid != nil {
		t.Fatal(invalid)
	}
	if rows[0]["score"] != float64(5) || rows[1]["score"] != nil || rows[2]["score"] != float64(7) {
		t.Errorf("score: %v", rows)
	}
	// the table's null_if value on a number column too
	s = &schema.TableSchema{NullIf: "0", Columns: []*schema.ColumnSchema{{ColumnName: "score", SourceName: "score", Type: "integer"}}}
	rows, _, _, dest := convertRawForNullIf(t, delimitedForTest(t, "b.csv", csv), s)
	if rows[1]["score"] != nil || rows[1]["id"] != float64(2) {
		t.Errorf("table null_if on numbers: %v", rows)
	}
	if err := readAsTyped(t, dest, map[string]string{"score": "integer"}); err != nil {
		t.Error(err)
	}
}

// a column's null_if value replaces the table's, for the column it maps; a transform sees the table's
func Test_RawFileConverter_NullIf_ColumnOverridesTable(t *testing.T) {
	csv := "a,b,c\n-,none,-\nx,-,y\n"
	s := &schema.TableSchema{NullIf: "-", Columns: []*schema.ColumnSchema{
		{ColumnName: "a_col", SourceName: "a", Type: "varchar", NullIf: "x"},
		{ColumnName: "b", SourceName: "b", Type: "varchar", NullIf: "none"},
		{ColumnName: "c_upper", Transform: "coalesce(upper(c), 'was null')", Type: "varchar"},
	}}
	rows, _, _, _ := convertRawForNullIf(t, delimitedForTest(t, "a.csv", csv), s)
	// a_col: the column's own value (x) is null, the table's (-) is kept as text
	if rows[0]["a_col"] != "-" || rows[1]["a_col"] != nil {
		t.Errorf("a_col: %v", rows)
	}
	// b: its own value is null; the table's value is not
	if rows[0]["b"] != nil || rows[1]["b"] != "-" {
		t.Errorf("b: %v", rows)
	}
	// the transform reads c with the table's null_if value as null
	if rows[0]["c_upper"] != "was null" || rows[1]["c_upper"] != "Y" {
		t.Errorf("c_upper: %v", rows)
	}
	// the columns the file has which the schema does not map are read with the table's value as null
	if rows[0]["c"] != nil || rows[1]["c"] != "y" {
		t.Errorf("c: %v", rows)
	}
}

// a value that is not the null_if value and cannot be read as its column's type is an error for its own row; the
// file's other rows are written
func Test_RawFileConverter_NullIf_InvalidValue(t *testing.T) {
	csv := "id,status\n1,200\n2,-\n3,abc\n4,500\n5,oops\n"
	s := &schema.TableSchema{NullIf: "-", Columns: []*schema.ColumnSchema{
		{ColumnName: "id", SourceName: "id", Type: "integer"},
		{ColumnName: "status", SourceName: "status", Type: "integer"},
	}}
	rows, n, invalid, dest := convertRawForNullIf(t, delimitedForTest(t, "a.csv", csv), s)
	if n != 5 {
		t.Errorf("rows read = %d, want 5", n)
	}
	if invalid == nil || invalid.RowsAffected != 2 {
		t.Fatalf("want an error for 2 rows, got %v", invalid)
	}
	for _, want := range []string{"a.csv", "2 rows", "status as integer", "'abc'"} {
		if !strings.Contains(invalid.Error(), want) {
			t.Errorf("error %q should contain %q", invalid, want)
		}
	}
	// rows 1, 2 (null status) and 4 are written
	if len(rows) != 3 || rows[0]["id"] != float64(1) || rows[1]["id"] != float64(2) || rows[1]["status"] != nil || rows[2]["id"] != float64(4) {
		t.Errorf("rows written: %v", rows)
	}
	if err := readAsTyped(t, dest, map[string]string{"id": "integer", "status": "integer"}); err != nil {
		t.Errorf("the rows written should read as typed: %v", err)
	}
}

// with no null_if value, a value its column cannot hold is the same error for its own row, never a lost file
func Test_RawFileConverter_InvalidValueWithoutNullIf(t *testing.T) {
	csv := "id,when\n1,2026-01-02\n2,not a date\n3,2026-01-04\n"
	s := &schema.TableSchema{Columns: []*schema.ColumnSchema{
		{ColumnName: "id", SourceName: "id", Type: "integer"},
		{ColumnName: "when", SourceName: "when", Type: "date"},
		{ColumnName: "name", Type: "varchar", SourceName: "not_in_the_file"},
	}}
	rows, n, invalid, _ := convertRawForNullIf(t, delimitedForTest(t, "a.csv", csv), s)
	if n != 3 || invalid == nil || invalid.RowsAffected != 1 || len(rows) != 2 {
		t.Fatalf("n=%d rows=%d invalid=%v", n, len(rows), invalid)
	}
	if !strings.Contains(invalid.Error(), "when as date (for example 'not a date')") {
		t.Errorf("error: %v", invalid)
	}
}

// every row of the file having an invalid value leaves an empty file, not a failed conversion
func Test_RawFileConverter_AllRowsInvalid(t *testing.T) {
	csv := "id\nx\ny\n"
	s := &schema.TableSchema{Columns: []*schema.ColumnSchema{{ColumnName: "id", SourceName: "id", Type: "integer"}}}
	rows, n, invalid, dest := convertRawForNullIf(t, delimitedForTest(t, "a.csv", csv), s)
	if n != 2 || len(rows) != 0 || invalid == nil || invalid.RowsAffected != 2 {
		t.Fatalf("n=%d rows=%d invalid=%v", n, len(rows), invalid)
	}
	if err := readAsTyped(t, dest, map[string]string{"id": "integer"}); err != nil {
		t.Errorf("an empty file should read as typed: %v", err)
	}
}

// a JSONL file: a nested value is left as it is by the table's null_if value, and a scalar one is compared
func Test_RawFileConverter_NullIf_JSONL(t *testing.T) {
	path := writeTestFile(t, t.TempDir(), "a.jsonl", `{"id": 1, "who": "-", "nested": {"a": 1}, "tags": ["-"]}`+"\n"+`{"id": 2, "who": "bob", "nested": {"a": 2}, "tags": []}`+"\n")
	raw := &events.RawFile{Path: path, FormatType: "jsonl", ReadOptions: []string{"format='newline_delimited'"}}
	s := &schema.TableSchema{NullIf: "-", Columns: []*schema.ColumnSchema{{ColumnName: "who", SourceName: "who", Type: "varchar"}}}
	rows, _, invalid, _ := convertRawForNullIf(t, raw, s)
	if invalid != nil || rows[0]["who"] != nil || rows[1]["who"] != "bob" {
		t.Errorf("who: %v %v", rows, invalid)
	}
	if nested, _ := rows[0]["nested"].(map[string]any); nested["a"] != float64(1) {
		t.Errorf("nested value lost: %v", rows[0])
	}
	if tags, _ := rows[0]["tags"].([]any); len(tags) != 1 || tags[0] != "-" {
		t.Errorf("a list is left as it is: %v", rows[0])
	}
}

// a schema with a null_if value for a column whose name needs quoting, and a value with a quote
func Test_RawFileConverter_NullIf_Quoting(t *testing.T) {
	csv := "\"my \"\"col\"\"\",b\nit's,1\nx,2\n"
	s := &schema.TableSchema{NullIf: "it's", Columns: []*schema.ColumnSchema{{ColumnName: "mine", SourceName: `my "col"`, Type: "varchar", NullIf: "x'; drop table temp_data; --"}}}
	rows, _, invalid, _ := convertRawForNullIf(t, delimitedForTest(t, "a.csv", csv), s)
	if invalid != nil || rows[0]["mine"] != "it's" || rows[1]["mine"] != "x" {
		t.Errorf("%v %v", rows, invalid)
	}
}

// a JSONL field which holds both numbers and the null_if value is a JSON column: the value is compared as its text
func Test_RawFileConverter_NullIf_JSONLMixedTypes(t *testing.T) {
	path := writeTestFile(t, t.TempDir(), "m.jsonl", `{"id": 1, "status": 200, "host": "a"}`+"\n"+`{"id": 2, "status": "-", "host": 5}`+"\n"+`{"id": 3, "status": 404, "host": "-"}`+"\n")
	raw := &events.RawFile{Path: path, FormatType: "jsonl", ReadOptions: []string{"format='newline_delimited'"}}
	s := &schema.TableSchema{NullIf: "-", Columns: []*schema.ColumnSchema{
		{ColumnName: "status", SourceName: "status", Type: "integer"},
		{ColumnName: "host", SourceName: "host", Type: "varchar"},
	}}
	rows, n, invalid, dest := convertRawForNullIf(t, raw, s)
	if invalid != nil || n != 3 || len(rows) != 3 {
		t.Fatalf("n=%d rows=%v invalid=%v", n, rows, invalid)
	}
	if rows[1]["status"] != nil || rows[2]["host"] != nil {
		t.Errorf("null_if not applied: %v", rows)
	}
	if err := readAsTyped(t, dest, map[string]string{"status": "integer", "host": "varchar"}); err != nil {
		t.Errorf("the converted file should read as typed: %v", err)
	}
}

// a text value the cast to the type accepts but the reader of the converted file does not is an error for its row,
// not a lost file; a number read as a number is not
func Test_RawFileConverter_InvalidValueTheReaderRejects(t *testing.T) {
	// the first and last rows are valid
	csv := "n,flag,d\n1,true,1.5\n1.5,true,1\n+2,true,1\n3,1,1\n1_000,true,1\n00012,true,1\n4,y,1\n5,no,+2\n6,t,1_000\n7,t,007\n-8,YES,-0.5\n"
	s := &schema.TableSchema{Columns: []*schema.ColumnSchema{
		{ColumnName: "n", SourceName: "n", Type: "integer"},
		{ColumnName: "flag", SourceName: "flag", Type: "boolean"},
		{ColumnName: "d", SourceName: "d", Type: "double"},
	}}
	rows, n, invalid, dest := convertRawForNullIf(t, delimitedForTest(t, "a.csv", csv, "all_varchar=true"), s)
	if n != 11 || invalid == nil || invalid.RowsAffected != 9 || len(rows) != 2 {
		t.Fatalf("n=%d rows=%d invalid=%v", n, len(rows), invalid)
	}
	if err := readAsTyped(t, dest, map[string]string{"n": "integer", "flag": "boolean", "d": "double"}); err != nil {
		t.Errorf("the rows written should read as typed: %v", err)
	}

	// as numbers (the file's reader types the columns), they are read as the number they are
	_, _, invalid, _ = convertRawForNullIf(t, delimitedForTest(t, "b.csv", "n\n1\n2\n"), &schema.TableSchema{Columns: []*schema.ColumnSchema{{ColumnName: "n", SourceName: "n", Type: "integer"}}})
	if invalid != nil {
		t.Errorf("numbers: %v", invalid)
	}
}
