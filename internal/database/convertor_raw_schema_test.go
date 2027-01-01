package database

import (
	"testing"

	"github.com/turbot/tailpipe-plugin-sdk/schema"
	"github.com/turbot/tailpipe/internal/config"
)

func Test_UseSchemaWithSourceFieldsCleared(t *testing.T) {
	full := &schema.TableSchema{Columns: []*schema.ColumnSchema{
		{ColumnName: "who", SourceName: "Name", Type: "varchar"},
		{ColumnName: "ts", Transform: "now()", Type: "timestamp"},
	}}
	w := &Converter{tableSchema: full, Partition: &config.Partition{TableName: "t"}}

	if err := w.UseSchemaWithSourceFieldsCleared(); err != nil {
		t.Fatal(err)
	}
	if got := w.tableSchema.Columns[0].SourceName; got != "who" {
		t.Errorf("source name = %q, want the column name", got)
	}
	if got := w.tableSchema.Columns[1].Transform; got != "" {
		t.Errorf("transform = %q, want it cleared", got)
	}
	// the schema the caller passed in is left as it was: the CLI still needs it to convert the raw files
	if full.Columns[0].SourceName != "Name" || full.Columns[1].Transform != "now()" {
		t.Errorf("the caller's schema was changed: %+v %+v", full.Columns[0], full.Columns[1])
	}
}

// once a chunk has been read with the schema as it is, the schema cannot be changed under it
func Test_UseSchemaWithSourceFieldsCleared_afterFirstChunk(t *testing.T) {
	w := &Converter{tableSchema: &schema.TableSchema{}, Partition: &config.Partition{TableName: "t"}, schemaInUse: true}
	if err := w.UseSchemaWithSourceFieldsCleared(); err == nil {
		t.Fatal("expected an error")
	}
}
