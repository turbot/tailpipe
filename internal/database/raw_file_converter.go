package database

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"regexp"
	"sort"
	"strings"
	"time"

	_ "github.com/marcboeker/go-duckdb/v2"
	"github.com/turbot/tailpipe-plugin-sdk/constants"
	"github.com/turbot/tailpipe-plugin-sdk/events"
	"github.com/turbot/tailpipe-plugin-sdk/schema"
)

// readOptionNameRegex is the form of the name in a read option, which the plugin writes as name=value
var readOptionNameRegex = regexp.MustCompile(`^[a-z_][a-z0-9_]*\s*=`)

// RawFileConverter converts the raw CSV (delimited) and JSONL files a plugin hands over into the JSONL files
// the Converter reads. It reads the raw files with its own in-memory DuckDB, applies the table's column mappings and
// transforms, and adds the tp_ columns, as the plugin SDK did before the CLI took the conversion over.
//
// It converts one file at a time: it is not safe for concurrent use.
type RawFileConverter struct {
	db *sql.DB
}

// NewRawFileConverter creates a RawFileConverter. tempDir, if set, is where DuckDB spills to disk.
func NewRawFileConverter(tempDir string) (*RawFileConverter, error) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, fmt.Errorf("error opening duckdb: %w", err)
	}
	// the conversion uses a temp table, which belongs to a connection: use just the one
	db.SetMaxOpenConns(1)
	if tempDir != "" {
		if _, err := db.Exec("set temp_directory = ?;", tempDir); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("failed to set temp_directory: %w", err)
		}
	}
	return &RawFileConverter{db: db}, nil
}

// Close releases the DuckDB connection
func (c *RawFileConverter) Close() {
	if c == nil || c.db == nil {
		return
	}
	if err := c.db.Close(); err != nil {
		slog.Error("RawFileConverter: error closing db", "error", err)
	}
	c.db = nil
}

// Convert reads the raw file and writes its rows, mapped, transformed and with the tp_ columns, to destFile as JSONL.
// tableSchema is the full schema of the table the plugin returned from Collect. It returns the number of rows read.
func (c *RawFileConverter) Convert(ctx context.Context, raw *events.RawFile, tableSchema *schema.TableSchema, table, partition, destFile string, ingestionTime time.Time) (rowCount int64, err error) {
	if c == nil || c.db == nil {
		return 0, fmt.Errorf("the raw file converter is closed")
	}

	readSql, err := getReadRawFileSql(raw)
	if err != nil {
		return 0, err
	}

	// NOTE: a single connection, as the temp table belongs to it
	conn, err := c.db.Conn(ctx)
	if err != nil {
		return 0, fmt.Errorf("error getting duckdb connection: %w", err)
	}
	defer conn.Close()

	// read all columns of the file into a temp table, and get their names
	if _, err := conn.ExecContext(ctx, "drop table if exists temp_data;"); err != nil {
		return 0, err
	}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("create temp table temp_data as select * from %s;", readSql)); err != nil {
		return 0, fmt.Errorf("failed to read %s: %w", displayName(raw), err)
	}
	defer func() {
		if _, dropErr := conn.ExecContext(context.WithoutCancel(ctx), "drop table if exists temp_data;"); dropErr != nil && err == nil {
			err = dropErr
		}
	}()

	var columnsStr string
	if err := conn.QueryRowContext(ctx, "select string_agg(name, ',') from pragma_table_info('temp_data');").Scan(&columnsStr); err != nil {
		// a file with no columns has a null string
		return 0, fmt.Errorf("failed to read the columns of %s: %w", displayName(raw), err)
	}
	columns := strings.Split(columnsStr, ",")

	copyQuery := getRawFileCopyQuery(table, partition, destFile, columns, tableSchema, ingestionTime, raw.SourceEnrichment)
	if _, err := conn.ExecContext(ctx, copyQuery); err != nil {
		return 0, fmt.Errorf("failed to convert %s: %w", displayName(raw), err)
	}

	if err := conn.QueryRowContext(ctx, "select count(*) from temp_data;").Scan(&rowCount); err != nil {
		return 0, err
	}
	return rowCount, nil
}

func displayName(raw *events.RawFile) string {
	if raw.OriginalName != "" {
		return raw.OriginalName
	}
	return raw.Path
}

// escapeSqlString escapes a value for use inside a single quoted SQL string
func escapeSqlString(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

// escapeSqlIdentifier escapes a value for use inside a double quoted SQL identifier
func escapeSqlIdentifier(s string) string {
	return strings.ReplaceAll(s, `"`, `""`)
}

// getReadRawFileSql generates the SQL to read the raw file, based on its format
// (for the delimited format, DuckDB's read_csv; for jsonl, read_json)
func getReadRawFileSql(raw *events.RawFile) (string, error) {
	var readFunc string
	switch raw.FormatType {
	case constants.SourceFormatDelimited:
		readFunc = "read_csv"
	case constants.SourceFormatJsonl:
		readFunc = "read_json"
	default:
		return "", fmt.Errorf("cannot convert %s: Tailpipe does not convert files of format '%s'", displayName(raw), raw.FormatType)
	}
	if raw.Path == "" {
		return "", fmt.Errorf("cannot convert %s: the plugin sent no file path", displayName(raw))
	}

	// the read options are DuckDB named parameters, written by the plugin as name=value. Each must start with a name,
	// so that what we put into the query is a list of parameters. The names of some CSV options, and the value of
	// force_not_null, are rewritten for the DuckDB in this CLI (see normaliseCsvReadOption)
	var readOptions []string
	for _, opt := range raw.ReadOptions {
		if !readOptionNameRegex.MatchString(opt) {
			return "", fmt.Errorf("cannot convert %s: invalid read option '%s'", displayName(raw), opt)
		}
		if raw.FormatType == constants.SourceFormatDelimited {
			opt = normaliseCsvReadOption(opt)
		}
		readOptions = append(readOptions, opt)
	}
	opts := ""
	if len(readOptions) > 0 {
		opts = ", " + strings.Join(readOptions, ", ")
	}
	return fmt.Sprintf("%s('%s'%s)", readFunc, escapeSqlString(raw.Path), opts), nil
}

// csvOptionNames maps the names the plugin SDK writes for some read_csv options to the names of the DuckDB in this
// CLI: the DuckDB the SDK used took the first, the one here takes the second
var csvOptionNames = map[string]string{
	"date_format":      "dateformat",
	"timestamp_format": "timestampformat",
	"null_str":         "nullstr",
}

// normaliseCsvReadOption rewrites a read_csv option the way this CLI's DuckDB takes it:
//   - the option names of csvOptionNames
//   - force_not_null, which the SDK writes as force_not_null=a,b, as the list DuckDB expects: ['a','b']
func normaliseCsvReadOption(opt string) string {
	name, value, found := strings.Cut(opt, "=")
	if !found {
		return opt
	}
	name = strings.ToLower(strings.TrimSpace(name))
	if newName, ok := csvOptionNames[name]; ok {
		name = newName
	}
	value = strings.TrimSpace(value)
	if name == "force_not_null" && !strings.HasPrefix(value, "[") {
		var items []string
		for _, col := range strings.Split(value, ",") {
			items = append(items, fmt.Sprintf("'%s'", escapeSqlString(strings.TrimSpace(col))))
		}
		value = "[" + strings.Join(items, ", ") + "]"
	}
	return name + "=" + value
}

// getRawFileCommonFieldsSelectClauses generates the SQL clauses to select the common fields which we are able to
// auto populate
func getRawFileCommonFieldsSelectClauses(table, partition string, ingestionTime time.Time, sourceEnrichment *schema.SourceEnrichment) map[string]string {
	var commonFieldsClauses = map[string]string{
		"tp_table":            fmt.Sprintf("'%s' as tp_table", escapeSqlString(table)),
		"tp_partition":        fmt.Sprintf("'%s' as tp_partition", escapeSqlString(partition)),
		"tp_id":               "gen_random_uuid() as tp_id",
		"tp_ingest_timestamp": fmt.Sprintf("'%s' as tp_ingest_timestamp", ingestionTime.Format(time.RFC3339)),
	}

	if sourceEnrichment == nil {
		return commonFieldsClauses
	}

	// merge in source common fields
	// NOTE: these have precedence over any source related tp columns which are already populated
	// from the source data - this is by design
	for k, v := range sourceEnrichment.CommonFields.AsMap() {
		// if there a non empty value for this field, include it
		if v != "" {
			commonFieldsClauses[k] = fmt.Sprintf("'%s' as \"%s\"", escapeSqlString(v), escapeSqlIdentifier(k))
		}
	}

	return commonFieldsClauses
}

// getRawFileCopyQuery generates the SQL query to load data from the temp table, enrich it with the column mappings and
// the tp_ columns, and copy it to JSONL
func getRawFileCopyQuery(table, partition, destFile string, sourceColumns []string, tableSchema *schema.TableSchema, ingestionTime time.Time, sourceEnrichment *schema.SourceEnrichment) string {
	// the columns of the source data which are not yet selected
	sourceColumnMap := make(map[string]struct{}, len(sourceColumns))
	for _, col := range sourceColumns {
		sourceColumnMap[col] = struct{}{}
	}

	var selectClauses = make(map[string]string)

	// build mapped columns clauses first
	if tableSchema != nil {
		for _, column := range tableSchema.Columns {
			if column.Transform != "" {
				// add a select clause for the transformed column
				selectClauses[column.ColumnName] = fmt.Sprintf(`%s as "%s"`, column.Transform, escapeSqlIdentifier(column.ColumnName))
				continue
			}

			// perform column mapping, if a source column is specified
			sourceColumn := column.SourceName
			if sourceColumn == "" {
				// if no source column is specified, use the column name
				sourceColumn = column.ColumnName
			}
			// now verify that source column is present in the source data
			if _, ok := sourceColumnMap[sourceColumn]; !ok {
				// skip this column if it is not present in the source data
				continue
			}

			selectClauses[column.ColumnName] = fmt.Sprintf(`"%s" as "%s"`, escapeSqlIdentifier(sourceColumn), escapeSqlIdentifier(column.ColumnName))
			// the output name is now taken: do not select a source column of that name as well
			delete(sourceColumnMap, column.ColumnName)
		}
	}

	// quote all remaining column names and sort them for consistent order
	var remainingColumns []string
	for col := range sourceColumnMap {
		remainingColumns = append(remainingColumns, col)
	}
	sort.Strings(remainingColumns)
	for _, col := range remainingColumns {
		selectClauses[col] = fmt.Sprintf(`"%s"`, escapeSqlIdentifier(col))
	}

	// common fields come after the mapped columns, and replace any column of the same name
	for k, v := range getRawFileCommonFieldsSelectClauses(table, partition, ingestionTime, sourceEnrichment) {
		selectClauses[k] = v
	}

	// a stable order for the clauses
	names := make([]string, 0, len(selectClauses))
	for name := range selectClauses {
		names = append(names, name)
	}
	sort.Strings(names)
	clauses := make([]string, len(names))
	for i, name := range names {
		clauses[i] = selectClauses[name]
	}

	return fmt.Sprintf(`-- Transform and copy data to destination
copy (select
    %s
from temp_data)
to '%s' (
    format json
);`,
		strings.Join(clauses, ",\n    "),
		escapeSqlString(destFile))
}
