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
	"github.com/turbot/pipe-fittings/v2/utils"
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
// tableSchema is the full schema of the table the plugin returned from Collect.
//
// A table's null_if value (and a column's own) is turned into null as the file is read. A row with a value that is not
// null, and that its column's type cannot hold, is left out of destFile: it is returned as a conversion error whose
// rows are the ones left out, and the file's other rows are written. Any other failure is returned as err.
//
// It returns the number of rows read from the file, those left out included.
func (c *RawFileConverter) Convert(ctx context.Context, raw *events.RawFile, tableSchema *schema.TableSchema, table, partition, destFile string, ingestionTime time.Time) (rowCount int64, invalidRows *ConversionError, err error) {
	if c == nil || c.db == nil {
		return 0, nil, fmt.Errorf("the raw file converter is closed")
	}

	readSql, err := getReadRawFileSql(raw)
	if err != nil {
		return 0, nil, err
	}

	// NOTE: a single connection, as the temp table belongs to it
	conn, err := c.db.Conn(ctx)
	if err != nil {
		return 0, nil, fmt.Errorf("error getting duckdb connection: %w", err)
	}
	defer conn.Close()

	// read all columns of the file into a temp table, and get their names
	if _, err := conn.ExecContext(ctx, "drop table if exists temp_data;"); err != nil {
		return 0, nil, err
	}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("create temp table temp_data as select * from %s;", readSql)); err != nil {
		return 0, nil, fmt.Errorf("failed to read %s: %w", displayName(raw), err)
	}
	defer func() {
		if _, dropErr := conn.ExecContext(context.WithoutCancel(ctx), "drop table if exists temp_data;"); dropErr != nil && err == nil {
			err = dropErr
		}
	}()

	var columnsStr string
	if err := conn.QueryRowContext(ctx, "select string_agg(name, ',') from pragma_table_info('temp_data');").Scan(&columnsStr); err != nil {
		// a file with no columns has a null string
		return 0, nil, fmt.Errorf("failed to read the columns of %s: %w", displayName(raw), err)
	}
	columns := strings.Split(columnsStr, ",")

	// the types of the columns decide which a null_if value can be compared with, and how the values of a column are checked
	var columnTypes map[string]string
	if tableSchema != nil {
		if columnTypes, err = readTempDataColumnTypes(ctx, conn); err != nil {
			return 0, nil, fmt.Errorf("failed to read the columns of %s: %w", displayName(raw), err)
		}
	}
	commonFields := getRawFileCommonFieldsSelectClauses(table, partition, ingestionTime, raw.SourceEnrichment)
	plan := planRawFileConversion(columns, columnTypes, tableSchema, commonFields)

	invalidRows, err = checkRawFileValues(ctx, conn, plan, raw)
	if err != nil {
		return 0, nil, err
	}

	copyQuery := getRawFileCopyQuery(destFile, plan, commonFields)
	if _, err := conn.ExecContext(ctx, copyQuery); err != nil {
		return 0, nil, fmt.Errorf("failed to convert %s: %w", displayName(raw), err)
	}

	if err := conn.QueryRowContext(ctx, "select count(*) from temp_data;").Scan(&rowCount); err != nil {
		return 0, nil, err
	}
	return rowCount, invalidRows, nil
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

// rawFilePlan is how the columns of a raw file are selected: the SQL clauses of the columns of the file and its schema,
// the relation they select from, and the values to check against the types of their columns
type rawFilePlan struct {
	// the relation to select from: temp_data, or temp_data with the table's null_if value turned to null
	from string
	// the select clause of each column, by the name of the column it selects as
	selectClauses map[string]string
	// the values of typed columns, to check that the type can hold them
	checks []rawFileValueCheck
	// the SQL which is true for a row with a value that fails a check, or empty if there are no checks
	invalidRowSql string
}

// rawFileValueCheck is a value of a column with a type which a value of the file may not fit
type rawFileValueCheck struct {
	column     string
	columnType string
	// the SQL of the value, with its null_if value already turned to null
	valueSql string
	// whether the value is read from a text column of the file (see stricterInvalidSql)
	fromText bool
}

// invalidSql is the SQL which is true for a row whose value does not fit the type. A null never fails: a required
// column is checked after, by the Converter
func (c rawFileValueCheck) invalidSql() string {
	invalid := fmt.Sprintf("try_cast(%s as %s) is null", c.valueSql, c.columnType)
	if stricter := stricterInvalidSql(c.valueSql, c.columnType); c.fromText && stricter != "" {
		invalid += " or " + stricter
	}
	return fmt.Sprintf("(%s is not null and (%s))", c.valueSql, invalid)
}

// stricterInvalidSql is SQL which is true for a text value that a cast to the type accepts, and that the reader of the
// converted JSONL does not. That reader takes the text of a number more strictly than a cast does (no decimal point or
// exponent for an integer, no leading +, no underscore, no leading zero before another digit) and a boolean only as
// one of its words. A number the file's reader gave a number type is read as it is, so only a text column is checked.
// It is empty for a type with no such value
func stricterInvalidSql(valueSql, columnType string) string {
	text := fmt.Sprintf("cast(%s as varchar)", valueSql)
	switch columnType {
	case "tinyint", "smallint", "integer", "bigint", "utinyint", "usmallint", "uinteger", "ubigint":
		return fmt.Sprintf(`regexp_matches(%s, '^\s*[+-]?[0-9]*[.eE]|^\s*\+|_|^\s*0[0-9]')`, text)
	case "float", "double":
		return fmt.Sprintf(`regexp_matches(%s, '^\s*\+|_|^\s*0[0-9]|\s$')`, text)
	case "boolean":
		return fmt.Sprintf("lower(%s) not in ('true', 'false', 't', 'f', 'yes', 'no')", text)
	}
	return ""
}

// castCheckedTypes are the column types whose values are checked for a value the type cannot hold: a value cannot
// fail to be a varchar or a blob, and the json and nested types are read by the Converter as they are
var castCheckedTypes = map[string]struct{}{
	"boolean": {}, "tinyint": {}, "smallint": {}, "integer": {}, "bigint": {},
	"utinyint": {}, "usmallint": {}, "uinteger": {}, "ubigint": {},
	"float": {}, "double": {}, "decimal": {},
	"date": {}, "timestamp": {}, "time": {}, "interval": {}, "uuid": {},
}

// readTempDataColumnTypes returns the DuckDB type of each column of the temp_data table, by column name
func readTempDataColumnTypes(ctx context.Context, conn *sql.Conn) (map[string]string, error) {
	rows, err := conn.QueryContext(ctx, "select name, type from pragma_table_info('temp_data');")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	types := make(map[string]string)
	for rows.Next() {
		var name, columnType string
		if err := rows.Scan(&name, &columnType); err != nil {
			return nil, err
		}
		types[name] = columnType
	}
	return types, rows.Err()
}

// isNullIfComparable returns whether a null_if value can be compared with a column of the file: the columns of
// nested types (a struct, list or map in a JSONL file) hold no single value to compare. A column of an unknown type is
// taken as comparable
func isNullIfComparable(columnTypes map[string]string, column string) bool {
	columnType, ok := columnTypes[column]
	if !ok {
		return true
	}
	columnType = strings.ToUpper(columnType)
	for _, nested := range []string{"STRUCT", "MAP", "UNION", "LIST"} {
		if strings.HasPrefix(columnType, nested) {
			return false
		}
	}
	// a list or array: BIGINT[], INTEGER[3]
	return !strings.Contains(columnType, "[")
}

// nullIfSql returns the SQL of a value which is null where the value is the null_if value, and is the value as it is
// otherwise. The comparison is on the text of the value, so it holds for a column the file's reader gave a type to
//
// A value of a JSON column is compared as its text, without the quotes of a JSON string: a JSONL field that holds both
// numbers and text is a JSON column
func nullIfSql(valueSql, columnType, nullIf string) string {
	text := fmt.Sprintf("cast(%s as varchar)", valueSql)
	if strings.EqualFold(columnType, "json") {
		text = fmt.Sprintf("(%s ->> '$')", valueSql)
	}
	return fmt.Sprintf("case when %s = '%s' then null else %s end", text, escapeSqlString(nullIf), valueSql)
}

// planRawFileConversion works out how the columns of the raw file are selected.
// columnTypes holds the DuckDB type of each column of the file; a column it has no type for is taken as not text, and as one a null_if value can be compared with
//
// null_if, as the plugin SDK applied it before the CLI took the conversion over:
//   - the table's null_if value is turned to null in every column of the file, so a transform sees it as null
//   - a column's null_if value replaces the table's for the column it maps
//
// commonFields are the tp_ columns the CLI fills in itself: they replace a column of the same name, so its values are not checked
func planRawFileConversion(sourceColumns []string, columnTypes map[string]string, tableSchema *schema.TableSchema, commonFields map[string]string) *rawFilePlan {
	// the columns of the source data which are not yet selected
	sourceColumnMap := make(map[string]struct{}, len(sourceColumns))
	for _, col := range sourceColumns {
		sourceColumnMap[col] = struct{}{}
	}

	plan := &rawFilePlan{from: "temp_data", selectClauses: make(map[string]string)}

	var tableNullIf string
	if tableSchema != nil {
		tableNullIf = tableSchema.NullIf
	}

	// the table's null_if value is turned to null in the columns of the file, by reading them through a select
	// - a column with its own null_if value reads the value as it was in the file, which its own alias holds
	var replaced []string
	var rawAliases []string
	if tableNullIf != "" {
		for _, col := range sourceColumns {
			if !isNullIfComparable(columnTypes, col) {
				continue
			}
			quoted := fmt.Sprintf(`"%s"`, escapeSqlIdentifier(col))
			replaced = append(replaced, fmt.Sprintf("%s as %s", nullIfSql(quoted, columnTypes[col], tableNullIf), quoted))
		}
	}
	// build mapped columns clauses first
	if tableSchema != nil {
		for _, column := range tableSchema.Columns {
			if column.Transform != "" {
				// add a select clause for the transformed column
				plan.selectClauses[column.ColumnName] = fmt.Sprintf(`%s as "%s"`, column.Transform, escapeSqlIdentifier(column.ColumnName))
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

			valueSql := fmt.Sprintf(`"%s"`, escapeSqlIdentifier(sourceColumn))
			if column.NullIf != "" && isNullIfComparable(columnTypes, sourceColumn) {
				// the column's own null_if value replaces the table's: it applies to the value as it was in the file
				rawSql := valueSql
				if tableNullIf != "" {
					alias := fmt.Sprintf(`__tp_raw_%d`, len(rawAliases))
					rawAliases = append(rawAliases, fmt.Sprintf(`%s as "%s"`, valueSql, alias))
					rawSql = fmt.Sprintf(`"%s"`, alias)
				}
				valueSql = nullIfSql(rawSql, columnTypes[sourceColumn], column.NullIf)
			}
			plan.selectClauses[column.ColumnName] = fmt.Sprintf(`%s as "%s"`, valueSql, escapeSqlIdentifier(column.ColumnName))

			// a value which the type of the column cannot hold is checked for
			columnType := strings.ToLower(strings.TrimSpace(column.Type))
			_, filledIn := commonFields[column.ColumnName]
			if _, ok := castCheckedTypes[columnType]; ok && !filledIn {
				plan.checks = append(plan.checks, rawFileValueCheck{column: column.ColumnName, columnType: columnType, valueSql: valueSql, fromText: strings.EqualFold(columnTypes[sourceColumn], "varchar")})
			}

			// the output name is now taken: do not select a source column of that name as well
			delete(sourceColumnMap, column.ColumnName)
		}
	}

	if len(replaced) > 0 {
		extras := ""
		if len(rawAliases) > 0 {
			extras = ", " + strings.Join(rawAliases, ", ")
		}
		plan.from = fmt.Sprintf("(select * replace (%s)%s from temp_data) as temp_data", strings.Join(replaced, ", "), extras)
	}

	// quote all remaining column names and sort them for consistent order
	var remainingColumns []string
	for col := range sourceColumnMap {
		remainingColumns = append(remainingColumns, col)
	}
	sort.Strings(remainingColumns)
	for _, col := range remainingColumns {
		plan.selectClauses[col] = fmt.Sprintf(`"%s"`, escapeSqlIdentifier(col))
	}

	if len(plan.checks) > 0 {
		invalid := make([]string, len(plan.checks))
		for i, check := range plan.checks {
			invalid[i] = check.invalidSql()
		}
		plan.invalidRowSql = strings.Join(invalid, " or ")
	}
	return plan
}

// maxExampleLength is the most of a value that shows in the error for a row with a value its column cannot hold
const maxExampleLength = 40

// checkRawFileValues counts the rows with a value that its column's type cannot hold, which the conversion leaves
// out. It returns them as a conversion error, or nil if there are none
func checkRawFileValues(ctx context.Context, conn *sql.Conn, plan *rawFilePlan, raw *events.RawFile) (*ConversionError, error) {
	if len(plan.checks) == 0 {
		return nil, nil
	}

	// the rows with a failed check, then for each check its failed rows and the least value that failed
	selects := []string{fmt.Sprintf("count(*) filter (where %s)", plan.invalidRowSql)}
	for _, check := range plan.checks {
		selects = append(selects,
			fmt.Sprintf("count(*) filter (where %s)", check.invalidSql()),
			fmt.Sprintf("min(cast(%s as varchar)) filter (where %s)", check.valueSql, check.invalidSql()))
	}
	results := make([]any, len(selects))
	var invalidRows int64
	results[0] = &invalidRows
	failed := make([]int64, len(plan.checks))
	examples := make([]sql.NullString, len(plan.checks))
	for i := range plan.checks {
		results[1+2*i] = &failed[i]
		results[2+2*i] = &examples[i]
	}
	//nolint:gosec // the SQL is built from escaped names and values, as the conversion's other queries are
	query := fmt.Sprintf("select %s from %s;", strings.Join(selects, ", "), plan.from)
	if err := conn.QueryRowContext(ctx, query).Scan(results...); err != nil {
		return nil, fmt.Errorf("failed to check the values of %s: %w", displayName(raw), err)
	}
	if invalidRows == 0 {
		return nil, nil
	}

	var details []string
	for i, check := range plan.checks {
		if failed[i] == 0 {
			continue
		}
		example := []rune(examples[i].String)
		if len(example) > maxExampleLength {
			example = append(example[:maxExampleLength], '.', '.', '.')
		}
		details = append(details, fmt.Sprintf("%s as %s (for example '%s')", check.column, check.columnType, string(example)))
	}
	err := fmt.Errorf("%d %s with a value that cannot be read as the type of its column: %s",
		invalidRows, utils.Pluralize("row", int(invalidRows)), strings.Join(details, ", "))
	return NewConversionError(err, invalidRows, displayName(raw)), nil
}

// getRawFileCopyQuery generates the SQL query to load data from the temp table, enrich it with the column mappings and
// the tp_ columns, and copy it to JSONL. A row which checkRawFileValues found invalid is left out
func getRawFileCopyQuery(destFile string, plan *rawFilePlan, commonFields map[string]string) string {
	selectClauses := make(map[string]string, len(plan.selectClauses)+len(commonFields))
	for k, v := range plan.selectClauses {
		selectClauses[k] = v
	}
	// common fields come after the mapped columns, and replace any column of the same name
	for k, v := range commonFields {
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

	where := ""
	if plan.invalidRowSql != "" {
		where = fmt.Sprintf("\nwhere not (%s)", plan.invalidRowSql)
	}

	return fmt.Sprintf(`-- Transform and copy data to destination
copy (select
    %s
from %s%s)
to '%s' (
    format json
);`,
		strings.Join(clauses, ",\n    "),
		plan.from,
		where,
		escapeSqlString(destFile))
}
