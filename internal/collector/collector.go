package collector

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/spf13/viper"
	pconstants "github.com/turbot/pipe-fittings/v2/constants"
	"github.com/turbot/pipe-fittings/v2/statushooks"
	"github.com/turbot/tailpipe-plugin-sdk/events"
	sdkfilepaths "github.com/turbot/tailpipe-plugin-sdk/filepaths"
	"github.com/turbot/tailpipe-plugin-sdk/row_source"
	"github.com/turbot/tailpipe-plugin-sdk/schema"
	"github.com/turbot/tailpipe-plugin-sdk/table"
	"github.com/turbot/tailpipe/internal/config"
	"github.com/turbot/tailpipe/internal/database"
	localfilepaths "github.com/turbot/tailpipe/internal/filepaths"
	"github.com/turbot/pipe-fittings/v2/filepaths"
	"github.com/turbot/tailpipe/internal/plugin"
)

const eventBufferSize = 100

type Collector struct {
	// this buffered channel is used to asynchronously process events from the plugin
	// our Notify function will send events to this channel
	Events chan events.Event

	// the plugin manager is responsible for managing the plugin lifecycle and brokering
	// communication between the plugin and the collector
	pluginManager *plugin.PluginManager
	// the partition to collect
	partition *config.Partition
	// the execution is used to manage the state of the collection
	execution *execution
	// the parquet convertor is used to convert the JSONL files to parquet
	parquetConvertor *database.Converter

	// the current plugin status - used to update the spinner
	status status
	// lock to protect the status
	statusLock sync.Mutex

	// the subdirectory of ~/.tailpipe/internal which will be used to store all file data for this collection
	// this will have the form ~/.tailpipe/internal/collection/<profile>/<pid>
	collectionTempDir string
	// the path to the JSONL files - the plugin will write to this path
	sourcePath string

	// database connection
	db *database.DuckDb

	// the schema the plugin returned from Collect
	pluginSchema *schema.TableSchema
	// the schema used to convert the raw CSV or JSONL files the plugin hands over - set when the first one arrives.
	// nil while no raw file has arrived
	rawFileSchema *schema.TableSchema
	// converts raw files to JSONL - created when the first raw file arrives
	rawFileConverter *database.RawFileConverter

	// bubble tea app
	app    *tea.Program
	cancel context.CancelFunc

	// tracks the goroutine running listenToEvents, so Close can wait for it
	listener sync.WaitGroup
}

// New creates a new collector
func New(pluginManager *plugin.PluginManager, partition *config.Partition, cancel context.CancelFunc) (*Collector, error) {
	// get the temp data dir for this collection
	// - this is located  in ~/.turbot/internal/collection/<profile_name>/<pid>
	// first clear out any old collection temp dirs
	// get the collection directory for this workspace
	collectionDir := config.GlobalWorkspaceProfile.GetCollectionDir()

	filepaths.CleanupPidTempDirs(collectionDir)
	// then create a new collection temp dir
	collectionTempDir := localfilepaths.EnsureCollectionTempDir()

	// create the collector
	c := &Collector{
		Events:            make(chan events.Event, eventBufferSize),
		pluginManager:     pluginManager,
		collectionTempDir: collectionTempDir,
		partition:         partition,
		cancel:            cancel,
	}

	// create a plugin manager
	c.pluginManager.AddObserver(c)

	// get the JSONL path
	sourcePath, err := sdkfilepaths.EnsureJSONLPath(c.collectionTempDir)
	if err != nil {
		return nil, fmt.Errorf("failed to create JSONL path: %w", err)
	}
	c.sourcePath = sourcePath

	// create the DuckDB connection
	// load inet extension in addition to the DuckLake extension
	db, err := database.NewDuckDb(
		database.WithDuckDbExtensions(pconstants.DuckDbExtensions),
		database.WithDuckLake(),
	)

	if err != nil {
		return nil, fmt.Errorf("failed to create DuckDB connection: %w", err)
	}
	c.db = db

	return c, nil
}

// Close closes the collector
// - closes the events channel
// - closes the parquet convertor
// - removes the JSONL path
// - removes the collection temp dir
func (c *Collector) Close() {
	close(c.Events)

	// the collection temp dir holds the JSONL files which the parquet convertor reads. When a collect is cancelled,
	// chunks may still be waiting to be converted: let the listener hand over the ones it has received and the
	// convertor save them, and only then remove the dir - the plugin has already saved its collection state past
	// those chunks, so dropping them would lose their rows from the next collect, and removing their files
	// under the convertor makes it report "file does not exist" errors
	c.listener.Wait()
	if c.parquetConvertor != nil {
		c.parquetConvertor.Close()
	}

	// if inbox path is empty, remove it (ignore errors)
	_ = os.Remove(c.sourcePath)

	// delete the collection temp dir
	_ = os.RemoveAll(c.collectionTempDir)

	c.rawFileConverter.Close()

	// close the tea app
	if c.app != nil {
		c.app.Quit()
	}
}

// Collect asynchronously starts the collection process
// - creates a new execution
// - tells the plugin manager to start collecting
// - validates the schema returned by the plugin
// - starts the collection UI
// - creates a parquet writer, which will process the JSONL files as they are written
// - starts listening to plugin events
func (c *Collector) Collect(ctx context.Context, fromTime, toTime time.Time, overwrite bool) (err error) {
	if c.execution != nil {
		return errors.New("collection already in progress")
	}

	// create a cancel context to pass to the parquet converter
	ctx, cancel := context.WithCancel(ctx)
	// cancel the execution context if there is an error
	defer func() {
		if err != nil {
			cancel()
		}
	}()

	var collectResponse *plugin.CollectResponse
	// is this is a synthetic partition?
	if c.partition.SyntheticMetadata != nil {
		if collectResponse, err = c.doCollectSynthetic(ctx, fromTime, toTime, overwrite); err != nil {
			return err
		}
	} else {
		if collectResponse, err = c.doCollect(ctx, fromTime, toTime, overwrite); err != nil {
			return err
		}
	}

	// remember the schema as the plugin returned it: it keeps each column's source name and transform, which we apply
	// when we convert a raw CSV or JSONL file (see prepareForRawFiles)
	c.pluginSchema = collectResponse.Schema

	// validate the schema returned by the plugin
	if err = collectResponse.Schema.Validate(); err != nil {
		err := fmt.Errorf("table '%s' returned invalid schema: %w", c.partition.TableName, err)
		// set execution to error
		c.execution.done(err)
		// and return error
		return err
	}
	// determine the time to start collecting from
	resolvedFromTime := collectResponse.FromTime

	// if we are overwriting, we need to delete any existing data in the partition
	if overwrite {
		// show spinner while deleting the partition
		spinner := statushooks.NewStatusSpinnerHook()
		spinner.SetStatus(fmt.Sprintf("Deleting partition %s", c.partition.TableName))
		spinner.Show()
		err := c.deletePartitionData(ctx, resolvedFromTime.Time, toTime)
		spinner.Hide()
		if err != nil {
			// set execution to error
			c.execution.done(err)
			// and return error
			return fmt.Errorf("failed to delete partition data: %w", err)
		}
	}

	// display the progress UI
	err = c.showCollectionStatus(resolvedFromTime, toTime)
	if err != nil {
		return err
	}

	// if we have a from or to time, add filters to the partition
	c.addTimeRangeFilters(resolvedFromTime, toTime)

	// create a parquet writer
	parquetConvertor, err := database.NewParquetConverter(ctx, cancel, c.execution.id, c.partition, c.sourcePath, collectResponse.Schema, c.updateRowCount, c.db)
	if err != nil {
		return fmt.Errorf("failed to create parquet writer: %w", err)
	}
	c.parquetConvertor = parquetConvertor

	// start listening to plugin events asynchronously
	c.listener.Add(1)
	go func() {
		defer c.listener.Done()
		c.listenToEvents(ctx)
	}()

	return nil
}

func (c *Collector) doCollect(ctx context.Context, fromTime time.Time, toTime time.Time, overwrite bool) (*plugin.CollectResponse, error) {
	// create the execution
	// NOTE: create _before_ calling the plugin to ensure it is ready to receive the started event
	c.execution = newExecution(c.partition)

	// tell plugin to start collecting
	collectResponse, err := c.pluginManager.Collect(ctx, c.partition, fromTime, toTime, overwrite, c.collectionTempDir)
	if err != nil {
		return nil, err
	}

	// _now_ set the execution id
	c.execution.id = collectResponse.ExecutionId
	return collectResponse, nil
}

// addTimeRangeFilters adds filters to the partition based on the from and to time
func (c *Collector) addTimeRangeFilters(resolvedFromTime *row_source.ResolvedFromTime, toTime time.Time) {
	// if there is a from time, add a filter to the partition - this will be used by the parquet writer
	if !resolvedFromTime.Time.IsZero() {
		// NOTE: handle null timestamp so we get a validation error for null timestamps, rather than excluding the row
		c.partition.AddFilter(fmt.Sprintf("(tp_timestamp is null or tp_timestamp >= '%s')", resolvedFromTime.Time.Format("2006-01-02T15:04:05")))
	}
	// if to time was set as arg, add that filter as well
	if viper.IsSet(pconstants.ArgTo) {
		// NOTE: handle null timestamp so we get a validation error for null timestamps, rather than excluding the row
		c.partition.AddFilter(fmt.Sprintf("(tp_timestamp is null or tp_timestamp < '%s')", toTime.Format("2006-01-02T15:04:05")))
	}
}

// Notify implements observer.Observer
// send an event down the channel to be picked up by the handlePluginEvent goroutine
func (c *Collector) Notify(_ context.Context, event events.Event) error {
	// only send the event if the execution is not complete - this is to handle the case where it has
	// terminated with an error, causing the collector to close, closing the channel
	if !c.execution.complete() {
		c.Events <- event
	}
	return nil
}

// WaitForCompletion waits for our execution to have state ExecutionState_COMPLETE
func (c *Collector) WaitForCompletion(ctx context.Context) error {
	if c.execution == nil {
		return errors.New("no execution in progress")
	}
	return c.execution.waitForCompletion(ctx)
}

// Compact compacts the parquet files so that for each date folder
// (the lowest level of the partition) there is only one parquet file
func (c *Collector) Compact(ctx context.Context) error {
	slog.Info("Compacting parquet files")

	c.updateApp(AwaitingCompactionMsg{})

	updateAppCompactionFunc := func(status database.CompactionStatus) {
		c.statusLock.Lock()
		defer c.statusLock.Unlock()
		c.status.compactionStatus = &status
		c.updateApp(CollectionStatusUpdateMsg{status: c.status})
	}
	partitionPattern := database.NewPartitionPattern(c.partition)

	// NOTE: we DO NOT reindex when compacting after collection
	reindex := false
	err := database.CompactDataFiles(ctx, c.db, updateAppCompactionFunc, reindex, &partitionPattern)

	if err != nil {
		return fmt.Errorf("failed to compact data files: %w", err)
	}
	return nil
}

// Completed marks the collection as complete and renders the summary
// - progress = true : sends completed event to tea app
// - progress = false : writes the summary to stdout
func (c *Collector) Completed() {
	c.status.complete = true
	c.updateApp(CollectionFinishedMsg{status: c.status})

	// if we suppressed progress display, we should write the summary
	if !viper.GetBool(pconstants.ArgProgress) {
		_, _ = fmt.Fprint(os.Stdout, c.StatusString()) //nolint:forbidigo // UI output
	}
}

// deletePartitionData deletes all parquet files in the partition between the fromTime and toTime
func (c *Collector) deletePartitionData(ctx context.Context, fromTime, toTime time.Time) error {
	slog.Info("Deleting parquet files after the from time", "partition", c.partition.Name, "from", fromTime)
	_, err := database.DeletePartition(ctx, c.partition, fromTime, toTime, c.db)
	if err != nil {
		slog.Warn("Failed to delete parquet files after the from time", "partition", c.partition.Name, "from", fromTime, "error", err)

	}
	slog.Info("Completed deleting parquet files after the from time", "partition", c.partition.Name, "from", fromTime)
	return err
}

func (c *Collector) showCollectionStatus(resolvedFromTime *row_source.ResolvedFromTime, toTime time.Time) error {
	c.status.Init(c.partition.GetUnqualifiedName(), resolvedFromTime, toTime)

	// if the progress flag is set, start the tea app to display the progress
	if viper.GetBool(pconstants.ArgProgress) {
		// start the tea app asynchronously
		go c.showTeaApp()
		return nil
	}
	// otherwise, just show a simple initial message - we will show a simple summary tat the end
	return c.showMinimalCollectionStartMessage()
}

// showTeaApp starts the tea app to display the collection progress
func (c *Collector) showTeaApp() {
	// create the tea app
	c.app = tea.NewProgram(newCollectionModel(c.status))
	// and start it
	model, err := c.app.Run()
	if model.(collectionModel).cancelled {
		slog.Info("Collection UI returned cancelled")
		c.doCancel()
	}
	if err != nil {
		slog.Warn("Collection UI returned error", "error", err)
		c.doCancel()
	}
}

// showMinimalCollectionStartMessage displays a simple status message to indicate that the collection has started
// this is used when the progress flag is not set
func (c *Collector) showMinimalCollectionStartMessage() error {
	// display initial message
	initMsg := c.status.CollectionHeader()
	_, err := fmt.Print(initMsg) //nolint:forbidigo //desired output
	return err
}

// updateRowCount is called directly by the parquet writer to update the row count
func (c *Collector) updateRowCount(rowCount, errorCount int64, errors ...error) {
	c.statusLock.Lock()
	defer c.statusLock.Unlock()

	c.status.UpdateConversionStatus(rowCount, errorCount, errors...)

	c.updateApp(CollectionStatusUpdateMsg{status: c.status})
}

func (c *Collector) StatusString() string {
	var str strings.Builder
	str.WriteString(c.status.String())
	str.WriteString("\n")
	// print out the execution status
	if c.execution.state == ExecutionState_ERROR {
		// if no rows were converted, just show the error
		if c.status.rowsReceived() == 0 {
			str.Reset()
		}
		str.WriteString(fmt.Sprintf("Execution failed: %s\n", c.execution.error))
	}

	return str.String()
}

// waitForConversions waits for the parquet writer to complete the conversion of the JSONL files to parquet
// it then sets the execution state to ExecutionState_COMPLETE
func (c *Collector) waitForConversions(ctx context.Context, ce *events.Complete) (err error) {
	slog.Info("waitForConversions - waiting for execution to complete", "execution", ce.ExecutionId, "chunks", ce.ChunksWritten, "rows", ce.RowCount)

	// ensure we mark the execution as done
	defer func() {
		c.execution.done(err)
	}()

	// if there are no chunks or rows to write, we can just return
	// (note: we know that the Complete event wil not have an error as that is handled before calling this function)
	if ce.ChunksWritten == 0 && ce.RowCount == 0 {
		slog.Debug("waitForConversions - no chunks/rows to write", "execution", ce.ExecutionId)
		return nil
	}

	// wait for the conversions to complete
	return c.parquetConvertor.WaitForConversions(ctx)
}

// listenToEvents listens to the events channel and handles events
// It returns when the channel is closed, or the context is cancelled. On cancel it first handles the events which
// are already in the channel: the plugin has already saved its collection state for any chunk among them.
func (c *Collector) listenToEvents(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			c.handleBufferedEvents(ctx)
			return
		case e, ok := <-c.Events:
			// Close closes the channel when the partition is done - stop listening, otherwise every receive
			// returns immediately with a nil event and this loop keeps a CPU core busy until the process exits
			if !ok {
				return
			}
			c.handlePluginEvent(ctx, e)
		}
	}
}

// handleBufferedEvents handles the events waiting in the events channel, without blocking for more
func (c *Collector) handleBufferedEvents(ctx context.Context) {
	for {
		select {
		case e, ok := <-c.Events:
			if !ok {
				return
			}
			c.handlePluginEvent(ctx, e)
		default:
			return
		}
	}
}

// handlePluginEvent handles an event from a plugin
func (c *Collector) handlePluginEvent(ctx context.Context, e events.Event) {
	// handlePluginEvent the event
	// switch based on the struct of the event
	switch ev := e.(type) {
	case *events.Started:
		slog.Info("Started event", "execution", ev.ExecutionId)
		c.execution.state = ExecutionState_STARTED
	case *events.Status:
		c.statusLock.Lock()
		defer c.statusLock.Unlock()
		c.status.UpdateWithPluginStatus(ev)
		c.updateApp(CollectionStatusUpdateMsg{status: c.status})
	case *events.Chunk:

		executionId := ev.ExecutionId
		chunkNumber := ev.ChunkNumber

		// log every 100 chunks
		if ev.ChunkNumber%100 == 0 {
			slog.Debug("Chunk event", "execution", ev.ExecutionId, "chunk", ev.ChunkNumber)
		}

		// a raw CSV or JSONL file: convert it to the JSONL chunk the converter reads
		if ev.RawFile != nil {
			err := c.prepareForRawFiles()
			if err == nil {
				err = c.handleRawFileChunk(ctx, ev)
			}
			if err != nil {
				slog.Error("failed to convert raw file", "error", err)
				c.execution.done(err)
				return
			}
		}

		err := c.parquetConvertor.AddChunk(executionId, chunkNumber)
		if err != nil {
			slog.Error("failed to add chunk to parquet writer", "error", err)
			c.execution.done(err)
		}
	case *events.Complete:
		slog.Info("Complete event", "execution", ev.ExecutionId)

		// was there an error?
		if ev.Err != nil {
			slog.Error("execution error", "execution", ev.ExecutionId, "error", ev.Err)
			// update the execution
			c.execution.done(ev.Err)
			return
		}
		// this event means all JSON files have been written - we need to wait for all to be converted to parquet
		// we then combine the parquet files into a single file

		// start thread waiting for conversion to complete
		// - this will wait for all parquet files to be written, and will then combine these into a single parquet file
		slog.Info("handlePluginEvent - waiting for conversions to complete")
		go func() {
			err := c.waitForConversions(ctx, ev)
			if err != nil {
				slog.Error("error waiting for execution to complete", "error", err)
				c.execution.done(err)
			} else {
				slog.Info("all conversions complete")
			}
		}()
	}
}

// prepareForRawFiles is called for each raw file chunk. For the first one, it takes the table's schema as the one for
// converting raw files, and has the parquet convertor read the converted JSONL with source names and transforms
// cleared, as they are applied by the conversion. (A table from a plugin whose files are not raw is never touched.)
func (c *Collector) prepareForRawFiles() error {
	if c.rawFileSchema != nil {
		return nil
	}
	if err := c.parquetConvertor.UseSchemaWithSourceFieldsCleared(); err != nil {
		return err
	}
	c.rawFileSchema = c.pluginSchema
	return nil
}

// handleRawFileChunk converts the raw file in a chunk event to the JSONL file for that chunk, in the JSONL path,
// ready for the parquet convertor. The raw file is never changed or removed: it may be the user's own file.
func (c *Collector) handleRawFileChunk(ctx context.Context, ev *events.Chunk) error {
	if c.rawFileSchema == nil {
		return fmt.Errorf("raw file for table '%s' arrived before the table was set up for raw files", c.partition.TableName)
	}
	if c.rawFileConverter == nil {
		converter, err := database.NewRawFileConverter(c.collectionTempDir)
		if err != nil {
			return err
		}
		c.rawFileConverter = converter
	}

	destFile := filepath.Join(c.sourcePath, table.ExecutionIdToJsonlFileName(ev.ExecutionId, ev.ChunkNumber))
	// NOTE: a cancelled collection still converts the chunks it has received: the plugin has already saved its
	// collection state past this file, so a file dropped here would be skipped, its rows lost, by the next collect
	rowCount, invalidRows, err := c.rawFileConverter.Convert(context.WithoutCancel(ctx), ev.RawFile, c.rawFileSchema, c.partition.TableName, c.partition.ShortName, destFile, time.Now())
	if err != nil {
		return err
	}
	if invalidRows != nil {
		// the rows with a value their column cannot hold are left out of the chunk: report them as failed rows, and
		// go on with the file's other rows
		// (NOTE: this takes the status lock, so it is done before the lock is held below)
		c.parquetConvertor.AddFailedRows(invalidRows)
	}
	slog.Info("raw file converted", "file", ev.RawFile.OriginalName, "rows", rowCount, "chunk", ev.ChunkNumber)

	// the plugin does not count the rows of a raw file: count them here
	c.statusLock.Lock()
	defer c.statusLock.Unlock()
	c.status.AddRawFileRows(rowCount)
	c.updateApp(CollectionStatusUpdateMsg{status: c.status})
	return nil
}

func (c *Collector) doCancel() {
	if c.cancel != nil {
		c.cancel()
	}
}

func (c *Collector) updateApp(msg tea.Msg) {
	if c.app != nil {
		c.app.Send(msg)
	}
}
