package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// The multi-table CDC suite runs one CDC sync over several narrow tables, so the end of every run
// closes several writers -- one destination commit per table, up to max_threads of them at once.
// Its steps share one timeline (each sync resumes the state of the step before), the way the 2PC
// suite does, so once a step fails the later steps of that writer variant are reported as skipped
// subtests instead of run; the other variants are unaffected. The steps map one to one onto the
// cases the suite covers:
//
//  1. every table changes and every table commits, with max_threads below the table count
//  2. max_threads=1: the writers close one at a time
//  3. max_threads above the table count
//  4. only some tables change
//  5. one table's commit fails: the run fails, the source position is neither acknowledged nor
//     saved, and the tables that did commit hold exactly their new rows
//  6. the source changes again before the run that recovers from that failure: the recovery run
//     brings the failed table to the position the failed run read up to and leaves the committed
//     tables alone, and the run after it applies the changes made in between
//  7. the process dies after some tables committed and before another did: the next run finishes
//     the uncommitted table without losing or duplicating a row
//
// The steps run with equality deletes on both Iceberg writers, and with deletion vectors on the
// Arrow writer: there every commit is followed by a commit of the stream's table index, and after
// the failure in step 5 and the crash in step 7 the next run must rebuild that index from the table.
// After every step no id may have more than one live row and every table must match the source row
// for row, so a lost change, a duplicate or a deleted row coming back fails the step.
//
// Faults are injected in the Iceberg JDBC catalog, which is where a table's commit becomes visible:
// a test trigger on the catalog's iceberg_tables, armed for ONE table, either rejects that table's
// commit UPDATE (step 5) or holds it open (step 7) while the other tables commit; in step 7 the
// suite then kills the sync container. Nothing in olake is changed or configured for it, so the commit path under test
// is the production one. That is also why the suite runs against Iceberg only: a Parquet sync has
// no catalog commit to hold back.

// MultiTableCount is how many tables the suite syncs in one CDC run.
const MultiTableCount = 4

// multiTableSeedRows is how many rows each table is seeded with, ids 1..multiTableSeedRows.
const multiTableSeedRows = 5

// MultiTableSource is what a driver gives the multi-table CDC suite to drive its source. The tables
// it creates are `id INT PRIMARY KEY, val VARCHAR(64)`, written in SQL that every source the suite
// runs against accepts as is.
type MultiTableSource struct {
	// Exec runs the statements, in order, against the database the suite's catalog reads.
	Exec func(ctx context.Context, t *testing.T, cfg *testutils.TestConfig, statements ...string)
	// Rows reads every row of table as id -> val.
	Rows func(ctx context.Context, t *testing.T, cfg *testutils.TestConfig, table string) map[string]string
	// AckedPosition, when the source keeps one, reads the position the source itself has
	// acknowledged (the replication slot's confirmed_flush_lsn on Postgres) and whether a
	// connection still holds it. Nil for a source whose only position is olake's state file.
	AckedPosition func(ctx context.Context, t *testing.T, cfg *testutils.TestConfig) (position string, active bool)
	// SavedPosition reads the source position out of global.state of olake's state file (the LSN on
	// Postgres; the binlog file and offset, and the GTID set when there is one, on MySQL) and returns
	// it in a form two positions compare by. It fails the test when the position is missing. The rest
	// of the global state is metadata a run may rewrite or re-serialize without moving the position
	// (a server id, cached table schemas), so the suite compares only what this returns.
	SavedPosition func(t *testing.T, globalState json.RawMessage) string
	// RetryCountKey is the key of the driver's retry count in source.json. The failure step sets it
	// to 1, the lowest a config can ask for (0 means the default of 3), so the run fails after one
	// retry instead of three; every other step removes the key, so those runs get the default.
	RetryCountKey string
}

// multiTableRun is one writer's pass through the suite.
type multiTableRun struct {
	th     *TestHandler
	source *MultiTableSource
	tables []string
	// updateType is the stream's update_type, "eq" or "dv"
	updateType string
	round      int
}

// TestMultiTableCDC runs the multi-table CDC steps with equality deletes over both Iceberg writers
// and with deletion vectors over the Arrow writer.
func (th *TestHandler) TestMultiTableCDC(t *testing.T) {
	ctx := t.Context()
	require.NotNil(t, th.MultiTableSource, "the driver must set MultiTableSource to run the multi-table CDC suite")
	require.NotNil(t, th.MultiTableSource.SavedPosition, "the driver must set MultiTableSource.SavedPosition to run the multi-table CDC suite")
	require.NoError(t, th.IsolateDestinationDB(), "failed to give the multi-table CDC suite its own destination namespace")
	useCatalogFaults(t)

	variants := []struct {
		writer     string
		useArrow   bool
		updateType string
	}{
		{"Legacy", false, "eq"},
		{"Arrow", true, "eq"},
		{"Arrow", true, "dv"},
	}
	for _, v := range variants {
		name := fmt.Sprintf("Iceberg (%s, %s) multi-table CDC", v.writer, v.updateType)
		t.Run(name, func(t *testing.T) {
			if err := th.IcebergWriter(ctx, t, "", v.useArrow, func(ctx context.Context, t *testing.T, _ string) error {
				th.multiTableCDC(ctx, t, v.updateType)
				return nil
			}); err != nil {
				t.Fatalf("%s failed: %v", name, err)
			}
		})
	}
}

func (th *TestHandler) multiTableCDC(ctx context.Context, t *testing.T, updateType string) {
	m := &multiTableRun{th: th, source: th.MultiTableSource, updateType: updateType}
	for i := range MultiTableCount {
		m.tables = append(m.tables, testutils.Combine("mt_cdc", th.Suite, fmt.Sprint(i)))
	}
	m.reset(ctx, t)
	defer func() {
		if testutils.KeepTestData() {
			t.Logf("keeping %s multi-table CDC data (%s) is set", th.Driver, testutils.KeepTestDataEnvVar)
			return
		}
		for _, table := range m.tables {
			testutils.DropIcebergTable(t, table, th.DestinationDB)
		}
		m.dropSourceTables(context.WithoutCancel(ctx), t)
	}()

	// The tables whose commit step 5 fails and step 7 interrupts; different ones, so step 7 also
	// shows that the table recovered in step 6 commits normally afterwards.
	failTable, crashTable := m.tables[1], m.tables[2]

	steps := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"0 full load", func(t *testing.T) {
			m.setSourceConfig(t, MultiTableCount, 0)
			m.sync(ctx, t, false)
			m.requireMatchesSource(ctx, t, m.tables...)
		}},
		{fmt.Sprintf("1 valid path: every table changes, all commit (max_threads 2 < %d tables)", MultiTableCount), func(t *testing.T) {
			m.setSourceConfig(t, 2, 0)
			m.syncChangesAndVerify(ctx, t, m.tables)
		}},
		{"2 max_threads 1: sequential close, all commit", func(t *testing.T) {
			m.setSourceConfig(t, 1, 0)
			m.syncChangesAndVerify(ctx, t, m.tables)
		}},
		{fmt.Sprintf("3 max_threads above the table count: all commit (max_threads %d > %d tables)", 2*MultiTableCount, MultiTableCount), func(t *testing.T) {
			m.setSourceConfig(t, 2*MultiTableCount, 0)
			m.syncChangesAndVerify(ctx, t, m.tables)
		}},
		{"4 only some tables change", func(t *testing.T) {
			m.setSourceConfig(t, 2*MultiTableCount, 0)
			changed := []string{m.tables[0], m.tables[2]}
			unchanged := []string{m.tables[1], m.tables[3]}
			before := m.destinationRows(ctx, t, unchanged...)
			m.syncChangesAndVerify(ctx, t, changed)
			require.Equal(t, before, m.destinationRows(ctx, t, unchanged...), "a table without changes changed in the destination")
		}},
		{"5 one commit fails: run fails, position not saved, other commits intact", func(t *testing.T) {
			m.setSourceConfig(t, 2*MultiTableCount, 1)
			stateBefore, ackBefore := m.position(ctx, t)
			failTableBefore := m.destinationRows(ctx, t, failTable)

			m.change(ctx, t, m.tables)
			fault := m.installCatalogFault(ctx, t, failTable, catalogFaultReject)
			err := m.trySync(ctx, t)
			fault.remove(ctx, t)

			require.NotNil(t, err, "the sync must fail when %s cannot commit", failTable)
			require.Containsf(t, err.Error(), injectedCommitFailure, "the sync failed, but not on the injected commit failure")
			m.requirePositionUnchanged(ctx, t, stateBefore, ackBefore)
			require.Equal(t, failTableBefore, m.destinationRows(ctx, t, failTable), "%s took rows from a commit that failed", failTable)
			m.requireMatchesSource(ctx, t, without(m.tables, failTable)...)
		}},
		{"6 source changes before the recovery: recovery stops at the failed run's position, the next run applies the gap", func(t *testing.T) {
			// back to the default retries: step 5 lowered them only to fail fast; the recovery runs
			// must succeed, and the default gives them the headroom production has
			m.setSourceConfig(t, 2*MultiTableCount, 0)
			stateBefore, _ := m.position(ctx, t)
			// Nothing changed in the source since step 5 started its run, so this is the source as of
			// the position that run read up to; step 5 checked the other tables committed exactly that.
			atFailedRun := m.sourceRows(ctx, t, m.tables...)
			committed := without(m.tables, failTable)

			// changes the failed run never read, made before the run that recovers from it
			m.change(ctx, t, m.tables)

			// the recovery run: the failed table catches up to the position the others committed and
			// stops there; the committed tables take nothing, not even the changes made since
			m.sync(ctx, t, true)
			m.requireNoDuplicates(ctx, t, m.tables...)
			require.Equal(t, atFailedRun, m.destinationRows(ctx, t, m.tables...),
				"after the recovery %s must match the source as of the failed run and %s must be unchanged",
				failTable, strings.Join(committed, ", "))
			m.requirePositionAdvanced(ctx, t, stateBefore)

			// the next run is an ordinary one and applies the changes made before the recovery
			stateBefore, _ = m.position(ctx, t)
			m.sync(ctx, t, true)
			m.requireMatchesSource(ctx, t, m.tables...)
			m.requirePositionAdvanced(ctx, t, stateBefore)
		}},
		{"7 crash mid-commit: next run finishes the uncommitted table", func(t *testing.T) {
			// default retries: the held commit blocks rather than fails, so the crashed run never
			// retries, and the runs after the crash must succeed
			m.setSourceConfig(t, 2*MultiTableCount, 0)
			stateBefore, ackBefore := m.position(ctx, t)
			crashTableBefore := m.destinationRows(ctx, t, crashTable)

			m.change(ctx, t, m.tables)
			m.crashMidCommit(ctx, t, crashTable)

			m.requirePositionUnchanged(ctx, t, stateBefore, ackBefore)
			require.Equal(t, crashTableBefore, m.destinationRows(ctx, t, crashTable), "%s took rows from a commit the crash interrupted", crashTable)
			m.requireMatchesSource(ctx, t, without(m.tables, crashTable)...)

			m.sync(ctx, t, true)
			m.requireMatchesSource(ctx, t, m.tables...)
			m.requirePositionAdvanced(ctx, t, stateBefore)
			m.syncChangesAndVerify(ctx, t, m.tables)
		}},
	}

	// Every step resumes the state the one before it wrote, so after the first failure the remaining
	// steps do not run; each still gets its own subtest, skipped with the step that failed, so the
	// test output lists every step as passed, failed or skipped.
	failed := ""
	for _, step := range steps {
		if failed != "" {
			t.Run(step.name, func(t *testing.T) {
				t.Skipf("skipped: step %q failed and this step depends on the state it did not write", failed)
			})
			continue
		}
		if !t.Run(step.name, step.run) {
			failed = step.name
		}
	}
}

// reset gives the run fresh source tables, fresh destination tables, a catalog selecting exactly
// these tables under CDC, an empty table index and no state.
func (m *multiTableRun) reset(ctx context.Context, t *testing.T) {
	t.Helper()
	th := m.th
	m.dropSourceTables(ctx, t)
	var statements []string
	for _, table := range m.tables {
		statements = append(statements, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, val VARCHAR(64))", table))
		for id := 1; id <= multiTableSeedRows; id++ {
			statements = append(statements, fmt.Sprintf("INSERT INTO %s (id, val) VALUES (%d, 'seed-%d')", table, id, id))
		}
		testutils.DropIcebergTable(t, table, th.DestinationDB)
	}
	m.source.Exec(ctx, t, th.TestConfig, statements...)

	cdcColumns, err := m.olakeColumns()
	require.NoError(t, err, "failed to read the driver's olake columns from its catalog template")
	require.NoError(t, th.Catalog().Write(multiTableCatalogDoc(th.Namespace, th.DestinationDB, m.updateType, m.tables, cdcColumns)), "failed to write the multi-table catalog")
	require.NoError(t, os.RemoveAll(th.tableIndexHostDir()), "failed to clear the table index")
	require.NoError(t, os.RemoveAll(th.GetFilePath("state.json")), "failed to clear the state")
}

func (m *multiTableRun) dropSourceTables(ctx context.Context, t *testing.T) {
	t.Helper()
	statements := make([]string, 0, len(m.tables))
	for _, table := range m.tables {
		statements = append(statements, fmt.Sprintf("DROP TABLE IF EXISTS %s", table))
	}
	m.source.Exec(ctx, t, m.th.TestConfig, statements...)
}

// olakeColumns reads the columns olake adds to a CDC stream of this driver (_op_type, _olake_id,
// the driver's _cdc_* position columns, ...) from the driver's committed catalog template, so the
// narrow tables declare exactly what discover would.
func (m *multiTableRun) olakeColumns() (map[string]interface{}, error) {
	th := m.th
	template, err := th.RenderCatalog("multi_table_template_")
	if err != nil {
		return nil, err
	}
	doc, err := template.Read()
	if err != nil {
		return nil, err
	}
	stream := testutils.AvailableStreamEntry(doc, th.Namespace, testutils.NormalizeStreamName(th.Driver, th.GetTableName()))
	if stream == nil {
		return nil, fmt.Errorf("stream %s not found in %s", th.GetTableName(), template)
	}
	schema, _ := stream["type_schema"].(map[string]interface{})
	properties, _ := schema["properties"].(map[string]interface{})
	columns := map[string]interface{}{}
	for name, raw := range properties {
		if property, ok := raw.(map[string]interface{}); ok && property["olake_column"] == true {
			columns[name] = property
		}
	}
	if len(columns) == 0 {
		return nil, fmt.Errorf("no olake columns in stream %s of %s", th.GetTableName(), template)
	}
	return columns, nil
}

// multiTableCatalogDoc selects every table under CDC, keyed on id, with the given update_type, in the
// suite's destination namespace. destination_database is set on the stream, as in dvCatalogDoc: a catalog written
// directly gets nothing from --destination-database-prefix.
func multiTableCatalogDoc(namespace, destinationDB, updateType string, tables []string, olakeColumns map[string]interface{}) map[string]interface{} {
	properties := map[string]interface{}{
		"id":  map[string]interface{}{"type": []interface{}{"integer_small"}, "destination_column_name": "id"},
		"val": map[string]interface{}{"type": []interface{}{"string", "null"}, "destination_column_name": "val"},
	}
	streams := make([]interface{}, 0, len(tables))
	selected := make([]interface{}, 0, len(tables))
	for _, table := range tables {
		typeSchema := maps.Clone(properties)
		maps.Copy(typeSchema, olakeColumns)
		streams = append(streams, map[string]interface{}{
			"stream": map[string]interface{}{
				"name":                       table,
				"namespace":                  namespace,
				"type_schema":                map[string]interface{}{"properties": typeSchema},
				"supported_sync_modes":       []interface{}{"strict_cdc", "full_refresh", "incremental", "cdc"},
				"source_defined_primary_key": []interface{}{"id"},
				"available_cursor_fields":    []interface{}{"id", "val"},
				"sync_mode":                  "cdc",
				"destination_database":       destinationDB,
				"destination_table":          table,
				"default_stream_properties":  map[string]interface{}{"normalization": true, "append_mode": false},
			},
		})
		selected = append(selected, map[string]interface{}{
			"stream_name":          table,
			"update_type":          updateType,
			"partition_regex":      "",
			"normalization":        true,
			"append_mode":          false,
			"sync_mode":            "cdc",
			"destination_database": destinationDB,
			"destination_table":    table,
		})
	}
	return map[string]interface{}{
		"streams":          streams,
		"selected_streams": map[string]interface{}{namespace: selected},
	}
}

// setSourceConfig sets max_threads, which bounds how many writers close at once at the end of a CDC
// run, and the retry count: retryCount > 0 sets it, 0 removes the key so the driver default
// applies. Every step sets both, so no step runs with a value an earlier step left behind.
func (m *multiTableRun) setSourceConfig(t *testing.T, maxThreads, retryCount int) {
	t.Helper()
	if retryCount > 0 {
		require.NotEmpty(t, m.source.RetryCountKey, "the driver must set MultiTableSource.RetryCountKey to tune the failure step's retries")
	}
	require.NoError(t, testutils.EditJSONFile(m.th.GetFilePath("source.json"), func(doc map[string]interface{}) error {
		doc["max_threads"] = maxThreads
		if retryCount > 0 {
			doc[m.source.RetryCountKey] = retryCount
		} else if m.source.RetryCountKey != "" {
			delete(doc, m.source.RetryCountKey) // restore the driver default the RetryCountKey doc promises
		}
		return nil
	}), "failed to set max_threads %d in source.json", maxThreads)
	t.Logf("max_threads=%d retries=%s for this sync", maxThreads, testutils.Ternary(retryCount > 0, fmt.Sprint(retryCount), "default").(string))
}

// change makes one round of changes in each of tables: an update of a seeded row, two inserts and a
// delete (a seeded row the first time, then a row the round before inserted).
func (m *multiTableRun) change(ctx context.Context, t *testing.T, tables []string) {
	t.Helper()
	m.round++
	r := m.round
	var statements []string
	for _, table := range tables {
		deleteID := 100*(r-1) + 2
		if r == 1 {
			deleteID = multiTableSeedRows
		}
		statements = append(statements,
			fmt.Sprintf("UPDATE %s SET val = 'round-%d-update' WHERE id = %d", table, r, 1+(r-1)%(multiTableSeedRows-1)),
			fmt.Sprintf("INSERT INTO %s (id, val) VALUES (%d, 'round-%d-insert')", table, 100*r+1, r),
			fmt.Sprintf("INSERT INTO %s (id, val) VALUES (%d, 'round-%d-insert')", table, 100*r+2, r),
			fmt.Sprintf("DELETE FROM %s WHERE id = %d", table, deleteID),
		)
	}
	m.source.Exec(ctx, t, m.th.TestConfig, statements...)
	t.Logf("change round %d on %s", r, strings.Join(tables, ", "))
}

// syncChangesAndVerify changes tables, runs one sync, and checks every table against the source and
// that the run advanced the source position.
func (m *multiTableRun) syncChangesAndVerify(ctx context.Context, t *testing.T, tables []string) {
	t.Helper()
	stateBefore, ackBefore := m.position(ctx, t)
	m.change(ctx, t, tables)
	m.sync(ctx, t, true)
	m.requireMatchesSource(ctx, t, m.tables...)
	m.requirePositionAdvanced(ctx, t, stateBefore)
	if m.updateType == "dv" {
		// every round updates and deletes rows already in the table, which only a vector can retire
		spark := getSparkSession(ctx, t)
		for _, table := range tables {
			require.Greaterf(t, countDeleteFilesByFormat(ctx, t, spark, m.fullTableName(table), 1, "PUFFIN"), int64(0),
				"%s retired changed rows without a deletion vector", table)
		}
	}
	if m.source.AckedPosition != nil {
		ack, _ := m.source.AckedPosition(ctx, t, m.th.TestConfig)
		require.NotEqualf(t, ackBefore, ack, "the source position was not acknowledged after a successful run")
	}
}

func (m *multiTableRun) sync(ctx context.Context, t *testing.T, useState bool) {
	t.Helper()
	require.NoError(t, testutils.RunSync(ctx, t, m.th.TestConfig, m.th.IcebergDestinationFile(), useState), "sync failed")
}

func (m *multiTableRun) trySync(ctx context.Context, t *testing.T) error {
	t.Helper()
	return testutils.RunSync(ctx, t, m.th.TestConfig, m.th.IcebergDestinationFile(), true)
}

// requireMatchesSource checks each table's live destination rows (those not marked deleted) against
// the source row for row, and that no id has more than one row in the destination.
func (m *multiTableRun) requireMatchesSource(ctx context.Context, t *testing.T, tables ...string) {
	t.Helper()
	m.requireNoDuplicates(ctx, t, tables...)
	for _, table := range tables {
		require.Equal(t, m.source.Rows(ctx, t, m.th.TestConfig, table), m.destinationRows(ctx, t, table)[table],
			"%s: destination does not match the source", table)
	}
	t.Logf("destination matches the source in %s", strings.Join(tables, ", "))
}

// requireNoDuplicates checks that no id has more than one row in each table and, with deletion
// vectors, that the table is a format-version 3 table without equality deletes whose data files have
// at most one live vector each.
func (m *multiTableRun) requireNoDuplicates(ctx context.Context, t *testing.T, tables ...string) {
	t.Helper()
	spark := getSparkSession(ctx, t)
	for _, table := range tables {
		fullTableName := m.fullTableName(table)
		refreshTable(ctx, t, spark, fullTableName)
		duplicates := countSpark(ctx, t, spark, fmt.Sprintf(
			"SELECT count(*) AS cnt FROM (SELECT id FROM %s GROUP BY id HAVING count(*) > 1)", fullTableName))
		require.Equalf(t, int64(0), duplicates, "%s has ids with more than one row in the destination", table)
		if m.updateType == "dv" {
			require.Equalf(t, int64(3), formatVersion(ctx, t, spark, fullTableName), "%s is not a deletion-vector (v3) table", table)
			require.Equalf(t, int64(0), countDeleteFiles(ctx, t, spark, fullTableName, 2), "%s has equality delete files in dv mode", table)
			require.Equalf(t, int64(0), duplicateVectorCount(ctx, t, spark, fullTableName),
				"%s has data files with more than one live deletion vector", table)
		}
	}
}

// sourceRows reads each table's source rows as table -> id -> val, the shape destinationRows returns.
func (m *multiTableRun) sourceRows(ctx context.Context, t *testing.T, tables ...string) map[string]map[string]string {
	t.Helper()
	out := make(map[string]map[string]string, len(tables))
	for _, table := range tables {
		out[table] = m.source.Rows(ctx, t, m.th.TestConfig, table)
	}
	return out
}

// destinationRows reads each table's live rows (those not marked deleted) as table -> id -> val.
func (m *multiTableRun) destinationRows(ctx context.Context, t *testing.T, tables ...string) map[string]map[string]string {
	t.Helper()
	spark := getSparkSession(ctx, t)
	out := make(map[string]map[string]string, len(tables))
	for _, table := range tables {
		fullTableName := m.fullTableName(table)
		refreshTable(ctx, t, spark, fullTableName)
		df, err := spark.Sql(ctx, fmt.Sprintf("SELECT id, val FROM %s WHERE _op_type <> 'd'", fullTableName))
		require.NoError(t, err, "failed to read %s", fullTableName)
		rows, err := df.Collect(ctx)
		require.NoError(t, err, "failed to collect %s", fullTableName)
		live := make(map[string]string, len(rows))
		for _, row := range rows {
			live[fmt.Sprint(row.Value("id"))] = fmt.Sprint(row.Value("val"))
		}
		out[table] = live
	}
	return out
}

func (m *multiTableRun) fullTableName(table string) string {
	return fmt.Sprintf("%s.%s.%s", testutils.IcebergCatalog, m.th.DestinationDB, table)
}

// position reads the source position olake saved, as the driver's SavedPosition extracts it from
// global.state of the state file, and, when the source keeps one, the position the source
// acknowledged. Only the position is compared: the rest of the state file (the list of streams, and
// metadata inside global.state such as MySQL's cached table schemas) may be rewritten or re-ordered
// by a run that did not move the position.
func (m *multiTableRun) position(ctx context.Context, t *testing.T) (state, ack string) {
	t.Helper()
	var doc struct {
		Global *struct {
			State json.RawMessage `json:"state"`
		} `json:"global"`
	}
	require.NoError(t, testutils.UnmarshalFile(m.th.GetFilePath("state.json"), &doc, false), "failed to read state.json")
	require.Truef(t, doc.Global != nil && len(doc.Global.State) > 0, "state.json has no global source position")
	state = m.source.SavedPosition(t, doc.Global.State)
	if m.source.AckedPosition != nil {
		ack, _ = m.source.AckedPosition(ctx, t, m.th.TestConfig)
	}
	return state, ack
}

// requirePositionUnchanged checks that the run neither saved nor acknowledged a new source position.
func (m *multiTableRun) requirePositionUnchanged(ctx context.Context, t *testing.T, stateBefore, ackBefore string) {
	t.Helper()
	state, ack := m.position(ctx, t)
	require.Equal(t, stateBefore, state, "the source position was saved although a table did not commit")
	require.Equal(t, ackBefore, ack, "the source position was acknowledged although a table did not commit")
}

// requirePositionAdvanced checks that the run saved a source position other than stateBefore; a
// rewrite of the global state that leaves the position where it was does not count.
func (m *multiTableRun) requirePositionAdvanced(ctx context.Context, t *testing.T, stateBefore string) {
	t.Helper()
	state, _ := m.position(ctx, t)
	require.NotEqualf(t, stateBefore, state, "the run did not save a new source position")
}

func without(tables []string, table string) []string {
	return slices.DeleteFunc(slices.Clone(tables), func(s string) bool { return s == table })
}

// --- fault injection in the Iceberg JDBC catalog ----------------------------------------------

// icebergCatalogContainer is the Postgres that backs the destination's JDBC catalog (see
// iceberg_s3_destination.json and destination/iceberg/local-test/docker-compose.yml). An Iceberg
// commit lands as an UPDATE of its table's iceberg_tables row there.
const icebergCatalogContainer = "iceberg-postgres"

// injectedCommitFailure is the message the rejecting fault raises; the failed sync's output must carry it.
const injectedCommitFailure = "olake-it injected commit failure"

type catalogFaultAction int

const (
	// catalogFaultReject raises an error in the commit's UPDATE, so the commit fails.
	catalogFaultReject catalogFaultAction = iota
	// catalogFaultHold blocks the commit's UPDATE until its backend is terminated, so the commit
	// never lands; the backend reports itself through application_name so it can be found.
	catalogFaultHold
)

// catalogFault is a row in the catalog's fault table naming one table's iceberg_tables row and what
// a commit to it does: only that row is affected, every other table (this suite's or a concurrent
// suite's) commits as usual.
//
// The trigger that reads the fault table lives as long as some suite uses it (useCatalogFaults), so
// arming and disarming a fault never runs DDL on iceberg_tables: CREATE/DROP TRIGGER takes a lock
// that would queue behind a commit some other suite's fault is holding, and every commit of every
// suite would then queue behind it. With no row in the fault table the trigger does nothing.
type catalogFault struct {
	namespace, table string
	marker           string // application_name a held commit reports
}

// Advisory lock keys in the catalog database. catalogFaultUsersLock is held in shared mode by every
// suite that uses the fault trigger, for as long as it does; catalogFaultInstallLock serializes
// suites installing the trigger at the same time.
const (
	catalogFaultUsersLock   = "hashtext('olake_it_catalog_fault_users')"
	catalogFaultInstallLock = "hashtext('olake_it_catalog_fault_install')"
)

// useCatalogFaults registers the suite as a user of the catalog fault trigger, installs the trigger,
// and on cleanup unregisters the suite and drops the trigger, its function and the fault table if
// no other suite is registered.
//
// A registration is a shared advisory lock held by a psql session that lives as long as the suite,
// so it ends with the session however the suite ends: a crashed run leaves no registration behind.
// The drop runs only after taking the same lock exclusively, so it never runs while another suite
// (whose fault might be holding a commit) is registered, and a suite starting meanwhile waits for
// the drop to finish and then installs the trigger again. A drop that still cannot get its lock on
// iceberg_tables (another test's commit in flight) gives up after lock_timeout instead of queueing
// every commit behind it, and is retried; if it keeps failing the objects stay for the next run.
func useCatalogFaults(t *testing.T) {
	t.Helper()
	// t.Context() is canceled before cleanups run, and the registration must outlive it
	ctx := context.WithoutCancel(t.Context())
	session, err := registerCatalogFaultUser(ctx)
	require.NoError(t, err, "failed to register the suite as a user of the catalog fault trigger")
	t.Cleanup(func() {
		if err := session.close(); err != nil {
			t.Logf("catalog fault registration session ended with: %v", err)
		}
		dropCatalogFaultTrigger(ctx, t)
	})
	require.NoError(t, installCatalogFaultTrigger(ctx), "failed to install the catalog fault trigger")
}

// catalogFaultUser is the psql session holding a suite's registration; closing its stdin ends it.
type catalogFaultUser struct {
	cmd   *exec.Cmd
	stdin io.WriteCloser
}

func registerCatalogFaultUser(ctx context.Context) (*catalogFaultUser, error) {
	// -i: the session reads its stdin, so it ends when the suite closes it or its process dies
	cmd := exec.CommandContext(ctx, "docker", "exec", "-i", icebergCatalogContainer,
		"psql", "-U", "iceberg", "-d", "iceberg", "-X", "-q", "-t", "-A", "-v", "ON_ERROR_STOP=1")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	cmd.Stderr = cmd.Stdout // errors end up in the lines read below
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	user := &catalogFaultUser{cmd: cmd, stdin: stdin}
	if _, err := fmt.Fprintf(stdin, "SELECT pg_advisory_lock_shared(%s);\nSELECT 'registered';\n", catalogFaultUsersLock); err != nil {
		_ = user.close()
		return nil, err
	}
	// the shared lock waits only for a drop in progress; wait at most a few minutes for it
	registered := make(chan error, 1)
	go func() {
		var lines []string
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			if line := strings.TrimSpace(scanner.Text()); line == "registered" {
				registered <- nil
				_, _ = io.Copy(io.Discard, stdout)
				return
			} else if line != "" {
				lines = append(lines, line)
			}
		}
		registered <- fmt.Errorf("the registration session ended: %s", strings.Join(lines, "; "))
	}()
	select {
	case err = <-registered:
	case <-time.After(3 * time.Minute):
		err = fmt.Errorf("timed out waiting for the shared lock on %s", catalogFaultUsersLock)
	}
	if err != nil {
		_ = user.close()
		return nil, err
	}
	return user, nil
}

func (u *catalogFaultUser) close() error {
	_ = u.stdin.Close()
	done := make(chan error, 1)
	go func() { done <- u.cmd.Wait() }()
	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		_ = u.cmd.Process.Kill()
		return <-done
	}
}

// catalogFaultInUse is the notice dropCatalogFaultTrigger's SQL raises when another suite is registered.
const catalogFaultInUse = "olake-it: catalog fault trigger still in use"

// dropCatalogFaultTrigger drops the fault trigger, its function and the fault table if no suite is
// registered. Commits a crashed run's fault may still hold are ended first: with no suite
// registered, nothing is waiting for them. Failures are logged, never fatal: the objects are
// harmless when left, and the next suite to finish drops them.
func dropCatalogFaultTrigger(ctx context.Context, t *testing.T) {
	t.Helper()
	query := fmt.Sprintf(`
		DO $drop$
		BEGIN
			IF NOT pg_try_advisory_xact_lock(%s) THEN
				RAISE NOTICE '%s';
				RETURN;
			END IF;
			PERFORM pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name LIKE 'olake-it-hold:%%';
			PERFORM set_config('lock_timeout', '10s', true);
			DROP TRIGGER IF EXISTS olake_it_catalog_fault ON iceberg_tables;
			DROP FUNCTION IF EXISTS olake_it_catalog_fault();
			DROP TABLE IF EXISTS olake_it_catalog_faults;
		END
		$drop$;`, catalogFaultUsersLock, catalogFaultInUse)
	for attempt := 1; ; attempt++ {
		out, err := catalogSQL(ctx, query)
		switch {
		case err == nil && strings.Contains(out, catalogFaultInUse):
			t.Logf("catalog fault trigger left in place: another suite still uses it")
			return
		case err == nil:
			t.Logf("catalog fault trigger dropped")
			return
		case attempt == 3:
			t.Logf("failed to drop the catalog fault trigger, leaving it for the next run: %v", err)
			return
		}
		t.Logf("failed to drop the catalog fault trigger (attempt %d), retrying: %v", attempt, err)
		time.Sleep(5 * time.Second)
	}
}

// installCatalogFaultTrigger creates the fault table, its trigger function and the trigger on
// iceberg_tables, unless they exist. Serialized by an advisory lock, for suites starting together.
func installCatalogFaultTrigger(ctx context.Context) error {
	_, err := catalogSQL(ctx, fmt.Sprintf(`
		DO $install$
		BEGIN
			PERFORM pg_advisory_xact_lock(%s);
			CREATE TABLE IF NOT EXISTS olake_it_catalog_faults (
				table_namespace TEXT NOT NULL,
				table_name      TEXT NOT NULL,
				action          TEXT NOT NULL,
				marker          TEXT NOT NULL,
				PRIMARY KEY (table_namespace, table_name)
			);
			CREATE OR REPLACE FUNCTION olake_it_catalog_fault() RETURNS trigger LANGUAGE plpgsql AS $fault$
			DECLARE
				fault RECORD;
			BEGIN
				SELECT action, marker INTO fault FROM olake_it_catalog_faults
					WHERE table_namespace = OLD.table_namespace AND table_name = OLD.table_name;
				IF FOUND THEN
					IF fault.action = 'reject' THEN
						RAISE EXCEPTION '%s on %%.%%', OLD.table_namespace, OLD.table_name;
					END IF;
					PERFORM set_config('application_name', fault.marker, true);
					PERFORM pg_sleep(3600);
				END IF;
				RETURN NEW;
			END
			$fault$;
			IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'olake_it_catalog_fault' AND tgrelid = 'iceberg_tables'::regclass) THEN
				CREATE TRIGGER olake_it_catalog_fault BEFORE UPDATE ON iceberg_tables
					FOR EACH ROW EXECUTE FUNCTION olake_it_catalog_fault();
			END IF;
		END
		$install$;`, catalogFaultInstallLock, injectedCommitFailure))
	return err
}

func (m *multiTableRun) installCatalogFault(ctx context.Context, t *testing.T, table string, action catalogFaultAction) *catalogFault {
	t.Helper()
	fault := &catalogFault{
		namespace: m.th.DestinationDB,
		table:     table,
		marker:    "olake-it-hold:" + m.th.Driver + ":" + table,
	}
	// application_name is cut at 63 bytes, and a cut marker would never be found
	require.LessOrEqualf(t, len(fault.marker), 63, "catalog fault marker %q is too long", fault.marker)
	// A leftover from an aborted run would hold the catalog row or fail an unrelated commit.
	fault.remove(ctx, t)
	t.Cleanup(func() { fault.remove(context.WithoutCancel(ctx), t) })
	_, err := catalogSQL(ctx, fmt.Sprintf(
		"INSERT INTO olake_it_catalog_faults (table_namespace, table_name, action, marker) VALUES ('%s', '%s', '%s', '%s')",
		fault.namespace, fault.table, testutils.Ternary(action == catalogFaultHold, "hold", "reject").(string), fault.marker))
	require.NoError(t, err, "failed to arm the catalog fault on %s", table)
	t.Logf("catalog fault armed on %s.%s", fault.namespace, table)
	return fault
}

// remove disarms the fault and ends any commit it holds, aborting that transaction so the commit
// never lands. Safe to repeat.
func (f *catalogFault) remove(ctx context.Context, t *testing.T) {
	t.Helper()
	if _, err := catalogSQL(ctx, fmt.Sprintf(
		"DELETE FROM olake_it_catalog_faults WHERE table_namespace = '%s' AND table_name = '%s'", f.namespace, f.table)); err != nil {
		t.Errorf("failed to disarm the catalog fault on %s.%s: %v", f.namespace, f.table, err)
	}
	if _, err := catalogSQL(ctx, fmt.Sprintf(
		"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = '%s'", f.marker)); err != nil {
		t.Errorf("failed to end the commit held by the catalog fault: %v", err)
	}
	if !pollUntil(ctx, time.Minute, func() bool { return f.heldCommits(ctx, t) == 0 }) {
		t.Errorf("the commit held by the catalog fault %s did not end", f.marker)
	}
}

// heldCommits counts the commits the fault is holding open right now.
func (f *catalogFault) heldCommits(ctx context.Context, t *testing.T) int {
	t.Helper()
	out, err := catalogSQL(ctx, fmt.Sprintf("SELECT count(*) FROM pg_stat_activity WHERE application_name = '%s'", f.marker))
	if err != nil {
		t.Logf("failed to look for held commits: %v", err)
		return -1
	}
	var n int
	if _, scanErr := fmt.Sscan(out, &n); scanErr != nil {
		t.Logf("failed to parse held-commit count %q: %v", out, scanErr)
		return -1
	}
	return n
}

// catalogSQL runs SQL in the JDBC catalog database and returns its unaligned output.
func catalogSQL(ctx context.Context, query string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", "exec", icebergCatalogContainer,
		"psql", "-U", "iceberg", "-d", "iceberg", "-X", "-q", "-t", "-A", "-v", "ON_ERROR_STOP=1", "-c", query).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%w: %s", err, out)
	}
	return strings.TrimSpace(string(out)), nil
}

// metadataLocations reads the catalog's current metadata file of each table; it changes exactly
// when a commit to that table lands.
func (m *multiTableRun) metadataLocations(ctx context.Context, t *testing.T) map[string]string {
	t.Helper()
	locations, err := m.readMetadataLocations(ctx)
	require.NoError(t, err, "failed to read the catalog's metadata locations")
	require.Len(t, locations, len(m.tables), "the catalog does not list every table: %v", locations)
	return locations
}

func (m *multiTableRun) readMetadataLocations(ctx context.Context) (map[string]string, error) {
	out, err := catalogSQL(ctx, fmt.Sprintf(
		"SELECT table_name || '|' || metadata_location FROM iceberg_tables WHERE table_namespace = '%s' AND table_name IN ('%s')",
		m.th.DestinationDB, strings.Join(m.tables, "','")))
	if err != nil {
		return nil, err
	}
	locations := map[string]string{}
	for _, line := range strings.Split(out, "\n") {
		if table, location, ok := strings.Cut(line, "|"); ok {
			locations[table] = location
		}
	}
	return locations, nil
}

// pollUntil checks condition every half second, on the calling goroutine (so condition may log),
// until it holds or timeout passes, and reports whether it held.
func pollUntil(ctx context.Context, timeout time.Duration, condition func() bool) bool {
	deadline := time.Now().Add(timeout)
	for {
		if condition() {
			return true
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return false
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// crashMidCommit runs a sync with crashTable's commit held in the catalog, waits until every other
// table has committed, and kills the sync container: the process dies after some tables committed
// and before crashTable did. The held commit is then aborted, so it never lands.
func (m *multiTableRun) crashMidCommit(ctx context.Context, t *testing.T, crashTable string) {
	t.Helper()
	th := m.th
	before := m.metadataLocations(ctx, t)
	fault := m.installCatalogFault(ctx, t, crashTable, catalogFaultHold)

	name := fmt.Sprintf("olake-it-%s-%s-crash-%d", th.Driver, th.Suite, time.Now().UnixNano())
	args := testutils.DockerRunArgs(th.TestConfig,
		[]string{"--add-host", "host.docker.internal:host-gateway", "--name", name},
		testutils.SyncArgs(th.TestConfig, true, th.IcebergDestinationFile(), "--destination-database-prefix", th.UniqueID()))
	runCtx, cancel := context.WithTimeout(ctx, testutils.SyncTimeout)
	defer cancel()
	type result struct {
		out []byte
		err error
	}
	done := make(chan result, 1)
	go func() {
		out, err := exec.CommandContext(runCtx, "docker", args...).CombinedOutput()
		done <- result{out, err}
	}()
	defer func() { _ = exec.Command("docker", "rm", "-f", name).Run() }()

	others := without(m.tables, crashTable)
	var exited *result
	reached := pollUntil(ctx, testutils.SyncTimeout, func() bool {
		select {
		case r := <-done:
			exited = &r
			return true
		default:
		}
		if fault.heldCommits(ctx, t) != 1 {
			return false
		}
		now, err := m.readMetadataLocations(ctx)
		if err != nil {
			t.Logf("failed to read the catalog's metadata locations: %v", err)
			return false
		}
		for _, table := range others {
			if now[table] == before[table] {
				return false
			}
		}
		return true
	})
	if exited != nil {
		t.Fatalf("the sync exited before the crash point (err %v):\n%s", exited.err, exited.out)
	}
	require.Truef(t, reached, "the sync never reached the point where %s was committing and the other tables had committed", crashTable)

	t.Logf("%s committed, %s is committing: killing the sync container %s", strings.Join(others, ", "), crashTable, name)
	out, err := exec.Command("docker", "kill", name).CombinedOutput()
	require.NoError(t, err, "failed to kill %s: %s", name, out)
	r := <-done
	code, _, _ := testutils.DockerExitResult(r.out, r.err, "sync")
	require.NotEqualf(t, 0, code, "the killed sync reported success:\n%s", r.out)
	fault.remove(ctx, t)

	after := m.metadataLocations(ctx, t)
	require.Equal(t, before[crashTable], after[crashTable], "the interrupted commit of %s landed", crashTable)

	// The killed process's replication connection can outlive it for a moment; the next run needs the
	// source free again.
	if m.source.AckedPosition != nil {
		require.Truef(t, pollUntil(ctx, time.Minute, func() bool {
			_, active := m.source.AckedPosition(ctx, t, th.TestConfig)
			return !active
		}), "the source still holds the killed sync's connection")
	}
}
