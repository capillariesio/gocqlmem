package gocqlmem

import (
	"context"
	"fmt"
	"testing"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/capillariesio/gocqlmem/gocqlshims"
	"github.com/stretchr/testify/assert"
)

func newBatchTestSession(t *testing.T) gocqlshims.Session {
	s := NewGocqlmemSession()
	assert.Nil(t, s.Query("CREATE KEYSPACE ks1").Exec())
	assert.Nil(t, s.Query("CREATE TABLE ks1.t1 (a int, b text, primary key (a))").Exec())
	assert.Nil(t, s.Query("INSERT INTO ks1.t1 (a,b) VALUES (1,'one')").Exec())
	return s
}

func readBatchTestTable(t *testing.T, s gocqlshims.Session) map[int32]string {
	rows, err := s.Query("SELECT a, b FROM ks1.t1").Iter().SliceMap()
	assert.Nil(t, err)
	result := map[int32]string{}
	for _, row := range rows {
		result[row["a"].(int32)] = fmt.Sprint(row["b"])
	}
	return result
}

// Parser

func TestBatchHelpers(t *testing.T) {
	assert.Equal(t, 0, countBindMarkers(`no markers`))
	assert.Equal(t, 2, countBindMarkers(`a = ? AND b = '?' AND "c?" = ? AND d = 'it''s ?'`))

	start, end := findApplyBatch(`x = 'apply batch' APPLY   BATCH; y`)
	assert.Equal(t, 18, start)
	assert.Equal(t, 31, end)
	start, end = findApplyBatch(`nothing to apply here, 'APPLY BATCH'`)
	assert.Equal(t, -1, start)
	assert.Equal(t, -1, end)
	// Must not be a tail of another word
	start, _ = findApplyBatch(`reapply batch`)
	assert.Equal(t, -1, start)

	assert.Equal(t, []string{"a", " 'b;c' ", "d"}, splitStatements(`a; 'b;c' ;d`))
	assert.Equal(t, []string{"a", ""}, splitStatements(`a;`))
}

func TestParseBatch(t *testing.T) {
	cmds, err := ParseCommands(`BEGIN BATCH
		INSERT INTO ks1.t1 (a,b) VALUES (1,'a;b');
		UPDATE ks1.t1 SET b='z' WHERE a=1;
		DELETE FROM ks1.t1 WHERE a=2
	APPLY BATCH;`, nil)
	assert.Nil(t, err)
	assert.Equal(t, 1, len(cmds))
	cmd, ok := cmds[0].(*CommandBatch)
	assert.True(t, ok)
	assert.Equal(t, gocql.LoggedBatch, cmd.BatchType)
	assert.Equal(t, 3, len(cmd.Statements))
	assert.Equal(t, 3, len(cmd.StatementParams))
	assert.Equal(t, "", cmd.GetCtxKeyspace())

	insert, ok := cmd.Statements[0].(*CommandInsert)
	assert.True(t, ok)
	assert.Equal(t, "t1", insert.TableName)
	assert.Equal(t, "ks1", insert.GetCtxKeyspace())
	assert.Equal(t, "a;b", insert.ColumnValues[1])
	_, ok = cmd.Statements[1].(*CommandUpdate)
	assert.True(t, ok)
	_, ok = cmd.Statements[2].(*CommandDelete)
	assert.True(t, ok)
}

func TestParseBatchTypesAndUsing(t *testing.T) {
	cmds, err := ParseCommands(`begin unlogged batch using timestamp 1234 insert into ks1.t1 (a,b) values (1,'a') apply batch`, nil)
	assert.Nil(t, err)
	assert.Equal(t, gocql.UnloggedBatch, cmds[0].(*CommandBatch).BatchType)

	cmds, err = ParseCommands(`BEGIN COUNTER BATCH UPDATE ks1.t1 SET b = b + 1 WHERE a = 1 APPLY BATCH`, nil)
	assert.Nil(t, err)
	assert.Equal(t, gocql.CounterBatch, cmds[0].(*CommandBatch).BatchType)

	// USING TIMESTAMP ? takes the first prepared param
	cmds, err = ParseCommands(`BEGIN BATCH USING TIMESTAMP ? INSERT INTO ks1.t1 (a,b) VALUES (?,?) APPLY BATCH`, []any{int64(1234), 7, "x"})
	assert.Nil(t, err)
	cmd, ok := cmds[0].(*CommandBatch)
	assert.True(t, ok)
	assert.Equal(t, []any{7, "x"}, cmd.StatementParams[0])
	assert.Equal(t, "x", cmd.Statements[0].(*CommandInsert).ColumnValues[1])

	_, err = ParseCommands(`BEGIN BATCH USING TIMESTAMP ? INSERT INTO ks1.t1 (a,b) VALUES (1,'a') APPLY BATCH`, nil)
	assert.Contains(t, err.Error(), "not enough prepared params")
}

func TestParseBatchParams(t *testing.T) {
	cmds, err := ParseCommands(`BEGIN BATCH
		INSERT INTO ks1.t1 (a,b) VALUES (?,?);
		DELETE FROM ks1.t1 WHERE a = ?;
		UPDATE ks1.t1 SET b = 'x' WHERE a = 5
	APPLY BATCH`, []any{1, "x", 2})
	assert.Nil(t, err)
	cmd, ok := cmds[0].(*CommandBatch)
	assert.True(t, ok)
	assert.Equal(t, []any{1, "x"}, cmd.StatementParams[0])
	assert.Equal(t, []any{2}, cmd.StatementParams[1])
	assert.Equal(t, 0, len(cmd.StatementParams[2]))

	_, err = ParseCommands(`BEGIN BATCH INSERT INTO ks1.t1 (a,b) VALUES (?,?) APPLY BATCH`, []any{1})
	assert.Contains(t, err.Error(), "not enough prepared params")
}

func TestParseBatchKeyspaceContext(t *testing.T) {
	cmds, err := ParseCommands(`USE ks1; BEGIN BATCH INSERT INTO t1 (a,b) VALUES (1,'a'); INSERT INTO ks2.t2 (a,b) VALUES (1,'a') APPLY BATCH`, nil)
	assert.Nil(t, err)
	cmd, ok := cmds[1].(*CommandBatch)
	assert.True(t, ok)
	assert.Equal(t, "ks1", cmd.Statements[0].GetCtxKeyspace())
	assert.Equal(t, "ks2", cmd.Statements[1].GetCtxKeyspace())

	_, err = ParseCommands(`BEGIN BATCH INSERT INTO t1 (a,b) VALUES (1,'a') APPLY BATCH`, nil)
	assert.Contains(t, err.Error(), "cannot detect keyspace for statement 0 of batch command 0")
}

func TestParseBatchErrors(t *testing.T) {
	var err error
	_, err = ParseCommands(`BEGIN BATCH INSERT INTO ks1.t1 (a,b) VALUES (1,'a')`, nil)
	assert.Contains(t, err.Error(), "expected APPLY BATCH")

	_, err = ParseCommands(`BEGIN INSERT INTO ks1.t1 (a,b) VALUES (1,'a') APPLY BATCH`, nil)
	assert.Contains(t, err.Error(), "expected BATCH")

	_, err = ParseCommands(`BEGIN BATCH APPLY BATCH`, nil)
	assert.Contains(t, err.Error(), "at least one statement")

	_, err = ParseCommands(`BEGIN BATCH ; ; APPLY BATCH`, nil)
	assert.Contains(t, err.Error(), "at least one statement")

	_, err = ParseCommands(`BEGIN BATCH SELECT a FROM ks1.t1 APPLY BATCH`, nil)
	assert.Contains(t, err.Error(), "only INSERT, UPDATE and DELETE are allowed in a batch")

	_, err = ParseCommands(`BEGIN BATCH CREATE TABLE ks1.t2 (a int, primary key (a)) APPLY BATCH`, nil)
	assert.Contains(t, err.Error(), "only INSERT, UPDATE and DELETE are allowed in a batch")

	_, err = ParseCommands(`BEGIN BATCH INSERT INTO ks1.t1 (a) VALUES (1,2) APPLY BATCH`, nil)
	assert.Contains(t, err.Error(), "batch statement 0")
}

// Execution

func TestBatchApplied(t *testing.T) {
	s := newBatchTestSession(t)
	err := s.Query(`BEGIN BATCH
		INSERT INTO ks1.t1 (a,b) VALUES (2,'two');
		INSERT INTO ks1.t1 (a,b) VALUES (3,'three');
		UPDATE ks1.t1 SET b='uno' WHERE a=1;
		DELETE FROM ks1.t1 WHERE a=3
	APPLY BATCH`).Exec()
	assert.Nil(t, err)
	assert.Equal(t, map[int32]string{1: "uno", 2: "two"}, readBatchTestTable(t, s))
}

func TestBatchWithParams(t *testing.T) {
	s := newBatchTestSession(t)
	err := s.Query(`BEGIN BATCH
		INSERT INTO ks1.t1 (a,b) VALUES (?,?);
		UPDATE ks1.t1 SET b = ? WHERE a = ?;
		DELETE FROM ks1.t1 WHERE a = ?
	APPLY BATCH`, 30, "x", "y", 30, 1).Exec()
	assert.Nil(t, err)
	assert.Equal(t, map[int32]string{30: "y"}, readBatchTestTable(t, s))
}

func TestBatchRollbackOnError(t *testing.T) {
	s := newBatchTestSession(t)
	// The second insert fails, the first one must be rolled back, the update too
	err := s.Query(`BEGIN BATCH
		INSERT INTO ks1.t1 (a,b) VALUES (10,'ten');
		UPDATE ks1.t1 SET b='changed' WHERE a=1;
		INSERT INTO ks1.t1 (a,b) VALUES (1,'duplicate')
	APPLY BATCH`).Exec()
	assert.NotNil(t, err)
	assert.Contains(t, err.Error(), "batch statement 2 failed, batch was rolled back")
	assert.Contains(t, err.Error(), "cannot upsert duplicate")
	assert.Equal(t, map[int32]string{1: "one"}, readBatchTestTable(t, s))
}

func TestBatchFailsBeforeChangingAnything(t *testing.T) {
	s := newBatchTestSession(t)
	err := s.Query(`BEGIN BATCH
		INSERT INTO ks1.t1 (a,b) VALUES (10,'ten');
		INSERT INTO ks1.nosuchtable (a,b) VALUES (1,'a')
	APPLY BATCH`).Exec()
	assert.NotNil(t, err)
	assert.Contains(t, err.Error(), "batch statement 1")
	assert.Contains(t, err.Error(), "nosuchtable was not found")
	assert.Equal(t, map[int32]string{1: "one"}, readBatchTestTable(t, s))

	err = s.Query(`BEGIN BATCH INSERT INTO nosuchks.t1 (a,b) VALUES (1,'a') APPLY BATCH`).Exec()
	assert.NotNil(t, err)
	assert.Contains(t, err.Error(), "keyspace nosuchks does not exist")
}

func TestBatchConditional(t *testing.T) {
	s := newBatchTestSession(t)

	// Condition fails (row 1 exists): nothing is applied
	applied, err := s.Query(`BEGIN BATCH
		INSERT INTO ks1.t1 (a,b) VALUES (20,'twenty');
		INSERT INTO ks1.t1 (a,b) VALUES (1,'again') IF NOT EXISTS
	APPLY BATCH`).ScanCAS()
	assert.Nil(t, err)
	assert.False(t, applied)
	assert.Equal(t, map[int32]string{1: "one"}, readBatchTestTable(t, s))

	// Condition passes: everything is applied
	applied, err = s.Query(`BEGIN BATCH
		INSERT INTO ks1.t1 (a,b) VALUES (21,'twenty one');
		INSERT INTO ks1.t1 (a,b) VALUES (22,'twenty two') IF NOT EXISTS
	APPLY BATCH`).ScanCAS()
	assert.Nil(t, err)
	assert.True(t, applied)
	assert.Equal(t, map[int32]string{1: "one", 21: "twenty one", 22: "twenty two"}, readBatchTestTable(t, s))

	// UPDATE ... IF EXISTS on a missing row fails the whole batch
	applied, err = s.Query(`BEGIN BATCH
		DELETE FROM ks1.t1 WHERE a=21;
		UPDATE ks1.t1 SET b='x' WHERE a=999 IF EXISTS
	APPLY BATCH`).ScanCAS()
	assert.Nil(t, err)
	assert.False(t, applied)
	assert.Equal(t, map[int32]string{1: "one", 21: "twenty one", 22: "twenty two"}, readBatchTestTable(t, s))

	// MapScanCAS reports [applied] too
	dest := map[string]any{}
	applied, err = s.Query(`BEGIN BATCH UPDATE ks1.t1 SET b='x' WHERE a=1 IF EXISTS APPLY BATCH`).MapScanCAS(dest)
	assert.Nil(t, err)
	assert.True(t, applied)
	assert.Equal(t, "x", readBatchTestTable(t, s)[1])
}

func TestBatchAcrossTables(t *testing.T) {
	s := newBatchTestSession(t)
	assert.Nil(t, s.Query("CREATE TABLE ks1.t2 (a int, c text, primary key (a))").Exec())

	err := s.Query(`BEGIN BATCH
		INSERT INTO ks1.t1 (a,b) VALUES (2,'two');
		INSERT INTO ks1.t2 (a,c) VALUES (2,'dos')
	APPLY BATCH`).Exec()
	assert.Nil(t, err)
	rows, err := s.Query("SELECT a, c FROM ks1.t2").Iter().SliceMap()
	assert.Nil(t, err)
	assert.Equal(t, 1, len(rows))
	assert.Equal(t, "dos", rows[0]["c"])

	// A failure in one table rolls back the other one too
	err = s.Query(`BEGIN BATCH
		INSERT INTO ks1.t2 (a,c) VALUES (3,'tres');
		INSERT INTO ks1.t1 (a,b) VALUES (1,'duplicate')
	APPLY BATCH`).Exec()
	assert.NotNil(t, err)
	rows, err = s.Query("SELECT a, c FROM ks1.t2").Iter().SliceMap()
	assert.Nil(t, err)
	assert.Equal(t, 1, len(rows))
}

func TestBatchCounterRestrictions(t *testing.T) {
	s := newBatchTestSession(t)
	err := s.Query(`BEGIN COUNTER BATCH INSERT INTO ks1.t1 (a,b) VALUES (5,'x') APPLY BATCH`).Exec()
	assert.NotNil(t, err)
	assert.Contains(t, err.Error(), "only UPDATE is allowed in a counter batch")
}

func TestBatchGuardsAgainstHandMadeCommands(t *testing.T) {
	s := newBatchTestSession(t)
	// execBatch must also guard against hand-made commands
	sess, ok := s.(*gocqlmemSession)
	assert.True(t, ok)
	_, err := sess.execBatch(&CommandBatch{})
	assert.Contains(t, err.Error(), "at least one statement")

	_, err = sess.execBatch(&CommandBatch{Statements: []Command{&CommandUseKeyspace{KeyspaceName: "ks1"}}})
	assert.Contains(t, err.Error(), "sets of params")

	_, err = sess.execBatch(&CommandBatch{Statements: []Command{&CommandUseKeyspace{KeyspaceName: "ks1"}}, StatementParams: [][]any{nil}})
	assert.Contains(t, err.Error(), "only INSERT, UPDATE and DELETE are allowed in a batch")

	_, err = sess.execBatchStatement(&CommandUseKeyspace{KeyspaceName: "ks1"}, nil)
	assert.Contains(t, err.Error(), "only INSERT, UPDATE and DELETE are allowed in a batch")
}

// gocqlshims.Batch

func TestSessionBatch(t *testing.T) {
	s := newBatchTestSession(t)

	b := s.Batch(gocql.LoggedBatch)
	assert.Equal(t, 0, b.Size())
	b = b.Query("INSERT INTO ks1.t1 (a,b) VALUES (?,?)", 40, "forty").
		Query("INSERT INTO ks1.t1 (a,b) VALUES (?,?)", 41, "forty one").
		Query("UPDATE ks1.t1 SET b = ? WHERE a = ?", "uno", 1).
		Consistency(gocql.Quorum)
	assert.Equal(t, 3, b.Size())
	assert.Nil(t, b.Exec())
	assert.Equal(t, map[int32]string{1: "uno", 40: "forty", 41: "forty one"}, readBatchTestTable(t, s))
}

func TestSessionBatchRollback(t *testing.T) {
	s := newBatchTestSession(t)

	err := s.Batch(gocql.UnloggedBatch).
		Query("INSERT INTO ks1.t1 (a,b) VALUES (?,?)", 50, "fifty").
		Query("INSERT INTO ks1.t1 (a,b) VALUES (?,?)", 1, "duplicate").
		ExecContext(context.Background())
	assert.NotNil(t, err)
	assert.Contains(t, err.Error(), "rolled back")
	assert.Equal(t, map[int32]string{1: "one"}, readBatchTestTable(t, s))
}

func TestSessionBatchErrors(t *testing.T) {
	s := newBatchTestSession(t)

	err := s.Batch(gocql.LoggedBatch).Exec()
	assert.Contains(t, err.Error(), "no queries in the batch")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = s.Batch(gocql.LoggedBatch).Query("INSERT INTO ks1.t1 (a,b) VALUES (7,'x')").ExecContext(ctx)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, map[int32]string{1: "one"}, readBatchTestTable(t, s))

	err = s.Batch(gocql.LoggedBatch).Query("INSERT INTO ks1.t1 (a,b) VALUES (?,?)", 1).Exec()
	assert.Contains(t, err.Error(), "batch statement 0")

	err = s.Batch(gocql.LoggedBatch).Query("INSERT INTO ks1.t1 (a,b) VALUES (7,'x'); INSERT INTO ks1.t1 (a,b) VALUES (8,'y')").Exec()
	assert.Contains(t, err.Error(), "exactly one CQL cmd expected")

	err = s.Batch(gocql.LoggedBatch).Query("SELECT a FROM ks1.t1").Exec()
	assert.Contains(t, err.Error(), "only INSERT, UPDATE and DELETE are allowed in a batch")

	// Unqualified table and no USE: no keyspace to run the statement in
	err = s.Batch(gocql.LoggedBatch).Query("INSERT INTO t1 (a,b) VALUES (7,'x')").Exec()
	assert.Contains(t, err.Error(), "cannot detect keyspace")
}
