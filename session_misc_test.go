package gocqlmem

import (
	"context"
	"testing"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
)

func TestSessionLifecycle(t *testing.T) {
	s := NewGocqlmemSession()
	assert.Nil(t, s.AwaitSchemaAgreement(context.Background()))
	assert.Equal(t, 0, len(s.GetHosts()))
	_, err := s.KeyspaceMetadata("ks1")
	assert.NotNil(t, err)

	assert.False(t, s.Closed())
	s.Close()
	assert.True(t, s.Closed())
}

func TestQueryAccessors(t *testing.T) {
	s := NewGocqlmemSession()
	q := s.Query("USE ks1")

	q.Consistency(gocql.Quorum)
	assert.Equal(t, gocql.Quorum, q.GetConsistency())
	assert.False(t, q.IsIdempotent())
	q.Idempotent(true)
	assert.True(t, q.IsIdempotent())
	q.SetHostID("host1")
	assert.Equal(t, "host1", q.GetHostID())
	q.SetKeyspace("ks1")
	assert.Equal(t, "ks1", q.Keyspace())

	// These are accepted and chainable, they do not change the behavior
	chained := q.CustomPayload(nil).Trace(nil).Observer(nil).DefaultTimestamp(true).WithTimestamp(1).
		RoutingKey(nil).Prefetch(0.5).RetryPolicy(nil).SetSpeculativeExecutionPolicy(nil).Bind().
		SerialConsistency(gocql.Serial).NoSkipMetadata().WithNowInSeconds(1).PageSize(10).PageState(nil)
	assert.NotNil(t, chained)
}

func TestExecContext(t *testing.T) {
	s := NewGocqlmemSession()
	assert.Nil(t, s.Query("CREATE KEYSPACE ks1").ExecContext(context.Background()))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := s.Query("CREATE KEYSPACE ks2").ExecContext(ctx)
	assert.ErrorIs(t, err, context.Canceled)
	// Nothing was executed
	assert.Nil(t, s.Query("CREATE KEYSPACE ks2").Exec())
}

func TestUnsupportedAndBrokenCommands(t *testing.T) {
	s := NewGocqlmemSession()
	assert.NotNil(t, s.Query("SELEKT 1").Exec())
	assert.Contains(t, s.Query("USE ks1; USE ks2").Exec().Error(), "exactly one CQL cmd expected")
	assert.Nil(t, s.Query("USE ks1").Exec()) // USE only sets the keyspace of the iter
}

func TestKeyspaceErrors(t *testing.T) {
	s := NewGocqlmemSession()
	assert.Nil(t, s.Query("CREATE KEYSPACE ks1").Exec())
	assert.Contains(t, s.Query("CREATE KEYSPACE ks1").Exec().Error(), "already exists")
	assert.Nil(t, s.Query("CREATE KEYSPACE IF NOT EXISTS ks1").Exec())
	assert.Contains(t, s.Query("DROP KEYSPACE ks2").Exec().Error(), "was not found")
	assert.Nil(t, s.Query("DROP KEYSPACE IF EXISTS ks2").Exec())
	assert.Nil(t, s.Query("DROP KEYSPACE ks1").Exec())

	assert.Contains(t, s.Query("CREATE TABLE ks1.t1 (a int, primary key (a))").Exec().Error(), "keyspace ks1 does not exist")
	assert.Contains(t, s.Query("TRUNCATE ks1.t1").Exec().Error(), "keyspace ks1 does not exist")
	assert.Contains(t, s.Query("DROP TABLE ks1.t1").Exec().Error(), "keyspace ks1 does not exist")
	assert.Contains(t, s.Query("INSERT INTO ks1.t1 (a) VALUES (1)").Exec().Error(), "keyspace ks1 does not exist")
	assert.Contains(t, s.Query("UPDATE ks1.t1 SET a = 1 WHERE a = 1").Exec().Error(), "keyspace ks1 does not exist")
	assert.Contains(t, s.Query("DELETE FROM ks1.t1 WHERE a = 1").Exec().Error(), "keyspace ks1 does not exist")
	_, err := s.Query("SELECT a FROM ks1.t1").Iter().SliceMap()
	assert.Contains(t, err.Error(), "keyspace ks1 does not exist")
}

func TestTableErrors(t *testing.T) {
	s := NewGocqlmemSession()
	assert.Nil(t, s.Query("CREATE KEYSPACE ks1").Exec())
	assert.Nil(t, s.Query("CREATE TABLE ks1.t1 (a int, primary key (a))").Exec())
	assert.Contains(t, s.Query("CREATE TABLE ks1.t1 (a int, primary key (a))").Exec().Error(), "already exists")
	assert.Nil(t, s.Query("CREATE TABLE IF NOT EXISTS ks1.t1 (a int, primary key (a))").Exec())

	assert.Contains(t, s.Query("TRUNCATE ks1.t2").Exec().Error(), "cannot truncate table t2")
	assert.Contains(t, s.Query("DROP TABLE ks1.t2").Exec().Error(), "cannot drop table t2")
	assert.Nil(t, s.Query("DROP TABLE IF EXISTS ks1.t2").Exec())
	assert.Contains(t, s.Query("INSERT INTO ks1.t2 (a) VALUES (1)").Exec().Error(), "cannot insert into table t2")
	assert.Contains(t, s.Query("UPDATE ks1.t2 SET a = 1 WHERE a = 1").Exec().Error(), "cannot update table t2")
	assert.Contains(t, s.Query("DELETE FROM ks1.t2 WHERE a = 1").Exec().Error(), "cannot delete from table t2")
	_, err := s.Query("SELECT a FROM ks1.t2").Iter().SliceMap()
	assert.Contains(t, err.Error(), "cannot select from")

	assert.Nil(t, s.Query("INSERT INTO ks1.t1 (a) VALUES (1)").Exec())
	assert.Nil(t, s.Query("TRUNCATE ks1.t1").Exec())
	rows, err := s.Query("SELECT a FROM ks1.t1").Iter().SliceMap()
	assert.Nil(t, err)
	assert.Equal(t, 0, len(rows))
	assert.Nil(t, s.Query("DROP TABLE ks1.t1").Exec())
}

func TestInsertUnknownColumn(t *testing.T) {
	s := newBatchTestSession(t)

	err := s.Query("INSERT INTO ks1.t1 (a,nosuchcolumn) VALUES (2,'x')").Exec()
	assert.NotNil(t, err)
	assert.Contains(t, err.Error(), "unknown column nosuchcolumn")

	// Unknown column is detected wherever it is in the list, and nothing is inserted
	err = s.Query("INSERT INTO ks1.t1 (nosuchcolumn,a,b) VALUES (1,3,'x')").Exec()
	assert.Contains(t, err.Error(), "unknown column nosuchcolumn")
	assert.Equal(t, map[int32]string{1: "one"}, readBatchTestTable(t, s))

	// Columns may be listed in any order
	assert.Nil(t, s.Query("INSERT INTO ks1.t1 (b,a) VALUES ('two',2)").Exec())
	assert.Equal(t, map[int32]string{1: "one", 2: "two"}, readBatchTestTable(t, s))

	// NULL into a key column is rejected whatever its position in the list
	err = s.Query("INSERT INTO ks1.t1 (b,a) VALUES ('x',NULL)").Exec()
	assert.NotNil(t, err)

	// Same inside a batch: rolled back
	err = s.Query(`BEGIN BATCH
		INSERT INTO ks1.t1 (a,b) VALUES (9,'nine');
		INSERT INTO ks1.t1 (a,nosuchcolumn) VALUES (10,'x')
	APPLY BATCH`).Exec()
	assert.Contains(t, err.Error(), "unknown column nosuchcolumn")
	assert.Equal(t, map[int32]string{1: "one", 2: "two"}, readBatchTestTable(t, s))
}
