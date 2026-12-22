package gocqlmem

import (
	"testing"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/capillariesio/gocqlmem/gocqlshims"
	"github.com/stretchr/testify/assert"
)

func newScanQuerySession(t *testing.T) gocqlshims.Session {
	s := NewGocqlmemSession()
	assert.Nil(t, s.Query("CREATE KEYSPACE ks1").Exec())
	assert.Nil(t, s.Query("CREATE TABLE ks1.t1 (f_int int, f_text text, f_big bigint, f_small smallint, f_tiny tinyint, primary key (f_int))").Exec())
	return s
}

func TestQueryScan(t *testing.T) {
	s := newScanQuerySession(t)
	assert.Nil(t, s.Query("INSERT INTO ks1.t1 (f_int, f_text) VALUES (1, 'a')").Exec())

	var i int32
	var txt string

	// Success
	assert.Nil(t, s.Query("SELECT f_int, f_text FROM ks1.t1 WHERE f_int = 1").Scan(&i, &txt))
	assert.Equal(t, int32(1), i)
	assert.Equal(t, "a", txt)

	// No rows
	err := s.Query("SELECT f_int, f_text FROM ks1.t1 WHERE f_int = 2").Scan(&i, &txt)
	assert.ErrorIs(t, err, gocql.ErrNotFound)

	// Query error (parse error / missing table)
	assert.NotNil(t, s.Query("SELECT f_int FROM ks1.nosuchtable").Scan(&i))
	assert.NotNil(t, s.Query("THIS IS NOT CQL").Scan(&i))

	// Wrong number of destinations
	err = s.Query("SELECT f_int, f_text FROM ks1.t1").Scan(&i)
	assert.ErrorContains(t, err, "not enough columns to scan into")

	// Type mismatch
	err = s.Query("SELECT f_int, f_text FROM ks1.t1").Scan(&txt, &txt)
	assert.ErrorContains(t, err, "cannot scan column 0")
}

func TestQueryScanCAS(t *testing.T) {
	s := newScanQuerySession(t)

	// Applied: only [applied] column is returned
	applied, err := s.Query("INSERT INTO ks1.t1 (f_int, f_text) VALUES (1, 'a') IF NOT EXISTS").ScanCAS()
	assert.Nil(t, err)
	assert.True(t, applied)

	// Not applied: the result has the existing row columns plus [applied].
	// KNOWN ISSUE: addAppliedToRetrievedData appends [applied] LAST, while ScanCAS (like real gocql)
	// expects it FIRST, so scanning the existing row currently fails. This documents the current behavior;
	// update it when the column order is fixed.
	var i int32
	var txt string
	var big int64
	var small int16
	var tiny int8
	applied, err = s.Query("INSERT INTO ks1.t1 (f_int, f_text) VALUES (1, 'b') IF NOT EXISTS").ScanCAS(&i, &txt, &big, &small, &tiny)
	assert.False(t, applied)
	assert.ErrorContains(t, err, "cannot scan column 0")

	// Not applied, but existing row columns are not requested: scan fails
	applied, err = s.Query("INSERT INTO ks1.t1 (f_int, f_text) VALUES (1, 'b') IF NOT EXISTS").ScanCAS()
	assert.False(t, applied)
	assert.ErrorContains(t, err, "not enough columns to scan into")

	// Not applied, type mismatch
	applied, err = s.Query("INSERT INTO ks1.t1 (f_int, f_text) VALUES (1, 'b') IF NOT EXISTS").ScanCAS(&txt, &txt, &txt, &txt, &txt)
	assert.False(t, applied)
	assert.NotNil(t, err)

	// Query error
	applied, err = s.Query("INSERT INTO ks1.nosuchtable (f_int) VALUES (1) IF NOT EXISTS").ScanCAS()
	assert.False(t, applied)
	assert.NotNil(t, err)

	// No rows returned at all (plain SELECT with no match)
	applied, err = s.Query("SELECT f_int FROM ks1.t1 WHERE f_int = 99").ScanCAS()
	assert.False(t, applied)
	assert.ErrorIs(t, err, gocql.ErrNotFound)
}

func TestQueryMapScanCAS(t *testing.T) {
	s := newScanQuerySession(t)

	// Applied: only [applied] is returned, and it is removed from the map
	dest := map[string]any{"stale": 1}
	applied, err := s.Query("INSERT INTO ks1.t1 (f_int, f_text) VALUES (1, 'a') IF NOT EXISTS").MapScanCAS(dest)
	assert.Nil(t, err)
	assert.True(t, applied)
	assert.Empty(t, dest, "map must be cleared and [applied] removed")

	// Not applied: existing row columns are returned with their client types, [applied] is removed
	assert.Nil(t, s.Query("INSERT INTO ks1.t1 (f_int, f_text, f_big, f_small, f_tiny) VALUES (2, 'a', 3, 4, 5)").Exec())
	dest = map[string]any{}
	applied, err = s.Query("INSERT INTO ks1.t1 (f_int, f_text) VALUES (2, 'b') IF NOT EXISTS").MapScanCAS(dest)
	assert.Nil(t, err)
	assert.False(t, applied)
	assert.Equal(t, map[string]any{"f_int": int32(2), "f_text": "a", "f_big": int64(3), "f_small": int16(4), "f_tiny": int8(5)}, dest)

	// UPDATE with a condition
	dest = map[string]any{}
	applied, err = s.Query("UPDATE ks1.t1 SET f_text = 'c' WHERE f_int = 1 IF f_text = 'a'").MapScanCAS(dest)
	assert.Nil(t, err)
	assert.True(t, applied)
	dest = map[string]any{}
	applied, err = s.Query("UPDATE ks1.t1 SET f_text = 'd' WHERE f_int = 1 IF f_text = 'zzz'").MapScanCAS(dest)
	assert.Nil(t, err)
	// KNOWN QUIRK (same as in query_test.go): a failed IF condition on UPDATE still reports applied=true
	// and returns no existing row, but the row is NOT modified.
	assert.True(t, applied)
	assert.Empty(t, dest)
	row := map[string]any{}
	assert.Nil(t, s.Query("SELECT f_text FROM ks1.t1 WHERE f_int = 1").MapScan(row))
	assert.Equal(t, "c", row["f_text"])

	// Query error
	applied, err = s.Query("INSERT INTO ks1.nosuchtable (f_int) VALUES (1) IF NOT EXISTS").MapScanCAS(map[string]any{})
	assert.False(t, applied)
	assert.NotNil(t, err)
	applied, err = s.Query("THIS IS NOT CQL").MapScanCAS(map[string]any{})
	assert.False(t, applied)
	assert.NotNil(t, err)

	// No rows
	applied, err = s.Query("SELECT f_int FROM ks1.t1 WHERE f_int = 99").MapScanCAS(map[string]any{})
	assert.False(t, applied)
	assert.ErrorIs(t, err, gocql.ErrNotFound)

	// Rows exist but there is no [applied] column
	applied, err = s.Query("SELECT f_int FROM ks1.t1").MapScanCAS(map[string]any{})
	assert.False(t, applied)
	assert.ErrorContains(t, err, "cannot read bool [applied]")
}
