package gocqlmem

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestParseUsingClause(t *testing.T) {
	var rest string
	var err error

	rest, err = parseUsingClause(`WHERE a=1`, false)
	assert.Nil(t, err)
	assert.Equal(t, "WHERE a=1", rest)

	rest, err = parseUsingClause(`USING TTL 100 SET a=1`, false)
	assert.Nil(t, err)
	assert.Equal(t, "SET a=1", rest)

	rest, err = parseUsingClause(`using timestamp 5 and ttl 7 WHERE`, false)
	assert.Nil(t, err)
	assert.Equal(t, "WHERE", rest)

	_, err = parseUsingClause(`USING TTL ? SET`, false)
	assert.Contains(t, err.Error(), "bind markers are not supported")
	rest, err = parseUsingClause(`USING TTL ?`, true)
	assert.Nil(t, err)
	assert.Equal(t, "", rest)

	_, err = parseUsingClause(`USING SOMETHING 1`, true)
	assert.Contains(t, err.Error(), "expected TTL or TIMESTAMP")
	_, err = parseUsingClause(`USING TTL 1 AND`, true)
	assert.Contains(t, err.Error(), "expected TTL or TIMESTAMP")
}

func TestUsingInInsertUpdateDelete(t *testing.T) {
	cmds, err := ParseCommands(`INSERT INTO ks1.t1 (a,b) VALUES (1,'x') USING TTL 100 AND TIMESTAMP 5`, nil)
	assert.Nil(t, err)
	assert.False(t, cmds[0].(*CommandInsert).IfNotExists)

	cmds, err = ParseCommands(`INSERT INTO ks1.t1 (a,b) VALUES (1,'x') IF NOT EXISTS USING TTL 100`, nil)
	assert.Nil(t, err)
	assert.True(t, cmds[0].(*CommandInsert).IfNotExists)

	cmds, err = ParseCommands(`INSERT INTO ks1.t1 (a,b) VALUES (?,?) USING TTL ?`, []any{1, "x", 100})
	assert.Nil(t, err)
	assert.Equal(t, "x", cmds[0].(*CommandInsert).ColumnValues[1])

	cmds, err = ParseCommands(`UPDATE ks1.t1 USING TTL 10 SET b='y' WHERE a=1`, nil)
	assert.Nil(t, err)
	assert.Equal(t, "t1", cmds[0].(*CommandUpdate).TableName)
	assert.Equal(t, 1, len(cmds[0].(*CommandUpdate).ColumnSetExpressions))

	cmds, err = ParseCommands(`DELETE b FROM ks1.t1 USING TIMESTAMP 5 WHERE a=1`, nil)
	assert.Nil(t, err)
	assert.Equal(t, []string{"b"}, cmds[0].(*CommandDelete).ColumnsToDelete)

	// A bind marker in USING would shift the numbering of the other params of UPDATE and DELETE
	_, err = ParseCommands(`UPDATE ks1.t1 USING TTL ? SET b=? WHERE a=?`, []any{10, "y", 1})
	assert.Contains(t, err.Error(), "bind markers are not supported")
	_, err = ParseCommands(`DELETE FROM ks1.t1 USING TIMESTAMP ? WHERE a=?`, []any{10, 1})
	assert.Contains(t, err.Error(), "bind markers are not supported")

	_, err = ParseCommands(`INSERT INTO ks1.t1 (a,b) VALUES (1,'x') USING NOTHING 1`, nil)
	assert.Contains(t, err.Error(), "expected TTL or TIMESTAMP")
}

func TestUsingExecution(t *testing.T) {
	s := newBatchTestSession(t)
	// TTL and TIMESTAMP are accepted, rows are written normally (and never expire)
	assert.Nil(t, s.Query(`INSERT INTO ks1.t1 (a,b) VALUES (2,'two') USING TTL 100 AND TIMESTAMP 5`).Exec())
	assert.Nil(t, s.Query(`UPDATE ks1.t1 USING TTL 100 SET b='uno' WHERE a=1`).Exec())
	assert.Equal(t, map[int32]string{1: "uno", 2: "two"}, readBatchTestTable(t, s))
	assert.Nil(t, s.Query(`DELETE FROM ks1.t1 USING TIMESTAMP 10 WHERE a=2`).Exec())
	assert.Equal(t, map[int32]string{1: "uno"}, readBatchTestTable(t, s))

	// And in a batch
	assert.Nil(t, s.Query(`BEGIN BATCH USING TIMESTAMP 100
		INSERT INTO ks1.t1 (a,b) VALUES (3,'three') USING TTL 5;
		UPDATE ks1.t1 USING TTL 5 SET b='eins' WHERE a=1
	APPLY BATCH`).Exec())
	assert.Equal(t, map[int32]string{1: "eins", 3: "three"}, readBatchTestTable(t, s))
}
