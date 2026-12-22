package gocqlmem

import (
	"testing"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
)

func TestParseAlterKeyspace(t *testing.T) {
	cmds, err := ParseCommands(`ALTER KEYSPACE IF EXISTS ks1 WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': 3}`, nil)
	assert.Nil(t, err)
	cmd, ok := cmds[0].(*CommandAlterKeyspace)
	assert.True(t, ok)
	assert.True(t, cmd.IfExists)
	assert.Equal(t, "ks1", cmd.KeyspaceName)
	assert.Equal(t, "ks1", cmd.GetCtxKeyspace())
	cmd.SetCtxKeyspace("other") // no-op
	assert.Equal(t, "ks1", cmd.GetCtxKeyspace())
	assert.Equal(t, 2, len(cmd.WithReplication))
	assert.Equal(t, "replication_factor", cmd.WithReplication[1].K)
	assert.Equal(t, "3", cmd.WithReplication[1].V.V)

	// "=" is optional, like in this library's CREATE KEYSPACE
	cmds, err = ParseCommands(`alter keyspace ks1 with replication {'class': 'SimpleStrategy'}`, nil)
	assert.Nil(t, err)
	assert.False(t, cmds[0].(*CommandAlterKeyspace).IfExists)

	_, err = ParseCommands(`ALTER KEYSPACE`, nil)
	assert.Contains(t, err.Error(), "expected keyspace name")
	_, err = ParseCommands(`ALTER KEYSPACE ks1`, nil)
	assert.Contains(t, err.Error(), "expected WITH REPLICATION")
	_, err = ParseCommands(`ALTER KEYSPACE ks1 WITH REPLICATION = 5`, nil)
	assert.Contains(t, err.Error(), "cannot parse with replication")
}

func TestCreateKeyspaceWithEqualSign(t *testing.T) {
	cmds, err := ParseCommands(`CREATE KEYSPACE ks1 WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': 1}`, nil)
	assert.Nil(t, err)
	assert.Equal(t, 2, len(cmds[0].(*CommandCreateKeyspace).WithReplication))
}

func TestParseAlterTableAdd(t *testing.T) {
	cmds, err := ParseCommands(`ALTER TABLE ks1.t1 ADD c int`, nil)
	assert.Nil(t, err)
	cmd, ok := cmds[0].(*CommandAlterTable)
	assert.True(t, ok)
	assert.Equal(t, "ks1", cmd.GetCtxKeyspace())
	assert.Equal(t, "t1", cmd.TableName)
	assert.False(t, cmd.IfExists)
	assert.False(t, cmd.IfColumnNotExist)
	assert.Equal(t, 1, len(cmd.AddColumns))
	assert.Equal(t, "c", cmd.AddColumns[0].Name)
	assert.Equal(t, gocql.TypeInt, cmd.AddColumns[0].ColumnType)

	cmds, err = ParseCommands(`USE ks1; ALTER TABLE IF EXISTS t1 ADD IF NOT EXISTS (c int, d text, e boolean);`, nil)
	assert.Nil(t, err)
	cmd, ok = cmds[1].(*CommandAlterTable)
	assert.True(t, ok)
	assert.Equal(t, "ks1", cmd.GetCtxKeyspace())
	assert.True(t, cmd.IfExists)
	assert.True(t, cmd.IfColumnNotExist)
	assert.Equal(t, 3, len(cmd.AddColumns))
	assert.Equal(t, gocql.TypeText, cmd.AddColumns[1].ColumnType)
	assert.Equal(t, gocql.TypeBoolean, cmd.AddColumns[2].ColumnType)

	cmds, err = ParseCommands(`ALTER TABLE ks1.t1 ADD c int, d bigint`, nil)
	assert.Nil(t, err)
	assert.Equal(t, 2, len(cmds[0].(*CommandAlterTable).AddColumns))
}

func TestParseAlterTableDrop(t *testing.T) {
	cmds, err := ParseCommands(`ALTER TABLE ks1.t1 DROP c`, nil)
	assert.Nil(t, err)
	cmd, ok := cmds[0].(*CommandAlterTable)
	assert.True(t, ok)
	assert.Equal(t, []string{"c"}, cmd.DropColumns)
	assert.False(t, cmd.IfColumnExists)

	cmds, err = ParseCommands(`ALTER TABLE ks1.t1 DROP IF EXISTS (c, d)`, nil)
	assert.Nil(t, err)
	cmd, ok = cmds[0].(*CommandAlterTable)
	assert.True(t, ok)
	assert.Equal(t, []string{"c", "d"}, cmd.DropColumns)
	assert.True(t, cmd.IfColumnExists)

	cmds, err = ParseCommands(`ALTER TABLE ks1.t1 DROP c, d`, nil)
	assert.Nil(t, err)
	assert.Equal(t, []string{"c", "d"}, cmds[0].(*CommandAlterTable).DropColumns)
}

func TestParseAlterTableErrors(t *testing.T) {
	var err error
	_, err = ParseCommands(`ALTER TABLE`, nil)
	assert.Contains(t, err.Error(), "expected table name")
	_, err = ParseCommands(`ALTER TABLE ks1.t1`, nil)
	assert.Contains(t, err.Error(), "expected ADD or DROP")
	_, err = ParseCommands(`ALTER TABLE ks1.t1 WITH comment = 'x'`, nil)
	assert.Contains(t, err.Error(), "expected ADD or DROP")
	_, err = ParseCommands(`ALTER TABLE ks1.t1 ADD`, nil)
	assert.Contains(t, err.Error(), "cannot parse column def")
	_, err = ParseCommands(`ALTER TABLE ks1.t1 ADD c nosuchtype`, nil)
	assert.Contains(t, err.Error(), "cannot parse column def")
	_, err = ParseCommands(`ALTER TABLE ks1.t1 ADD c int PRIMARY KEY`, nil)
	assert.Contains(t, err.Error(), "cannot add a primary key column c")
	_, err = ParseCommands(`ALTER TABLE ks1.t1 ADD (c int`, nil)
	assert.Contains(t, err.Error(), "expected )")
	_, err = ParseCommands(`ALTER TABLE ks1.t1 DROP`, nil)
	assert.Contains(t, err.Error(), "expected column name")
	_, err = ParseCommands(`ALTER TABLE ks1.t1 DROP (c`, nil)
	assert.Contains(t, err.Error(), "expected )")
	_, err = ParseCommands(`ALTER TABLE t1 ADD c int`, nil)
	assert.Contains(t, err.Error(), "cannot detect keyspace")
}

func TestAlterTableAddColumn(t *testing.T) {
	s := newBatchTestSession(t)
	assert.Nil(t, s.Query("ALTER TABLE ks1.t1 ADD c int").Exec())

	// Existing rows have NULL in the new column, new column is usable
	rows, err := s.Query("SELECT a, b, c FROM ks1.t1").Iter().SliceMap()
	assert.Nil(t, err)
	assert.Equal(t, 1, len(rows))
	assert.Nil(t, rows[0]["c"])

	assert.Nil(t, s.Query("INSERT INTO ks1.t1 (a,b,c) VALUES (2,'two',22)").Exec())
	assert.Nil(t, s.Query("UPDATE ks1.t1 SET c = 11 WHERE a = 1").Exec())
	rows, err = s.Query("SELECT a, c FROM ks1.t1").Iter().SliceMap()
	assert.Nil(t, err)
	assert.Equal(t, 2, len(rows))
	assert.Equal(t, int32(11), rows[0]["c"])
	assert.Equal(t, int32(22), rows[1]["c"])

	// SELECT * sees the new column, last
	iter := s.Query("SELECT * FROM ks1.t1").Iter()
	names := []string{}
	for _, colInfo := range iter.Columns() {
		names = append(names, colInfo.Name)
	}
	assert.Equal(t, []string{"a", "b", "c"}, names)

	// Multiple columns at once
	assert.Nil(t, s.Query("ALTER TABLE ks1.t1 ADD (d text, e boolean)").Exec())
	assert.Nil(t, s.Query("INSERT INTO ks1.t1 (a,b,c,d,e) VALUES (3,'three',33,'d',TRUE)").Exec())
	rows, err = s.Query("SELECT d, e FROM ks1.t1 WHERE a = 3").Iter().SliceMap()
	assert.Nil(t, err)
	assert.Equal(t, 1, len(rows))
	assert.Equal(t, "d", rows[0]["d"])
	assert.Equal(t, true, rows[0]["e"])
}

func TestAlterTableAddColumnErrors(t *testing.T) {
	s := newBatchTestSession(t)

	err := s.Query("ALTER TABLE ks1.t1 ADD b int").Exec()
	assert.Contains(t, err.Error(), "cannot add column b, it already exists")
	// IF NOT EXISTS skips the existing column
	assert.Nil(t, s.Query("ALTER TABLE ks1.t1 ADD IF NOT EXISTS b int").Exec())
	assert.Nil(t, s.Query("ALTER TABLE ks1.t1 ADD IF NOT EXISTS (b int, c int)").Exec())

	// Nothing is added when one of the columns is wrong
	err = s.Query("ALTER TABLE ks1.t1 ADD (x int, x text)").Exec()
	assert.Contains(t, err.Error(), "cannot add column x, it already exists")
	err = s.Query("ALTER TABLE ks1.t1 ADD (y int, z counter)").Exec()
	assert.Contains(t, err.Error(), "cannot add counter column z")
	iter := s.Query("SELECT * FROM ks1.t1").Iter()
	names := []string{}
	for _, colInfo := range iter.Columns() {
		names = append(names, colInfo.Name)
	}
	assert.Equal(t, []string{"a", "b", "c"}, names)

	err = s.Query("ALTER TABLE ks1.nosuchtable ADD y int").Exec()
	assert.Contains(t, err.Error(), "cannot alter table nosuchtable")
	assert.Nil(t, s.Query("ALTER TABLE IF EXISTS ks1.nosuchtable ADD y int").Exec())

	err = s.Query("ALTER TABLE nosuchks.t1 ADD y int").Exec()
	assert.Contains(t, err.Error(), "keyspace nosuchks does not exist")
	assert.Nil(t, s.Query("ALTER TABLE IF EXISTS nosuchks.t1 ADD y int").Exec())
}

func TestAlterTableDropColumn(t *testing.T) {
	s := NewGocqlmemSession()
	assert.Nil(t, s.Query("CREATE KEYSPACE ks1").Exec())
	assert.Nil(t, s.Query("CREATE TABLE ks1.t1 (a int, b text, c int, d text, primary key (a))").Exec())
	assert.Nil(t, s.Query("INSERT INTO ks1.t1 (a,b,c,d) VALUES (1,'b1',11,'d1')").Exec())
	assert.Nil(t, s.Query("INSERT INTO ks1.t1 (a,b,c,d) VALUES (2,'b2',22,'d2')").Exec())

	assert.Nil(t, s.Query("ALTER TABLE ks1.t1 DROP b").Exec())
	iter := s.Query("SELECT * FROM ks1.t1").Iter()
	names := []string{}
	for _, colInfo := range iter.Columns() {
		names = append(names, colInfo.Name)
	}
	assert.Equal(t, []string{"a", "c", "d"}, names)

	// The data of the remaining columns stays on the right rows
	rows, err := s.Query("SELECT a, c, d FROM ks1.t1").Iter().SliceMap()
	assert.Nil(t, err)
	assert.Equal(t, 2, len(rows))
	assert.Equal(t, int32(11), rows[0]["c"])
	assert.Equal(t, "d1", rows[0]["d"])
	assert.Equal(t, int32(22), rows[1]["c"])
	assert.Equal(t, "d2", rows[1]["d"])

	// Drop several, including a missing one with IF EXISTS
	assert.Nil(t, s.Query("ALTER TABLE ks1.t1 DROP IF EXISTS (c, b, d)").Exec())
	rows, err = s.Query("SELECT * FROM ks1.t1").Iter().SliceMap()
	assert.Nil(t, err)
	assert.Equal(t, 2, len(rows))
	assert.Equal(t, 1, len(rows[0]))

	// The column can be added back, with NULLs
	assert.Nil(t, s.Query("ALTER TABLE ks1.t1 ADD b text").Exec())
	assert.Nil(t, s.Query("INSERT INTO ks1.t1 (a,b) VALUES (3,'b3')").Exec())
	rows, err = s.Query("SELECT a, b FROM ks1.t1").Iter().SliceMap()
	assert.Nil(t, err)
	assert.Equal(t, 3, len(rows))
	assert.Nil(t, rows[0]["b"])
	assert.Equal(t, "b3", rows[2]["b"])
}

func TestAlterTableDropColumnErrors(t *testing.T) {
	s := NewGocqlmemSession()
	assert.Nil(t, s.Query("CREATE KEYSPACE ks1").Exec())
	assert.Nil(t, s.Query("CREATE TABLE ks1.t1 (a int, b int, c text, primary key (a, b))").Exec())
	assert.Nil(t, s.Query("CREATE TABLE ks1.cnt (a int, c counter, primary key (a))").Exec())

	err := s.Query("ALTER TABLE ks1.t1 DROP a").Exec()
	assert.Contains(t, err.Error(), "cannot drop primary key column a")
	err = s.Query("ALTER TABLE ks1.t1 DROP b").Exec()
	assert.Contains(t, err.Error(), "cannot drop primary key column b")
	err = s.Query("ALTER TABLE ks1.t1 DROP nosuchcolumn").Exec()
	assert.Contains(t, err.Error(), "cannot drop column nosuchcolumn, it was not found")
	assert.Nil(t, s.Query("ALTER TABLE ks1.t1 DROP IF EXISTS nosuchcolumn").Exec())
	err = s.Query("ALTER TABLE ks1.cnt DROP c").Exec()
	assert.Contains(t, err.Error(), "cannot drop counter column c")
	err = s.Query("ALTER TABLE ks1.t1 DROP (c, c)").Exec()
	assert.Contains(t, err.Error(), "dropped more than once")

	// A failed drop leaves the table untouched
	err = s.Query("ALTER TABLE ks1.t1 DROP (c, a)").Exec()
	assert.NotNil(t, err)
	assert.Nil(t, s.Query("INSERT INTO ks1.t1 (a,b,c) VALUES (1,1,'c')").Exec())
}

func TestAlterKeyspace(t *testing.T) {
	s := NewGocqlmemSession()
	assert.Nil(t, s.Query("CREATE KEYSPACE ks1 WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': 1}").Exec())
	ks := s.(*gocqlmemSession).keyspaceMap["ks1"]
	assert.Equal(t, 2, len(ks.WithReplication))

	assert.Nil(t, s.Query("ALTER KEYSPACE ks1 WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'dc1': 3, 'dc2': 3, 'dc3': 1}").Exec())
	assert.Equal(t, 4, len(ks.WithReplication))
	assert.Equal(t, "NetworkTopologyStrategy", ks.WithReplication[0].V.V)

	err := s.Query("ALTER KEYSPACE nosuchks WITH REPLICATION = {'class': 'SimpleStrategy'}").Exec()
	assert.Contains(t, err.Error(), "cannot alter keyspace nosuchks")
	assert.Nil(t, s.Query("ALTER KEYSPACE IF EXISTS nosuchks WITH REPLICATION = {'class': 'SimpleStrategy'}").Exec())
}
