package gocqlmem

import (
	"errors"
	"fmt"
	"strings"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

// ALTER KEYSPACE [IF EXISTS] <name> WITH REPLICATION [=] {...}
type CommandAlterKeyspace struct {
	IfExists        bool
	KeyspaceName    string
	WithReplication []*KeyValuePair
}

func (c *CommandAlterKeyspace) GetCtxKeyspace() string {
	return c.KeyspaceName
}
func (c *CommandAlterKeyspace) SetCtxKeyspace(_ string) {
}

// ALTER TABLE [IF EXISTS] <table> ADD [IF NOT EXISTS] <column defs>
// ALTER TABLE [IF EXISTS] <table> DROP [IF EXISTS] <column names>
type CommandAlterTable struct {
	CtxKeyspace string
	TableName   string
	IfExists    bool // Table level: ALTER TABLE IF EXISTS

	AddColumns       []*CreateTableColumnDef
	IfColumnNotExist bool // ADD IF NOT EXISTS

	DropColumns     []string
	IfColumnExists  bool // DROP IF EXISTS
	isDropSpecified bool
}

func (c *CommandAlterTable) GetCtxKeyspace() string {
	return c.CtxKeyspace
}
func (c *CommandAlterTable) SetCtxKeyspace(keyspace string) {
	c.CtxKeyspace = keyspace
}

func parseAlterKeyspace(s string) (*CommandAlterKeyspace, string, error) {
	var l *Lexem
	l, s = getKeyword(s, `(?i)ALTER\s+KEYSPACE\b`, true)
	if l == nil {
		return nil, s, fmt.Errorf("expected ALTER KEYSPACE: %s", s)
	}
	cmd := CommandAlterKeyspace{}
	l, s = getKeyword(s, `(?i)IF\s+EXISTS\b`, true)
	if l != nil {
		cmd.IfExists = true
	}
	l, s = getIdent(s)
	if l == nil {
		return nil, s, fmt.Errorf("expected keyspace name: %s", s)
	}
	cmd.KeyspaceName = l.V

	l, s = getKeyword(s, `(?i)WITH\s+REPLICATION\b`, true)
	if l == nil {
		return nil, s, fmt.Errorf("expected WITH REPLICATION: %s", s)
	}
	_, s = getKeyword(s, `=`, true)
	var err error
	cmd.WithReplication, s, err = getKeyValuePairList(s)
	if err != nil {
		return nil, s, fmt.Errorf("cannot parse with replication: %s", err.Error())
	}
	return &cmd, s, nil
}

func parseAlterTable(s string) (*CommandAlterTable, string, error) {
	var l *Lexem
	var err error
	l, s = getKeyword(s, `(?i)ALTER\s+TABLE\b`, true)
	if l == nil {
		return nil, s, fmt.Errorf("expected ALTER TABLE: %s", s)
	}
	cmd := CommandAlterTable{}
	l, s = getKeyword(s, `(?i)IF\s+EXISTS\b`, true)
	if l != nil {
		cmd.IfExists = true
	}
	l, s = getIdentOrPointedIdent(s)
	if l == nil {
		return nil, s, fmt.Errorf("expected table name ident: %s", s)
	}
	if l.T == LexemPointedIdent {
		ksTable := strings.Split(l.V, ".")
		cmd.CtxKeyspace = ksTable[0]
		cmd.TableName = ksTable[1]
	} else {
		cmd.TableName = l.V
	}

	l, s = getKeyword(s, `(?i)(ADD|DROP)\b`, true)
	if l == nil {
		return nil, s, fmt.Errorf("expected ADD or DROP: %s", s)
	}

	if strings.ToUpper(l.V) == "ADD" {
		l, s = getKeyword(s, `(?i)IF\s+NOT\s+EXISTS\b`, true)
		if l != nil {
			cmd.IfColumnNotExist = true
		}
		// Both "ADD a int, b text" and "ADD (a int, b text)" are valid
		l, s = getKeyword(s, `\(`, true)
		hasParenthesis := l != nil
		for {
			var def *CreateTableColumnDef
			var isPrimaryKey bool
			def, s, isPrimaryKey, err = getColumnDef(s)
			if err != nil {
				return nil, s, fmt.Errorf("cannot parse column def: %s", err.Error())
			}
			if def == nil {
				return nil, s, fmt.Errorf("expected column def: %s", s)
			}
			if isPrimaryKey {
				return nil, s, fmt.Errorf("cannot add a primary key column %s", def.Name)
			}
			cmd.AddColumns = append(cmd.AddColumns, def)
			l, s = getComma(s)
			if l == nil {
				break
			}
		}
		if hasParenthesis {
			l, s = getKeyword(s, `\)`, true)
			if l == nil {
				return nil, s, fmt.Errorf("expected ): %s", s)
			}
		}
		return &cmd, s, nil
	}

	cmd.isDropSpecified = true
	l, s = getKeyword(s, `(?i)IF\s+EXISTS\b`, true)
	if l != nil {
		cmd.IfColumnExists = true
	}
	l, s = getKeyword(s, `\(`, true)
	hasParenthesis := l != nil
	for {
		l, s = getIdent(s)
		if l == nil {
			return nil, s, fmt.Errorf("expected column name: %s", s)
		}
		cmd.DropColumns = append(cmd.DropColumns, l.V)
		l, s = getComma(s)
		if l == nil {
			break
		}
	}
	if hasParenthesis {
		l, s = getKeyword(s, `\)`, true)
		if l == nil {
			return nil, s, fmt.Errorf("expected ): %s", s)
		}
	}
	return &cmd, s, nil
}

// Session level

func (s *gocqlmemSession) alterKeyspace(cmd *CommandAlterKeyspace) error {
	s.lock.RLock()
	ks, ksExists := s.keyspaceMap[cmd.KeyspaceName]
	s.lock.RUnlock()
	if !ksExists {
		if cmd.IfExists {
			return nil
		}
		return fmt.Errorf("cannot alter keyspace %s, it was not found and no IF EXISTS were specified", cmd.KeyspaceName)
	}

	ks.Lock.Lock()
	defer ks.Lock.Unlock()
	ks.WithReplication = cmd.WithReplication
	return nil
}

func (s *gocqlmemSession) alterTable(cmd *CommandAlterTable) error {
	s.lock.RLock()
	ks, ksExists := s.keyspaceMap[cmd.GetCtxKeyspace()]
	s.lock.RUnlock()
	if !ksExists {
		if cmd.IfExists {
			return nil
		}
		return fmt.Errorf("keyspace %s does not exist", cmd.GetCtxKeyspace())
	}

	return ks.alterTable(cmd)
}

// Keyspace level

func (ks *Keyspace) alterTable(cmd *CommandAlterTable) error {
	ks.Lock.RLock()
	defer ks.Lock.RUnlock()

	t, tableExists := ks.TableMap[cmd.TableName]
	if !tableExists {
		if cmd.IfExists {
			return nil
		}
		return fmt.Errorf("cannot alter table %s, it was not found in the keyspace %s", cmd.TableName, cmd.GetCtxKeyspace())
	}
	return t.execAlter(cmd)
}

// Table level

func (t *tableStore) execAlter(cmd *CommandAlterTable) error {
	t.lock.Lock()
	defer t.lock.Unlock()

	// Validate everything first, so a failed ALTER leaves the table untouched
	if cmd.isDropSpecified {
		seen := map[string]bool{}
		for _, name := range cmd.DropColumns {
			colIdx, exists := t.columnDefMap[name]
			if !exists {
				if cmd.IfColumnExists {
					continue
				}
				return fmt.Errorf("cannot drop column %s, it was not found", name)
			}
			if t.columnDefs[colIdx].primaryKey != PrimaryKeyNone {
				return fmt.Errorf("cannot drop primary key column %s", name)
			}
			if t.columnDefs[colIdx].columnType == gocql.TypeCounter {
				return fmt.Errorf("cannot drop counter column %s", name)
			}
			if seen[name] {
				return fmt.Errorf("column %s is dropped more than once", name)
			}
			seen[name] = true
		}
		for name := range seen {
			t.removeColumn(name)
		}
		return nil
	}

	if len(cmd.AddColumns) == 0 {
		return errors.New("no columns to add")
	}
	seen := map[string]bool{}
	columnsToAdd := make([]*CreateTableColumnDef, 0, len(cmd.AddColumns))
	for _, def := range cmd.AddColumns {
		if _, exists := t.columnDefMap[def.Name]; exists || seen[def.Name] {
			if cmd.IfColumnNotExist {
				continue
			}
			return fmt.Errorf("cannot add column %s, it already exists", def.Name)
		}
		if def.ColumnType == gocql.TypeCounter {
			return fmt.Errorf("cannot add counter column %s", def.Name)
		}
		seen[def.Name] = true
		columnsToAdd = append(columnsToAdd, def)
	}
	for _, def := range columnsToAdd {
		t.addColumn(def)
	}
	return nil
}

// The caller holds the table lock

func (t *tableStore) addColumn(def *CreateTableColumnDef) {
	rowCount := len(t.columnValues[0])
	newColIdx := len(t.columnDefs)
	t.columnDefs = append(t.columnDefs, &columnDef{
		name:            def.Name,
		primaryKey:      PrimaryKeyNone,
		columnType:      def.ColumnType,
		clusteringOrder: ClusteringOrderNone,
	})
	t.columnValues = append(t.columnValues, make([]any, rowCount)) // All existing rows get NULL
	t.columnDefMap[def.Name] = newColIdx
	t.origColIdxToStoreColIdx = append(t.origColIdxToStoreColIdx, newColIdx)
}

func (t *tableStore) removeColumn(name string) {
	colIdx := t.columnDefMap[name]
	t.columnDefs = append(t.columnDefs[:colIdx], t.columnDefs[colIdx+1:]...)
	t.columnValues = append(t.columnValues[:colIdx], t.columnValues[colIdx+1:]...)
	delete(t.columnDefMap, name)
	for otherName, otherIdx := range t.columnDefMap {
		if otherIdx > colIdx {
			t.columnDefMap[otherName] = otherIdx - 1
		}
	}

	origToStore := make([]int, 0, len(t.origColIdxToStoreColIdx))
	for _, storeIdx := range t.origColIdxToStoreColIdx {
		if storeIdx == colIdx {
			continue
		}
		if storeIdx > colIdx {
			storeIdx--
		}
		origToStore = append(origToStore, storeIdx)
	}
	t.origColIdxToStoreColIdx = origToStore
}
