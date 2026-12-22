package gocqlmem

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/capillariesio/gocqlmem/gocqlshims"
)

// CommandBatch is BEGIN [UNLOGGED|COUNTER] BATCH [USING TIMESTAMP n] <INSERT|UPDATE|DELETE>; ... APPLY BATCH.
//
// The batch is atomic: if any statement fails (or any conditional statement is not applied), the data
// modified by earlier statements of the batch is rolled back. Statements are executed in the order they
// appear in the batch, so later statements see the effect of earlier ones (unlike real Cassandra, where
// all statements are applied with the same timestamp and conditions are evaluated against the pre-batch state).
type CommandBatch struct {
	BatchType gocql.BatchType

	// Statements are INSERT, UPDATE or DELETE commands only
	Statements []Command

	// StatementParams[i] are the prepared query params ("?") of Statements[i]
	StatementParams [][]any
}

func (c *CommandBatch) GetCtxKeyspace() string {
	// A batch can span multiple keyspaces, so it has no keyspace of its own
	return ""
}

// SetCtxKeyspace sets the keyspace of the batch statements that do not have one
func (c *CommandBatch) SetCtxKeyspace(keyspace string) {
	for _, stmt := range c.Statements {
		if stmt.GetCtxKeyspace() == "" {
			stmt.SetCtxKeyspace(keyspace)
		}
	}
}

var reApplyBatch = regexp.MustCompile(`^(?i)APPLY\s+BATCH\b`)

func isWordByte(b byte) bool {
	return b == '_' || (b >= '0' && b <= '9') || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

// Counts "?" that are not inside string literals or quoted identifiers
func countBindMarkers(s string) int {
	count := 0
	var quote rune
	for _, r := range s {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			}
		case r == '\'' || r == '"':
			quote = r
		case r == '?':
			count++
		default:
			// Do nothing
		}
	}
	return count
}

// Finds "APPLY BATCH" that is not inside a string literal. Returns the index where it starts and
// the index where it ends, or (-1, -1) if there is none.
func findApplyBatch(s string) (int, int) {
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"':
			quote = c
		case (c == 'a' || c == 'A') && (i == 0 || !isWordByte(s[i-1])):
			if loc := reApplyBatch.FindStringIndex(s[i:]); loc != nil {
				return i, i + loc[1]
			}
		default:
			// Do nothng
		}
	}
	return -1, -1
}

// Splits s by semicolons that are not inside string literals or quoted identifiers
func splitStatements(s string) []string {
	var parts []string
	var quote byte
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"':
			quote = c
		case c == ';':
			parts = append(parts, s[start:i])
			start = i + 1
		default:
			// Do nothing
		}
	}
	return append(parts, s[start:])
}

func parseBatchStatement(text string, preparedQueryParams []any) (Command, error) {
	l, _ := getKeyword(text, `(?i)(INSERT\s+INTO|UPDATE|DELETE)\b`, false)
	if l == nil {
		return nil, fmt.Errorf("only INSERT, UPDATE and DELETE are allowed in a batch: %s", text)
	}

	var cmd Command
	var rest string
	var err error
	switch l.V {
	case "INSERT INTO":
		cmd, rest, err = parseInsert(text, preparedQueryParams)
	case "UPDATE":
		cmd, rest, err = parseUpdate(text, preparedQueryParams)
	default:
		cmd, rest, err = parseDelete(text, preparedQueryParams)
	}
	if err != nil {
		return nil, fmt.Errorf("cannot parse %s: %s", l.V, err.Error())
	}
	if rest = skipBlank(rest); rest != "" {
		return nil, fmt.Errorf("unexpected text after %s: %s", l.V, rest)
	}
	return cmd, nil
}

func parseBatch(s string, preparedQueryParams []any) (*CommandBatch, string, error) {
	var l *Lexem
	l, s = getKeyword(s, `(?i)BEGIN\b`, true)
	if l == nil {
		return nil, s, fmt.Errorf("expected BEGIN: %s", s)
	}
	cmd := CommandBatch{BatchType: gocql.LoggedBatch}

	l, s = getKeyword(s, `(?i)(UNLOGGED|COUNTER)\b`, true)
	if l != nil {
		if strings.ToUpper(l.V) == "UNLOGGED" {
			cmd.BatchType = gocql.UnloggedBatch
		} else {
			cmd.BatchType = gocql.CounterBatch
		}
	}

	l, s = getKeyword(s, `(?i)BATCH\b`, true)
	if l == nil {
		return nil, s, fmt.Errorf("expected BATCH: %s", s)
	}

	// USING TIMESTAMP is accepted but not used. A "?" in it consumes the first prepared param.
	paramOffset := 0
	l, s = getKeyword(s, `(?i)USING\s+TIMESTAMP\s+(\?|\d+)`, true)
	if l != nil && strings.HasSuffix(l.V, "?") {
		if len(preparedQueryParams) == 0 {
			return nil, s, errors.New("not enough prepared params supplied: 0")
		}
		paramOffset = 1
	}

	bodyEnd, applyEnd := findApplyBatch(s)
	if bodyEnd < 0 {
		return nil, s, fmt.Errorf("expected APPLY BATCH: %s", s)
	}
	body, rest := s[:bodyEnd], s[applyEnd:]

	for _, text := range splitStatements(body) {
		text = strings.TrimSpace(text)
		if text == "" {
			continue
		}
		// Prepared params are positional across the whole batch, give every statement its own share
		markerCount := countBindMarkers(text)
		if paramOffset+markerCount > len(preparedQueryParams) {
			return nil, rest, fmt.Errorf("not enough prepared params supplied: %d", len(preparedQueryParams))
		}
		stmtParams := preparedQueryParams[paramOffset : paramOffset+markerCount]
		paramOffset += markerCount

		stmt, err := parseBatchStatement(text, stmtParams)
		if err != nil {
			return nil, rest, fmt.Errorf("batch statement %d: %s", len(cmd.Statements), err.Error())
		}
		cmd.Statements = append(cmd.Statements, stmt)
		cmd.StatementParams = append(cmd.StatementParams, stmtParams)
	}

	if len(cmd.Statements) == 0 {
		return nil, rest, errors.New("batch must contain at least one statement")
	}
	return &cmd, rest, nil
}

// Table snapshot, used to roll back a failed batch

type tableSnapshot struct {
	columnValues [][]any
	columnTokens [][]int64
}

func (t *tableStore) snapshot() *tableSnapshot {
	t.lock.RLock()
	defer t.lock.RUnlock()

	snap := &tableSnapshot{
		columnValues: make([][]any, len(t.columnValues)),
		columnTokens: make([][]int64, len(t.columnTokens)),
	}
	for i := range t.columnValues {
		snap.columnValues[i] = slices.Clone(t.columnValues[i])
	}
	for i := range t.columnTokens {
		snap.columnTokens[i] = slices.Clone(t.columnTokens[i])
	}
	return snap
}

func (t *tableStore) restore(snap *tableSnapshot) {
	t.lock.Lock()
	defer t.lock.Unlock()

	if len(snap.columnValues) != len(t.columnValues) {
		// The table structure has been altered since the snapshot, the snapshot is not applicable
		return
	}
	t.columnValues = snap.columnValues
	t.columnTokens = snap.columnTokens
}

// Batch execution

type batchResult struct {
	hasConditions bool // At least one statement has IF/IF EXISTS/IF NOT EXISTS
	isApplied     bool // Meaningful only if hasConditions
	keyspace      string
	table         string
}

func (s *gocqlmemSession) lookupTable(ksName string, tableName string) (*tableStore, error) {
	s.lock.RLock()
	ks, ksExists := s.keyspaceMap[ksName]
	s.lock.RUnlock()
	if !ksExists {
		return nil, fmt.Errorf("keyspace %s does not exist", ksName)
	}

	ks.Lock.RLock()
	t, tableExists := ks.TableMap[tableName]
	ks.Lock.RUnlock()
	if !tableExists {
		return nil, fmt.Errorf("table %s was not found in the keyspace %s", tableName, ksName)
	}
	return t, nil
}

// Returns keyspace, table and the flag saying the statement is conditional (LWT)
func batchStatementInfo(batchType gocql.BatchType, stmt Command) (string, string, bool, error) {
	if _, isUpdate := stmt.(*CommandUpdate); batchType == gocql.CounterBatch && !isUpdate {
		return "", "", false, errors.New("only UPDATE is allowed in a counter batch")
	}
	switch typedStmt := stmt.(type) {
	case *CommandInsert:
		return typedStmt.GetCtxKeyspace(), typedStmt.TableName, typedStmt.IfNotExists, nil
	case *CommandUpdate:
		return typedStmt.GetCtxKeyspace(), typedStmt.TableName, typedStmt.IfExists || typedStmt.IfExpAst != nil, nil
	case *CommandDelete:
		return typedStmt.GetCtxKeyspace(), typedStmt.TableName, typedStmt.IfExists, nil
	default:
		return "", "", false, fmt.Errorf("only INSERT, UPDATE and DELETE are allowed in a batch, got %T", stmt)
	}
}

func (s *gocqlmemSession) execBatchStatement(stmt Command, params []any) (bool, error) {
	switch typedStmt := stmt.(type) {
	case *CommandInsert:
		isApplied, _, _, err := s.execInsert(typedStmt)
		return isApplied, err
	case *CommandUpdate:
		isApplied, _, _, err := s.execUpdate(typedStmt, params)
		return isApplied, err
	case *CommandDelete:
		return s.execDelete(typedStmt, params)
	default:
		return false, fmt.Errorf("only INSERT, UPDATE and DELETE are allowed in a batch, got %T", stmt)
	}
}

func (s *gocqlmemSession) execBatch(cmd *CommandBatch) (*batchResult, error) {
	if len(cmd.Statements) == 0 {
		return nil, errors.New("batch must contain at least one statement")
	}
	if len(cmd.StatementParams) != len(cmd.Statements) {
		return nil, fmt.Errorf("batch has %d statements, but %d sets of params", len(cmd.Statements), len(cmd.StatementParams))
	}

	// Batches are serialized, so that a rollback of one batch never discards the changes made by another one
	s.batchLock.Lock()
	defer s.batchLock.Unlock()

	result := &batchResult{isApplied: true}
	isConditional := make([]bool, len(cmd.Statements))
	tables := map[string]*tableStore{}
	snapshots := map[string]*tableSnapshot{}

	// Validate everything before modifying anything, take snapshots of all affected tables
	for i, stmt := range cmd.Statements {
		ksName, tableName, isCond, err := batchStatementInfo(cmd.BatchType, stmt)
		if err != nil {
			return nil, fmt.Errorf("batch statement %d: %s", i, err.Error())
		}
		isConditional[i] = isCond

		key := ksName + "." + tableName
		if _, ok := tables[key]; !ok {
			t, err := s.lookupTable(ksName, tableName)
			if err != nil {
				return nil, fmt.Errorf("batch statement %d: %s", i, err.Error())
			}
			tables[key] = t
			snapshots[key] = t.snapshot()
		}

		if isCond && !result.hasConditions {
			result.hasConditions = true
			result.keyspace = ksName
			result.table = tableName
		}
	}

	rollback := func() {
		for key, t := range tables {
			t.restore(snapshots[key])
		}
	}

	for i, stmt := range cmd.Statements {
		isApplied, err := s.execBatchStatement(stmt, cmd.StatementParams[i])
		if err != nil {
			rollback()
			return nil, fmt.Errorf("batch statement %d failed, batch was rolled back: %s", i, err.Error())
		}
		if isConditional[i] && !isApplied {
			rollback()
			result.isApplied = false
			return result, nil
		}
	}
	return result, nil
}

func (s *gocqlmemSession) runBatch(cmd *CommandBatch) *gocqlmemIter {
	result, err := s.execBatch(cmd)
	if err != nil {
		return newGocqlmemIterWithError(err)
	}
	if !result.hasConditions {
		return newGocqlmemIterWithError(nil)
	}
	return newGocqlmemIterWithData(result.keyspace, result.table,
		[]gocql.ColumnInfo{
			{
				Keyspace: result.keyspace,
				Table:    result.table,
				Name:     "[applied]",
				TypeInfo: newScalarType(gocql.TypeBoolean),
			}},
		[][]any{{result.isApplied}})
}

// gocqlshims.Batch implementation

type batchEntry struct {
	stmt   string
	values []any
}

type gocqlmemBatch struct {
	session     *gocqlmemSession
	batchType   gocql.BatchType
	entries     []batchEntry
	consistency gocql.Consistency
}

func (b *gocqlmemBatch) Query(stmt string, args ...any) gocqlshims.Batch {
	b.entries = append(b.entries, batchEntry{stmt: stmt, values: args})
	return b
}

func (b *gocqlmemBatch) Size() int {
	return len(b.entries)
}

func (b *gocqlmemBatch) Consistency(c gocql.Consistency) gocqlshims.Batch {
	b.consistency = c
	return b
}

func (b *gocqlmemBatch) Exec() error {
	return b.ExecContext(context.Background())
}

func (b *gocqlmemBatch) ExecContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(b.entries) == 0 {
		return errors.New("no queries in the batch")
	}

	cmd := &CommandBatch{BatchType: b.batchType}
	for i, entry := range b.entries {
		cmds, err := ParseCommands(entry.stmt, entry.values)
		if err != nil {
			return fmt.Errorf("batch statement %d: %s", i, err.Error())
		}
		if len(cmds) != 1 {
			return fmt.Errorf("batch statement %d: exactly one CQL cmd expected, got: %s", i, entry.stmt)
		}
		cmd.Statements = append(cmd.Statements, cmds[0])
		cmd.StatementParams = append(cmd.StatementParams, entry.values)
	}
	return b.session.runBatch(cmd).Close()
}
