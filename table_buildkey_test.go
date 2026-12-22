package gocqlmem

import (
	"slices"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
)

// newKeyTestTable builds a tableStore with a single column "c" holding the given values.
func newKeyTestTable(vals ...any) *tableStore {
	return &tableStore{
		columnDefMap: map[string]int{"c": 0},
		columnValues: [][]any{vals},
	}
}

func orderBy(name string, order ClusteringOrderType) []*OrderByField {
	return []*OrderByField{{FieldName: name, ClusteringOrder: order, CaseSensitivity: ClusteringOrderCaseSensitive}}
}

// sortedRows returns row indexes ordered by their built key.
func sortedRows(t *testing.T, tbl *tableStore, fields []*OrderByField) []int {
	rows := make([]int, len(tbl.columnValues[0]))
	keys := make([]string, len(rows))
	for i := range rows {
		rows[i] = i
		k, err := tbl.buildKey(fields, i)
		assert.Nil(t, err)
		keys[i] = k
	}
	slices.SortFunc(rows, func(a, b int) int {
		if keys[a] < keys[b] {
			return -1
		}
		if keys[a] > keys[b] {
			return 1
		}
		return 0
	})
	return rows
}

func TestBuildKeyOrdering(t *testing.T) {
	base := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		vals []any // given in the expected ASC order
	}{
		{"int64", []any{int64(-100), int64(-2), int64(0), int64(5), int64(1000)}},
		{"float64", []any{-100.5, -2.25, 0.0, 0.5, 1000.75}},
		{"decimal", []any{decimal.RequireFromString("-100.5"), decimal.RequireFromString("-2.25"), decimal.NewFromInt(0), decimal.RequireFromString("0.5"), decimal.NewFromInt(1000)}},
		{"time", []any{base.Add(-time.Hour), base, base.Add(time.Microsecond), base.Add(time.Hour)}},
		{"string", []any{"", "a", "ab", "b"}},
		{"bool", []any{false, true}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			n := len(c.vals)
			asc := make([]int, n)
			desc := make([]int, n)
			for i := range n {
				asc[i] = i
				desc[i] = n - 1 - i
			}

			// Store values reversed so sorting has work to do
			rev := slices.Clone(c.vals)
			slices.Reverse(rev)
			tbl := newKeyTestTable(rev...)

			gotAsc := sortedRows(t, tbl, orderBy("c", ClusteringOrderAsc))
			gotDesc := sortedRows(t, tbl, orderBy("c", ClusteringOrderDesc))
			// rev[i] is c.vals[n-1-i]
			wantAsc := make([]int, n)
			wantDesc := make([]int, n)
			for i := range n {
				wantAsc[i] = n - 1 - asc[i]
				wantDesc[i] = n - 1 - desc[i]
			}
			assert.Equal(t, wantAsc, gotAsc)
			assert.Equal(t, wantDesc, gotDesc)
		})
	}

	// DESC keys are the byte-complemented ASC keys, hex-encoded
	k, err := newKeyTestTable(true).buildKey(orderBy("c", ClusteringOrderDesc), 0)
	assert.Nil(t, err)
	assert.Equal(t, "ab", k) // 0xFF - 'T'(0x54)
}

func TestBuildKeyStrings(t *testing.T) {
	tbl := newKeyTestTable("abc", "ABC", "été", "ete", "x")
	asc := orderBy("c", ClusteringOrderAsc)

	// Fixed width 64
	k, err := tbl.buildKey(asc, 4)
	assert.Nil(t, err)
	assert.Equal(t, 64, len(k))

	// Case sensitive: differ
	k1, _ := tbl.buildKey(asc, 0)
	k2, _ := tbl.buildKey(asc, 1)
	assert.NotEqual(t, k1, k2)

	// Case insensitive: equal
	ci := []*OrderByField{{FieldName: "c", ClusteringOrder: ClusteringOrderAsc, CaseSensitivity: ClusteringOrderIgnoreCase}}
	k1, _ = tbl.buildKey(ci, 0)
	k2, _ = tbl.buildKey(ci, 1)
	assert.Equal(t, k1, k2)

	// Accents stripped
	k1, _ = tbl.buildKey(asc, 2)
	k2, _ = tbl.buildKey(asc, 3)
	assert.Equal(t, k1, k2)

	// Long strings truncated to 64
	long := newKeyTestTable("0123456789012345678901234567890123456789012345678901234567890123456789")
	k, err = long.buildKey(asc, 0)
	assert.Nil(t, err)
	assert.Equal(t, 64, len(k))
}

func TestBuildKeyMultipleFields(t *testing.T) {
	tbl := &tableStore{
		columnDefMap: map[string]int{"a": 0, "b": 1},
		columnValues: [][]any{{int64(1), int64(1), int64(0)}, {"y", "x", "z"}},
	}
	fields := []*OrderByField{
		{FieldName: "a", ClusteringOrder: ClusteringOrderAsc},
		{FieldName: "b", ClusteringOrder: ClusteringOrderAsc},
	}
	assert.Equal(t, []int{2, 1, 0}, sortedRows(t, tbl, fields))

	k, err := tbl.buildKey(nil, 0)
	assert.Nil(t, err)
	assert.Equal(t, "", k)
}

func TestBuildKeyToken(t *testing.T) {
	tbl := newKeyTestTable(int64(1), int64(2), int64(3), int64(4), int64(5))
	asc := orderBy("token(c)", ClusteringOrderAsc)
	desc := orderBy("token(c)", ClusteringOrderDesc)

	// Compare with the actual token values
	tokens := make([]int64, 5)
	for i := range tokens {
		tv, err := callToken([]any{int64(i + 1)})
		assert.Nil(t, err)
		var ok bool
		tokens[i], ok = tv.(int64)
		assert.True(t, ok)
	}
	want := []int{0, 1, 2, 3, 4}
	slices.SortFunc(want, func(a, b int) int {
		switch {
		case tokens[a] < tokens[b]:
			return -1
		case tokens[a] > tokens[b]:
			return 1
		}
		return 0
	})
	assert.Equal(t, want, sortedRows(t, tbl, asc))
	slices.Reverse(want)
	assert.Equal(t, want, sortedRows(t, tbl, desc))
}

func TestBuildKeyErrors(t *testing.T) {
	tbl := newKeyTestTable(struct{}{})

	_, err := tbl.buildKey(orderBy("missing", ClusteringOrderAsc), 0)
	assert.ErrorContains(t, err, "cannot find field missing")

	_, err = tbl.buildKey(orderBy("token(missing)", ClusteringOrderAsc), 0)
	assert.ErrorContains(t, err, "cannot find field missing")

	_, err = tbl.buildKey(orderBy("c", ClusteringOrderAsc), 0)
	assert.ErrorContains(t, err, "unsupported field data type")

	_, err = tbl.buildKey(orderBy("token(c)", ClusteringOrderAsc), 0)
	assert.ErrorContains(t, err, "cannot calculate token")

	// nil value is not supported either
	_, err = newKeyTestTable(nil).buildKey(orderBy("c", ClusteringOrderAsc), 0)
	assert.NotNil(t, err)
}
