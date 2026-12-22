package gocqlmem

import (
	"errors"
	"testing"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
)

func newScanTestIter(rows ...[]any) *gocqlmemIter {
	infos := []gocql.ColumnInfo{{Name: "a"}, {Name: "b"}}
	return newGocqlmemIterWithData("ks", "t", infos, rows)
}

func TestIterScanNoData(t *testing.T) {
	iter := newScanTestIter()
	var a int32
	var b string
	assert.False(t, iter.Scan(&a, &b))
	assert.Nil(t, iter.Err())
}

func TestIterScanPreexistingError(t *testing.T) {
	iter := newGocqlmemIterWithError(errors.New("boom"))
	var a int32
	assert.False(t, iter.Scan(&a))
	assert.EqualError(t, iter.Err(), "boom")
}

func TestIterScanWrongDestCount(t *testing.T) {
	iter := newScanTestIter([]any{int32(1), "x"})
	var a int32

	assert.False(t, iter.Scan(&a))
	assert.ErrorContains(t, iter.Err(), "not enough columns to scan into: have 1 want 2")

	// Error is sticky: even a correct call now fails, and the position did not move
	var b string
	assert.False(t, iter.Scan(&a, &b))
	assert.Equal(t, 0, iter.pos)
}

func TestIterScanSkipsNilDest(t *testing.T) {
	iter := newScanTestIter([]any{int32(1), "x"})
	var b string
	assert.True(t, iter.Scan(nil, &b))
	assert.Equal(t, "x", b)
	assert.Nil(t, iter.Err())
}

func TestIterScanNilValue(t *testing.T) {
	iter := newScanTestIter([]any{nil, "x"})
	a := int32(42)
	var b string
	assert.True(t, iter.Scan(&a, &b))
	assert.Nil(t, iter.Err())
	assert.Equal(t, "x", b)
	// Documents current behavior: a nil source value leaves the destination untouched
	assert.Equal(t, int32(42), a)
}

func TestIterScanTypeMismatch(t *testing.T) {
	iter := newScanTestIter([]any{int32(1), "x"}, []any{int32(2), "y"})
	var a string // wrong: source is int32
	var b string
	assert.False(t, iter.Scan(&a, &b))
	assert.ErrorContains(t, iter.Err(), "cannot scan column 0")
	assert.Equal(t, 0, iter.pos)

	// Failure on a later column
	iter = newScanTestIter([]any{int32(1), "x"})
	var a2 int32
	var b2 int64
	assert.False(t, iter.Scan(&a2, &b2))
	assert.ErrorContains(t, iter.Err(), "cannot scan column 1")
}
