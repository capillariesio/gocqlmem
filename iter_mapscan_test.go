package gocqlmem

import (
	"errors"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
	"gopkg.in/inf.v0"
)

// intZeroType is a TypeInfo whose Zero() is *int, which no built-in scalar type produces
type intZeroType struct{ *scalarType }

func (intZeroType) Zero() any { return new(int) }

func TestIterMapScanAllTypes(t *testing.T) {
	ts := time.Unix(1436832817, 0).UTC()
	u := gocql.TimeUUIDWith(0, 0, []byte{})

	cols := []struct {
		name string
		info gocql.TypeInfo
		val  any // internal value stored in the iterator (client-typed)
		want any // expected value in the map; nil means "must be absent"
	}{
		{"c_int", intZeroType{newScalarType(gocql.TypeInt)}, int32(1), int(1)},
		{"c_tinyint", newScalarType(gocql.TypeTinyInt), int8(2), int8(2)},
		{"c_smallint", newScalarType(gocql.TypeSmallInt), int16(3), int16(3)},
		{"c_int32", newScalarType(gocql.TypeInt), int32(4), int32(4)},
		{"c_bigint", newScalarType(gocql.TypeBigInt), int64(5), int64(5)},
		{"c_float", newScalarType(gocql.TypeFloat), float32(1.5), float32(1.5)},
		{"c_double", newScalarType(gocql.TypeDouble), 2.5, 2.5},
		{"c_text", newScalarType(gocql.TypeText), "s", "s"},
		{"c_bool", newScalarType(gocql.TypeBoolean), true, true},
		{"c_uuid", newScalarType(gocql.TypeUUID), u, u},
		{"c_dec", newScalarType(gocql.TypeDecimal), *inf.NewDec(13, 1), *inf.NewDec(13, 1)},
		{"c_ts", newScalarType(gocql.TypeTimestamp), ts, ts},
		// *[]byte is not handled by the switch (TODO in code), so blob is not put in the map
		{"c_blob", newScalarType(gocql.TypeBlob), []byte{1}, nil},
	}

	infos := make([]gocql.ColumnInfo, len(cols))
	row := make([]any, len(cols))
	for i, c := range cols {
		infos[i] = gocql.ColumnInfo{Name: c.name, TypeInfo: c.info}
		row[i] = c.val
	}
	iter := newGocqlmemIterWithData("ks", "t", infos, [][]any{row})

	dest := map[string]any{"stale": 1}
	assert.True(t, iter.MapScan(dest))
	assert.Nil(t, iter.Err())

	assert.NotContains(t, dest, "stale", "map must be cleared")
	for _, c := range cols {
		if c.want == nil {
			assert.NotContains(t, dest, c.name)
			continue
		}
		assert.Equal(t, c.want, dest[c.name], c.name)
	}
}

func TestIterMapScanEdgeCases(t *testing.T) {
	infos := []gocql.ColumnInfo{{Name: "a", TypeInfo: newScalarType(gocql.TypeInt)}}

	// Pre-existing error: false, map untouched
	iter := newGocqlmemIterWithError(errors.New("boom"))
	dest := map[string]any{"keep": 1}
	assert.False(t, iter.MapScan(dest))
	assert.Equal(t, map[string]any{"keep": 1}, dest)

	// Nil map: still advances, no panic
	iter = newGocqlmemIterWithData("ks", "t", infos, [][]any{{int32(1)}, {int32(2)}})
	assert.True(t, iter.MapScan(nil))
	assert.Equal(t, 1, iter.pos)

	// Walks rows, then false at the end; map is cleared on the failing call
	dest = map[string]any{}
	assert.True(t, iter.MapScan(dest))
	assert.Equal(t, int32(2), dest["a"])
	assert.False(t, iter.MapScan(dest))
	assert.Empty(t, dest)

	// Scan failure (stored value does not match the column type): false, error set
	bad := newGocqlmemIterWithData("ks", "t", infos, [][]any{{"not an int"}})
	assert.False(t, bad.MapScan(map[string]any{}))
	assert.ErrorContains(t, bad.Err(), "cannot scan column 0")

	// Column without type info: the value is skipped by Scan, nothing lands in the map
	untyped := newGocqlmemIterWithData("ks", "t", []gocql.ColumnInfo{{Name: "u"}}, [][]any{{int32(1)}})
	dest = map[string]any{}
	assert.True(t, untyped.MapScan(dest))
	assert.Empty(t, dest)
}
