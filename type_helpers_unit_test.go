package gocqlmem

import (
	"math"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"gopkg.in/inf.v0"
)

func TestSanitizeToInternalKnownType(t *testing.T) {
	ts := time.Unix(1436832817, 0).UTC()
	u := gocql.TimeUUIDWith(0, 0, []byte{})

	// nil is always allowed
	v, err := sanitizeToInternalKnownType(nil, gocql.TypeInt)
	assert.Nil(t, err)
	assert.Nil(t, v)

	// ints
	v, err = sanitizeToInternalKnownType(int32(5), gocql.TypeInt)
	assert.Nil(t, err)
	assert.Equal(t, int64(5), v)
	_, err = sanitizeToInternalKnownType(*inf.NewDec(5, 0), gocql.TypeBigInt)
	assert.NotNil(t, err)
	_, err = sanitizeToInternalKnownType(inf.NewDec(5, 0), gocql.TypeBigInt)
	assert.NotNil(t, err)

	// floats
	v, err = sanitizeToInternalKnownType(*inf.NewDec(15, 1), gocql.TypeDouble)
	assert.Nil(t, err)
	assert.Equal(t, 1.5, v)
	v, err = sanitizeToInternalKnownType(inf.NewDec(15, 1), gocql.TypeFloat)
	assert.Nil(t, err)
	assert.Equal(t, 1.5, v)
	v, err = sanitizeToInternalKnownType(float32(2), gocql.TypeFloat)
	assert.Nil(t, err)
	assert.Equal(t, float64(2), v)

	// decimals
	v, err = sanitizeToInternalKnownType(*inf.NewDec(15, 1), gocql.TypeDecimal)
	assert.Nil(t, err)
	assert.True(t, decimal.NewFromFloat(1.5).Equal(v.(decimal.Decimal)))
	v, err = sanitizeToInternalKnownType(inf.NewDec(15, 1), gocql.TypeDecimal)
	assert.Nil(t, err)
	assert.True(t, decimal.NewFromFloat(1.5).Equal(v.(decimal.Decimal)))
	v, err = sanitizeToInternalKnownType(2.5, gocql.TypeDecimal)
	assert.Nil(t, err)
	assert.True(t, decimal.NewFromFloat(2.5).Equal(v.(decimal.Decimal)))

	// bool
	v, err = sanitizeToInternalKnownType(true, gocql.TypeBoolean)
	assert.Nil(t, err)
	assert.Equal(t, true, v)
	_, err = sanitizeToInternalKnownType("x", gocql.TypeBoolean)
	assert.NotNil(t, err)

	// uuid
	for _, typ := range []gocql.Type{gocql.TypeUUID, gocql.TypeTimeUUID} {
		v, err = sanitizeToInternalKnownType(u, typ)
		assert.Nil(t, err)
		assert.Equal(t, u.Bytes(), v)
		_, err = sanitizeToInternalKnownType("x", typ)
		assert.NotNil(t, err)
	}

	// blob
	v, err = sanitizeToInternalKnownType([]byte{1}, gocql.TypeBlob)
	assert.Nil(t, err)
	assert.Equal(t, []byte{1}, v)
	_, err = sanitizeToInternalKnownType("x", gocql.TypeBlob)
	assert.NotNil(t, err)

	// strings
	for _, typ := range []gocql.Type{gocql.TypeText, gocql.TypeVarchar, gocql.TypeAscii} {
		v, err = sanitizeToInternalKnownType("s", typ)
		assert.Nil(t, err)
		assert.Equal(t, "s", v)
		_, err = sanitizeToInternalKnownType(1, typ)
		assert.NotNil(t, err)
	}

	// timestamp
	v, err = sanitizeToInternalKnownType(ts, gocql.TypeTimestamp)
	assert.Nil(t, err)
	assert.Equal(t, ts, v)
	v, err = sanitizeToInternalKnownType(int64(1000), gocql.TypeTimestamp)
	assert.Nil(t, err)
	assert.Equal(t, time.UnixMilli(1000), v)
	_, err = sanitizeToInternalKnownType("x", gocql.TypeTimestamp)
	assert.NotNil(t, err)

	// unknown
	_, err = sanitizeToInternalKnownType(1, gocql.TypeCustom)
	assert.NotNil(t, err)
}

func TestCompareInternalKnownType(t *testing.T) {
	ts1 := time.Unix(1, 0)
	ts2 := time.Unix(2, 0)
	d1 := decimal.NewFromInt(1)
	d2 := decimal.NewFromInt(2)

	cases := []struct {
		name        string
		typ         gocql.Type
		left, right any
		want        int
	}{
		{"int lt", gocql.TypeInt, int64(1), int64(2), -1},
		{"int eq", gocql.TypeBigInt, int64(2), int64(2), 0},
		{"int gt", gocql.TypeDate, int64(3), int64(2), 1},
		{"float lt", gocql.TypeDouble, 1.0, 2.0, -1},
		{"float gt", gocql.TypeFloat, 2.0, 1.0, 1},
		{"decimal lt", gocql.TypeDecimal, d1, d2, -1},
		{"decimal eq", gocql.TypeDecimal, d1, d1, 0},
		{"uuid lt", gocql.TypeUUID, []byte{1}, []byte{2}, -1},
		{"timeuuid gt", gocql.TypeTimeUUID, []byte{2}, []byte{1}, 1},
		{"blob eq", gocql.TypeBlob, []byte{1}, []byte{1}, 0},
		{"timestamp lt", gocql.TypeTimestamp, ts1, ts2, -1},
		{"timestamp gt", gocql.TypeTimestamp, ts2, ts1, 1},
		{"bool gt", gocql.TypeBoolean, true, false, 1},
		{"bool lt", gocql.TypeBoolean, false, true, -1},
		{"bool eq", gocql.TypeBoolean, true, true, 0},
		{"string lt", gocql.TypeText, "a", "b", -1},
		{"varchar eq", gocql.TypeVarchar, "a", "a", 0},
		{"ascii gt", gocql.TypeAscii, "b", "a", 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := compareInternalKnownType(c.left, c.right, c.typ)
			assert.Nil(t, err)
			assert.Equal(t, c.want, got)
		})
	}

	// Errors: wrong type on left, wrong type on right, for every supported type
	good := map[gocql.Type]any{
		gocql.TypeInt:       int64(1),
		gocql.TypeDouble:    1.0,
		gocql.TypeDecimal:   d1,
		gocql.TypeUUID:      []byte{1},
		gocql.TypeBlob:      []byte{1},
		gocql.TypeTimestamp: ts1,
		gocql.TypeBoolean:   true,
		gocql.TypeText:      "a",
	}
	for typ, g := range good {
		_, err := compareInternalKnownType(struct{}{}, g, typ)
		assert.NotNil(t, err, "left %v", typ)
		_, err = compareInternalKnownType(g, struct{}{}, typ)
		assert.NotNil(t, err, "right %v", typ)
	}

	// nils
	_, err := compareInternalKnownType(nil, int64(1), gocql.TypeInt)
	assert.NotNil(t, err)
	_, err = compareInternalKnownType(int64(1), nil, gocql.TypeInt)
	assert.NotNil(t, err)

	// unsupported
	_, err = compareInternalKnownType(1, 1, gocql.TypeCustom)
	assert.NotNil(t, err)
}

func TestClientTypedValueToProvidedPtr(t *testing.T) {
	now := time.Now()
	u := gocql.TimeUUIDWith(0, 0, []byte{})

	var i int
	var i8 int8
	var i16 int16
	var i32 int32
	var i64 int64
	var f32 float32
	var f64 float64
	var b bool
	var s string
	var d inf.Dec
	var tm time.Time
	var uu gocql.UUID
	var bs []byte

	// Successful conversions
	assert.Nil(t, clientTypedValueToProvidedPtr(int64(1), &i64))
	assert.Equal(t, int64(1), i64)

	assert.Nil(t, clientTypedValueToProvidedPtr(int32(2), &i))
	assert.Equal(t, 2, i)
	assert.Nil(t, clientTypedValueToProvidedPtr(int32(2), &i32))
	assert.Equal(t, int32(2), i32)
	assert.Nil(t, clientTypedValueToProvidedPtr(int32(2), &i64))
	assert.Equal(t, int64(2), i64)

	assert.Nil(t, clientTypedValueToProvidedPtr(int16(3), &i16))
	assert.Equal(t, int16(3), i16)
	assert.Nil(t, clientTypedValueToProvidedPtr(int16(3), &i))
	assert.Equal(t, 3, i)
	assert.Nil(t, clientTypedValueToProvidedPtr(int16(3), &i32))
	assert.Equal(t, int32(3), i32)
	assert.Nil(t, clientTypedValueToProvidedPtr(int16(3), &i64))
	assert.Equal(t, int64(3), i64)

	assert.Nil(t, clientTypedValueToProvidedPtr(int8(4), &i8))
	assert.Equal(t, int8(4), i8)
	assert.Nil(t, clientTypedValueToProvidedPtr(int8(4), &i16))
	assert.Equal(t, int16(4), i16)
	assert.Nil(t, clientTypedValueToProvidedPtr(int8(4), &i))
	assert.Equal(t, 4, i)
	assert.Nil(t, clientTypedValueToProvidedPtr(int8(4), &i32))
	assert.Equal(t, int32(4), i32)
	assert.Nil(t, clientTypedValueToProvidedPtr(int8(4), &i64))
	assert.Equal(t, int64(4), i64)

	assert.Nil(t, clientTypedValueToProvidedPtr(1.5, &f64))
	assert.Equal(t, 1.5, f64)
	assert.Nil(t, clientTypedValueToProvidedPtr(float32(2.5), &f32))
	assert.Equal(t, float32(2.5), f32)
	assert.Nil(t, clientTypedValueToProvidedPtr(float32(2.5), &f64))
	assert.Equal(t, 2.5, f64)

	assert.Nil(t, clientTypedValueToProvidedPtr(true, &b))
	assert.True(t, b)
	assert.Nil(t, clientTypedValueToProvidedPtr("x", &s))
	assert.Equal(t, "x", s)
	assert.Nil(t, clientTypedValueToProvidedPtr(*inf.NewDec(13, 1), &d))
	assert.Equal(t, *inf.NewDec(13, 1), d)
	assert.Nil(t, clientTypedValueToProvidedPtr(now, &tm))
	assert.Equal(t, now, tm)
	assert.Nil(t, clientTypedValueToProvidedPtr(u, &uu))
	assert.Equal(t, u, uu)

	src := []byte{1, 2}
	assert.Nil(t, clientTypedValueToProvidedPtr(src, &bs))
	assert.Equal(t, src, bs)
	src[0] = 9
	assert.Equal(t, []byte{1, 2}, bs, "bytes must be cloned")

	// Mismatched destinations
	var wrong struct{}
	for _, src := range []any{int64(1), int32(1), int16(1), int8(1), 1.0, float32(1), true, "x", *inf.NewDec(1, 0), now, u, []byte{1}} {
		assert.NotNil(t, clientTypedValueToProvidedPtr(src, &wrong), "%T", src)
	}

	// Unsupported source
	assert.NotNil(t, clientTypedValueToProvidedPtr(struct{}{}, &wrong))
}

func TestGuessInternalValueType(t *testing.T) {
	cases := []struct {
		val  any
		want gocql.Type
	}{
		{int64(1), gocql.TypeBigInt},
		{1.0, gocql.TypeDouble},
		{true, gocql.TypeBoolean},
		{"s", gocql.TypeText},
		{decimal.NewFromInt(1), gocql.TypeDecimal},
		{[]byte{1}, gocql.TypeBlob},
	}
	for _, c := range cases {
		got, err := guessInternalValueType(c.val)
		assert.Nil(t, err)
		assert.Equal(t, c.want, got)
	}
	got, err := guessInternalValueType(struct{}{})
	assert.NotNil(t, err)
	assert.Equal(t, gocql.TypeCustom, got)
}

func TestFloatDecConversions(t *testing.T) {
	d, err := float64ToDec(1.25)
	assert.Nil(t, err)
	assert.Equal(t, "1.25", d.String())
	assert.Equal(t, 1.25, decToFloat64(d))
	assert.Equal(t, "0.5", float64ToDecNoCheck(0.5).String())
	assert.Equal(t, -1.5, decToFloat64(inf.NewDec(-15, 1)))

	// NaN/Inf cannot be parsed as decimals
	_, err = float64ToDec(math.NaN())
	assert.NotNil(t, err)
	assert.Nil(t, float64ToDecNoCheck(math.NaN()))
}

func TestSanitizeToInternalType(t *testing.T) {
	u := gocql.TimeUUIDWith(0, 0, []byte{})
	ts := time.Now()

	v, err := sanitizeToInternalType(nil)
	assert.Nil(t, err)
	assert.Nil(t, v)

	for _, in := range []any{int(1), int8(1), int16(1), int32(1), int64(1)} {
		v, err = sanitizeToInternalType(in)
		assert.Nil(t, err)
		assert.Equal(t, int64(1), v)
	}
	for _, in := range []any{float32(1.5), 1.5} {
		v, err = sanitizeToInternalType(in)
		assert.Nil(t, err)
		assert.Equal(t, 1.5, v)
	}

	v, err = sanitizeToInternalType(*inf.NewDec(15, 1))
	assert.Nil(t, err)
	assert.True(t, decimal.NewFromFloat(1.5).Equal(v.(decimal.Decimal)))
	v, err = sanitizeToInternalType(inf.NewDec(15, 1))
	assert.Nil(t, err)
	assert.True(t, decimal.NewFromFloat(1.5).Equal(v.(decimal.Decimal)))

	v, err = sanitizeToInternalType(true)
	assert.Nil(t, err)
	assert.Equal(t, true, v)
	v, err = sanitizeToInternalType(u)
	assert.Nil(t, err)
	assert.Equal(t, u.Bytes(), v)
	v, err = sanitizeToInternalType([]byte{1})
	assert.Nil(t, err)
	assert.Equal(t, []byte{1}, v)
	v, err = sanitizeToInternalType("s")
	assert.Nil(t, err)
	assert.Equal(t, "s", v)
	v, err = sanitizeToInternalType(ts)
	assert.Nil(t, err)
	assert.Equal(t, ts, v)

	_, err = sanitizeToInternalType(struct{}{})
	assert.NotNil(t, err)
}

func TestCompareInternalInExpressions(t *testing.T) {
	d := decimal.NewFromInt(2)
	u1 := gocql.TimeUUIDWith(0, 0, []byte{})
	u2 := gocql.TimeUUIDWith(1, 1, []byte{})

	assert.True(t, compareInternalInExpressions(nil, nil))

	cases := []struct {
		name        string
		left, right any
		want        bool
	}{
		{"int-int eq", int64(2), int64(2), true},
		{"int-int ne", int64(2), int64(3), false},
		{"int-float", int64(2), 2.0, true},
		{"int-dec", int64(2), d, true},
		{"int-string", int64(2), "2", false},

		{"float-float", 2.0, 2.0, true},
		{"float-int", 2.0, int64(2), true},
		{"float-dec", 2.0, d, true},
		{"float-string", 2.0, "2", false},

		{"dec-int", d, int64(2), true},
		{"dec-float", d, 2.0, true},
		{"dec-dec", d, decimal.NewFromInt(2), true},
		{"dec-dec ne", d, decimal.NewFromInt(3), false},
		{"dec-string", d, "2", false},

		{"uuid eq", u1, u1, true},
		{"uuid ne", u1, u2, false},
		{"uuid-string", u1, "x", false},

		{"bytes eq", []byte{1}, []byte{1}, true},
		{"bytes ne", []byte{1}, []byte{2}, false},
		{"bytes-string", []byte{1}, "x", false},

		{"bool eq", true, true, true},
		{"bool ne", true, false, false},
		{"bool-string", true, "x", false},

		{"string eq", "a", "a", true},
		{"string ne", "a", "b", false},
		{"string-int", "a", int64(1), false},

		{"unsupported", struct{}{}, struct{}{}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, compareInternalInExpressions(c.left, c.right))
		})
	}
}

func TestInternalValueToClientType(t *testing.T) {
	u := gocql.TimeUUIDWith(0, 0, []byte{})

	intCases := []struct {
		typ  gocql.Type
		want any
	}{
		{gocql.TypeTinyInt, int8(7)},
		{gocql.TypeSmallInt, int16(7)},
		{gocql.TypeInt, int32(7)},
		{gocql.TypeDate, int32(7)},
		{gocql.TypeBigInt, int64(7)},
		{gocql.TypeVarint, int64(7)},
		{gocql.TypeCounter, int64(7)},
		{gocql.TypeTime, int64(7)},
		{gocql.TypeText, int64(7)}, // fallthrough
	}
	for _, c := range intCases {
		v, err := internalValueToClientType(int64(7), c.typ)
		assert.Nil(t, err)
		assert.Equal(t, c.want, v, "%v", c.typ)
	}

	v, err := internalValueToClientType(1.5, gocql.TypeFloat)
	assert.Nil(t, err)
	assert.Equal(t, float32(1.5), v)
	v, err = internalValueToClientType(1.5, gocql.TypeDouble)
	assert.Nil(t, err)
	assert.Equal(t, 1.5, v)
	v, err = internalValueToClientType(1.5, gocql.TypeText)
	assert.Nil(t, err)
	assert.Equal(t, 1.5, v)

	v, err = internalValueToClientType(decimal.RequireFromString("1.3"), gocql.TypeDecimal)
	assert.Nil(t, err)
	assert.Equal(t, *inf.NewDec(13, 1), v)
	dv := decimal.NewFromInt(1)
	v, err = internalValueToClientType(dv, gocql.TypeText)
	assert.Nil(t, err)
	assert.Equal(t, dv, v)

	v, err = internalValueToClientType([]byte{1}, gocql.TypeBlob)
	assert.Nil(t, err)
	assert.Equal(t, []byte{1}, v)
	for _, typ := range []gocql.Type{gocql.TypeUUID, gocql.TypeTimeUUID} {
		v, err = internalValueToClientType(u.Bytes(), typ)
		assert.Nil(t, err)
		assert.Equal(t, u, v)
		_, err = internalValueToClientType([]byte{1}, typ)
		assert.NotNil(t, err)
	}
	v, err = internalValueToClientType([]byte{1}, gocql.TypeText)
	assert.Nil(t, err)
	assert.Equal(t, []byte{1}, v)

	v, err = internalValueToClientType("s", gocql.TypeText)
	assert.Nil(t, err)
	assert.Equal(t, "s", v)
}
