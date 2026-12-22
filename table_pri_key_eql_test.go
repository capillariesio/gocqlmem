package gocqlmem

import (
	"go/ast"
	"go/parser"
	"testing"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
)

func TestGetInsertedPriKeyColumnValuePairFromEql(t *testing.T) {
	columnDefs := []*columnDef{
		{name: "id", columnType: gocql.TypeInt},
		{name: "name", columnType: gocql.TypeText},
		{name: "flag", columnType: gocql.TypeBoolean},
	}
	columnDefMap := map[string]int{"id": 0, "name": 1, "flag": 2}

	run := func(src string) (string, any, error) {
		exp, err := parser.ParseExpr(src)
		assert.Nil(t, err, src)
		return getInsertedPriKeyColumnValuePairFromEql("t1", columnDefs, columnDefMap, *exp.(*ast.BinaryExpr))
	}

	cases := []struct {
		name    string
		src     string
		wantCol string
		wantVal any
	}{
		{"ident = literal", `id == 5`, "id", int64(5)},
		{"literal = ident", `5 == id`, "id", int64(5)},
		{"selector = literal", `t1.id == 5`, "id", int64(5)},
		{"literal = selector", `"x" == t1.name`, "name", "x"},
		{"string", `name == "abc"`, "name", "abc"},
		{"expression value", `id == 2 + 3`, "id", int64(5)},
		{"function value", `id == abs(-7)`, "id", int64(7)},
		{"bool constant on right", `flag == TRUE`, "flag", true},
		{"bool constant on left", `TRUE == flag`, "flag", true},
		{"null", `name == NULL`, "name", nil},
		{"function on left, col on right", `abs(-7) == id`, "id", int64(7)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			col, val, err := run(c.src)
			assert.Nil(t, err)
			assert.Equal(t, c.wantCol, col)
			assert.Equal(t, c.wantVal, val)
		})
	}

	// No column on either side
	_, _, err := run(`1 == 2`)
	assert.ErrorContains(t, err, "cannot find column ident")
	_, _, err = run(`foo == bar`)
	assert.ErrorContains(t, err, "cannot find column ident")

	// Invalid table qualifier (not an identifier) on the left or right
	_, _, err = run(`a.b.c == 1`)
	assert.NotNil(t, err)
	_, _, err = run(`1 == a.b.c`)
	assert.NotNil(t, err)

	// Value that cannot be evaluated (foreign selector on the left is skipped as a column, then fails as a value)
	_, _, err = run(`other.x == id`)
	assert.ErrorContains(t, err, "cannot evaluate column id value")
	_, _, err = run(`id == unknown_func(1)`)
	assert.ErrorContains(t, err, "cannot evaluate column id value")

	// Value that cannot be cast to the column type
	_, _, err = run(`id == "abc"`)
	assert.ErrorContains(t, err, "cannot cast column id value")
	_, _, err = run(`flag == 1`)
	assert.ErrorContains(t, err, "cannot cast column flag value")
}
