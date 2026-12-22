# <img src="gocqlmem.svg" alt="logo" width="60"/> gocqlmem <div style="float:right;"> [![coveralls](https://coveralls.io/repos/github/capillariesio/gocqlmem/badge.svg?branch=main)](https://coveralls.io/github/capillariesio/gocqlmem?branch=main) [![Go Reference](https://pkg.go.dev/badge/github.com/capillariesio/gocqlmem.svg)](https://pkg.go.dev/github.com/capillariesio/gocqlmem) [![MIT licensed](https://img.shields.io/badge/license-MIT-blue.svg)](https://raw.githubusercontent.com/capillariesio/capillaries/main/LICENSE)</div>

Rationale: I have a project that uses <a href="https://github.com/apache/cassandra-gocql-driver">gocql (Cassandra gocql driver)</a> and I want to create unit tests that exercise gocql calls.

Couldn't find a library that simulates Cassandra access via gocql, so I created my own. This is a spin-off from the original gocql-using project <a href="https://github.com/capillariesio/capillaries">Capillaries</a>.

gocqlmem implements in-memory Cassandra-like engine and provides access to it via gocql-like interface. 

Design challenge: unfortunately, gocql exports objects, not interfaces. So, I had to create a set of interfaces that mimic gocql Session, Query, Iter, Batch and declare them in gocqlmem/gocqlshims. If gocql developers ever decide to expose interfaces (see proposed interfaces in  [gocqlshims/gocql_shims.go](./gocqlshims/gocql_shims.go)), gocqlmem/gocqlshims will go away.

In your code, instead of gocql objects Iter, Query and Session, use shim interfaces instead:
- gocqlshims.Session
- gocqlshims.Query
- gocqlshims.Iter

So the caller should not know either original gocql implementation is called, or gocqlmem implementation.

Below is the sample code creating a gocqlshims.Session depending on the configuration (test/prod). For a complete sample use, see code in https://github.com/capillariesio/capillaries/blob/main/pkg/db/cassandra.go and the test in https://github.com/capillariesio/capillaries/blob/main/pkg/api/api_test.go.


```
package main

import (
	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/capillariesio/gocqlmem"
	"github.com/capillariesio/gocqlmem/gocqlshims"
)

func NewSession(cfg *SomeConfig) (gocqlshims.Session, error) {
	if cfg.IsTest {
        return gocqlmem.NewGocqlmemSession(), nil
	}

	dataCluster := gocql.NewCluster(cfg.Hosts...)
	dataCluster.Port = cfg.Port
    ...
    cassandraSession, err := dataCluster.CreateSession()
    gocqlshimsSession := gocqlshims.NewGocqlSession(cassandraSession)
    ...
    return gocqlshimsSession, nil
}

// Use gocqlshims.Session, gocqlshims.Query, gocqlshims.Iter
```

Expression evaluation engine (see ./eval directory) is Go AST-based, it was borrowed from Capillaries, it is well-tested and seems to do the job. CQL parser was written from scratch as I could not make good use of generic parser packages like antlr4 or lex/yacc. gocql-specific code in gocqlmem often mimics gocql implementation, but it does not really have to.

At the moment, gocqlmem provides basic functionality. A lot of TODOs across the code. Only basic Cassandra types are supported:

```
TypeCustom    Type = 0x0000 // not supported
TypeAscii     Type = 0x0001
TypeBigInt    Type = 0x0002
TypeBlob      Type = 0x0003
TypeBoolean   Type = 0x0004
TypeCounter   Type = 0x0005
TypeDecimal   Type = 0x0006
TypeDouble    Type = 0x0007
TypeFloat     Type = 0x0008
TypeInt       Type = 0x0009
TypeText      Type = 0x000A
TypeTimestamp Type = 0x000B
TypeUUID      Type = 0x000C
TypeVarchar   Type = 0x000D
TypeVarint    Type = 0x000E
TypeTimeUUID  Type = 0x000F
TypeInet      Type = 0x0010 // not supported
TypeDate      Type = 0x0011
TypeTime      Type = 0x0012
TypeSmallInt  Type = 0x0013
TypeTinyInt   Type = 0x0014
TypeDuration  Type = 0x0015
TypeList      Type = 0x0020 // not supported
TypeMap       Type = 0x0021 // not supported
TypeSet       Type = 0x0022 // not supported
TypeUDT       Type = 0x0030 // not supported
TypeTuple     Type = 0x0031 // not supported
```

Supported CQL: `CREATE/ALTER/DROP KEYSPACE`, `USE`, `CREATE/ALTER/DROP/TRUNCATE TABLE`, `SELECT`, `INSERT`, `UPDATE`, `DELETE` and batches.
- `ALTER TABLE ... ADD [IF NOT EXISTS] <columns>` and `ALTER TABLE ... DROP [IF EXISTS] <columns>` (non-key, non-counter columns).
- `INSERT/UPDATE/DELETE ... USING TTL n [AND TIMESTAMP n]` is accepted but TTL and TIMESTAMP are **not applied**: rows never expire. A bind marker (`?`) in USING is accepted for `INSERT` only.
- Batches, both as CQL text (`BEGIN [UNLOGGED|COUNTER] BATCH [USING TIMESTAMP n] ... APPLY BATCH`) and via `session.Batch(gocql.LoggedBatch).Query(stmt, args...).Exec()`. Batches are atomic: if a statement fails, or a conditional statement (`IF`, `IF EXISTS`, `IF NOT EXISTS`) is not applied, the changes made by the earlier statements are rolled back. Conditional batches report `[applied]`, so `ScanCAS`/`MapScanCAS` work. Only INSERT, UPDATE and DELETE are allowed in a batch, statements must name their keyspace (or follow `USE` in the same CQL text). Statements are executed in order, so later ones see earlier ones' changes (real Cassandra evaluates conditions against the pre-batch state).

`gocqlshims.Session.Batch` returns the new `gocqlshims.Batch` interface instead of `*gocql.Batch`: the latter is a struct bound to a real gocql session and cannot be backed by an in-memory engine.

Run [test_coverage.sh](./test_coverage.sh) to see test code coverage.

(C) 2026 KH (kleines.hertz[at]protonmail.com)