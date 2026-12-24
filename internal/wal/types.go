package wal

import (
	"time"

	"github.com/jackc/pglogrepl"
)

type Op string

const (
	OpInsert Op = "insert"

	OpUpdate Op = "update"

	OpDelete Op = "delete"
)

type Change struct {
	Schema string
	Table  string
	Op     Op
	PK     string
	PKCol  string
	// Data is the whole row for an insert, the sent columns for an update (a
	// TOAST value that did not change is not sent) and nil for a delete.
	Data map[string]any
	// Undecoded marks a row with a value that could not be read. Data is nil then,
	// but the router must still see whose row it was.
	Undecoded bool
}

func (c Change) Key() string {
	return c.Schema + "." + c.Table + ":" + c.PK
}

func (c Change) WildcardKey() string {
	return c.Schema + "." + c.Table
}

type Tx struct {
	ID uint32

	CommitLSN pglogrepl.LSN

	CommitTS time.Time

	Changes []Change
}
