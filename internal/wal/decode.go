package wal

import (
	"cmp"
	"fmt"

	"github.com/jackc/pglogrepl"
)

type inFlightTx struct {
	xid      uint32
	finalLSN pglogrepl.LSN
	changes  []Change
}

type txBuilder struct {
	inFlight *inFlightTx
}

func newTxBuilder() *txBuilder {
	return &txBuilder{}
}

func (b *txBuilder) Reset() {
	b.inFlight = nil
}

// InTx reports whether a BEGIN has been seen without its COMMIT.
func (b *txBuilder) InTx() bool {
	return b.inFlight != nil
}

func (b *txBuilder) HandleBegin(msg *pglogrepl.BeginMessage) {
	b.inFlight = &inFlightTx{
		xid:      msg.Xid,
		finalLSN: msg.FinalLSN,
	}
}

func (b *txBuilder) HandleInsert(msg *pglogrepl.InsertMessage, cache *relationCache) error {
	return b.addRow("HandleInsert", OpInsert, msg.RelationID, nil, msg.Tuple, cache)
}

func (b *txBuilder) HandleUpdate(msg *pglogrepl.UpdateMessage, cache *relationCache) error {
	return b.addRow("HandleUpdate", OpUpdate, msg.RelationID, msg.OldTuple, msg.NewTuple, cache)
}

func (b *txBuilder) HandleDelete(msg *pglogrepl.DeleteMessage, cache *relationCache) error {
	return b.addRow("HandleDelete", OpDelete, msg.RelationID, msg.OldTuple, nil, cache)
}

func (b *txBuilder) addRow(caller string, op Op, relID uint32, oldTuple, newTuple *pglogrepl.TupleData, cache *relationCache) error {
	if b.inFlight == nil {
		return nil
	}
	rel, ok := cache.Get(relID)
	if !ok {
		return fmt.Errorf("wal: %s: unknown relation OID %d", caller, relID)
	}
	data, err := decodeRow(newTuple, rel)
	if err != nil {
		return fmt.Errorf("wal: %s %s.%s: %w", caller, rel.Schema, rel.Table, err)
	}
	b.inFlight.changes = append(b.inFlight.changes, Change{
		Schema: rel.Schema,
		Table:  rel.Name,
		Op:     op,
		PK:     cmp.Or(primaryKey(newTuple, rel), primaryKey(oldTuple, rel)),
		PKCol:  rel.PKCol,
		Data:   data,
	})
	return nil
}

func (b *txBuilder) HandleCommit(msg *pglogrepl.CommitMessage) *Tx {
	if b.inFlight == nil {
		return nil
	}
	tx := &Tx{
		ID:        b.inFlight.xid,
		CommitLSN: msg.CommitLSN,
		CommitTS:  msg.CommitTime,
		Changes:   b.inFlight.changes,
	}
	b.inFlight = nil
	return tx
}

func decodeRow(tuple *pglogrepl.TupleData, rel *relationInfo) (map[string]any, error) {
	if tuple == nil {
		return nil, nil
	}
	data := make(map[string]any, len(tuple.Columns))
	for i, col := range tuple.Columns {
		if i >= len(rel.Columns) {
			break
		}
		if col.DataType == pglogrepl.TupleDataTypeToast {
			continue
		}
		relCol := rel.Columns[i]
		v, err := mapValue(relCol.DataType, col.Data, col.DataType == pglogrepl.TupleDataTypeNull)
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", relCol.Name, err)
		}
		data[relCol.Name] = v
	}
	return data, nil
}

// primaryKey is empty when the tuple has no value for the key: it is absent,
// NULL or an unchanged TOAST value.
func primaryKey(tuple *pglogrepl.TupleData, rel *relationInfo) string {
	if tuple == nil {
		return ""
	}
	for i, col := range tuple.Columns {
		if i < len(rel.Columns) && rel.Columns[i].Name == rel.PKCol {
			return string(col.Data)
		}
	}
	return ""
}
