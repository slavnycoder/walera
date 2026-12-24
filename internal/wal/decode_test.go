package wal

import (
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
)

func fakeBeginMsg(xid uint32, finalLSN pglogrepl.LSN) *pglogrepl.BeginMessage {
	return &pglogrepl.BeginMessage{
		FinalLSN: finalLSN,
		Xid:      xid,
	}
}

func fakeCommitMsg(commitLSN pglogrepl.LSN) *pglogrepl.CommitMessage {
	return &pglogrepl.CommitMessage{
		CommitLSN: commitLSN,
	}
}

func fakeRelationCache() (*relationCache, *pglogrepl.RelationMessage) {
	relMsg := &pglogrepl.RelationMessage{
		RelationID:      42,
		Namespace:       "public",
		RelationName:    "test_table",
		ReplicaIdentity: 'd',
		Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id", DataType: pgtype.Int4OID, Flags: 0x01},
			{Name: "name", DataType: pgtype.TextOID, Flags: 0x00},
		},
	}
	cache := newRelationCache(nil)
	if err := cache.Update(relMsg); err != nil {
		panic("fakeRelationCache: Update failed: " + err.Error())
	}
	return cache, relMsg
}

func fakeTupleData(values []fakeCol) *pglogrepl.TupleData {
	td := &pglogrepl.TupleData{}
	for _, v := range values {
		col := &pglogrepl.TupleDataColumn{}
		if v.isNull {
			col.DataType = pglogrepl.TupleDataTypeNull
		} else if v.isToast {
			col.DataType = pglogrepl.TupleDataTypeToast
		} else {
			col.DataType = pglogrepl.TupleDataTypeText
			col.Data = []byte(v.text)
		}
		td.Columns = append(td.Columns, col)
	}
	return td
}

type fakeCol struct {
	text    string
	isNull  bool
	isToast bool
}

func textCol(v string) fakeCol { return fakeCol{text: v} }
func nullCol() fakeCol         { return fakeCol{isNull: true} }
func toastCol() fakeCol        { return fakeCol{isToast: true} }

func TestHandleRow_InsertMapsTypes(t *testing.T) {
	cache, _ := fakeRelationCache()
	b := &txBuilder{}
	b.HandleBegin(fakeBeginMsg(10, pglogrepl.LSN(1000)))

	insMsg := &pglogrepl.InsertMessage{
		RelationID: 42,
		Tuple:      fakeTupleData([]fakeCol{textCol("99"), textCol("hello")}),
	}
	if err := b.HandleRow(OpInsert, insMsg.RelationID, nil, insMsg.Tuple, cache); err != nil {
		t.Fatalf("insert: %v", err)
	}

	tx := b.HandleCommit(fakeCommitMsg(pglogrepl.LSN(1000)))
	if tx == nil || len(tx.Changes) != 1 {
		t.Fatal("expected one change")
	}
	ch := tx.Changes[0]

	if ch.PK != "99" {
		t.Errorf("expected PK=99, got %q", ch.PK)
	}
	if ch.PKCol != "id" {
		t.Errorf("expected PKCol=id, got %q", ch.PKCol)
	}
	if ch.Op != OpInsert {
		t.Errorf("expected OpInsert, got %q", ch.Op)
	}

	idVal, ok := ch.Data["id"]
	if !ok {
		t.Error("Data[id] missing")
	}
	if idVal != 99 {
		t.Errorf("Data[id] expected 99 (int), got %v (%T)", idVal, idVal)
	}

	nameVal, ok := ch.Data["name"]
	if !ok {
		t.Error("Data[name] missing")
	}
	if nameVal != "hello" {
		t.Errorf("Data[name] expected \"hello\", got %v", nameVal)
	}

	expectedKey := "public.test_table:99"
	if ch.Key() != expectedKey {
		t.Errorf("Key() expected %q, got %q", expectedKey, ch.Key())
	}
}

func TestHandleRow_UpdateAbsenceNotNull(t *testing.T) {
	relMsg := &pglogrepl.RelationMessage{
		RelationID:      99,
		Namespace:       "public",
		RelationName:    "multi_col",
		ReplicaIdentity: 'd',
		Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id", DataType: pgtype.Int4OID, Flags: 0x01},
			{Name: "a", DataType: pgtype.TextOID, Flags: 0x00},
			{Name: "b", DataType: pgtype.TextOID, Flags: 0x00},
		},
	}
	cache := newRelationCache(nil)
	if err := cache.Update(relMsg); err != nil {
		t.Fatalf("cache.Update: %v", err)
	}

	b := &txBuilder{}
	b.HandleBegin(fakeBeginMsg(20, pglogrepl.LSN(2000)))

	updMsg := &pglogrepl.UpdateMessage{
		RelationID: 99,

		NewTuple: fakeTupleData([]fakeCol{textCol("1"), toastCol(), textCol("new_b")}),
	}
	if err := b.HandleRow(OpUpdate, updMsg.RelationID, updMsg.OldTuple, updMsg.NewTuple, cache); err != nil {
		t.Fatalf("update: %v", err)
	}

	tx := b.HandleCommit(fakeCommitMsg(pglogrepl.LSN(2000)))
	if tx == nil || len(tx.Changes) != 1 {
		t.Fatal("expected one change")
	}
	ch := tx.Changes[0]

	if ch.Op != OpUpdate {
		t.Errorf("expected OpUpdate, got %q", ch.Op)
	}

	if _, hasA := ch.Data["a"]; hasA {
		t.Error("Data should NOT contain key 'a' (TOAST column, absence semantics)")
	}

	bVal, hasB := ch.Data["b"]
	if !hasB {
		t.Error("Data must contain key 'b'")
	}
	if bVal != "new_b" {
		t.Errorf("Data[b] expected \"new_b\", got %v", bVal)
	}
}

func TestHandleRow_DeletePKOnly(t *testing.T) {
	cache, _ := fakeRelationCache()
	b := &txBuilder{}
	b.HandleBegin(fakeBeginMsg(30, pglogrepl.LSN(3000)))

	delMsg := &pglogrepl.DeleteMessage{
		RelationID: 42,
		OldTuple:   fakeTupleData([]fakeCol{textCol("77"), textCol("")}),
	}
	if err := b.HandleRow(OpDelete, delMsg.RelationID, delMsg.OldTuple, nil, cache); err != nil {
		t.Fatalf("delete: %v", err)
	}

	tx := b.HandleCommit(fakeCommitMsg(pglogrepl.LSN(3000)))
	if tx == nil || len(tx.Changes) != 1 {
		t.Fatal("expected one change")
	}
	ch := tx.Changes[0]

	if ch.Op != OpDelete {
		t.Errorf("expected OpDelete, got %q", ch.Op)
	}
	if ch.PK != "77" {
		t.Errorf("expected PK=77, got %q", ch.PK)
	}
	if ch.Data != nil {
		t.Errorf("expected Data nil for DELETE, got %v", ch.Data)
	}
}

func TestHandleCommitNilIfNoBegin(t *testing.T) {
	b := &txBuilder{}
	tx := b.HandleCommit(fakeCommitMsg(pglogrepl.LSN(999)))
	if tx != nil {
		t.Errorf("expected nil from HandleCommit with no Begin, got Tx{ID=%d}", tx.ID)
	}
}

func TestHandleRow_UpdatePrimaryKey(t *testing.T) {
	cache, _ := fakeRelationCache()
	for name, tc := range map[string]struct {
		oldTuple, newTuple *pglogrepl.TupleData
		want               string
	}{
		"changed key":         {fakeTupleData([]fakeCol{textCol("7"), nullCol()}), fakeTupleData([]fakeCol{textCol("8"), textCol("x")}), "8"},
		"unchanged TOAST key": {fakeTupleData([]fakeCol{textCol("7"), nullCol()}), fakeTupleData([]fakeCol{toastCol(), textCol("x")}), "7"},
		"NULL key":            {nil, fakeTupleData([]fakeCol{nullCol(), textCol("x")}), ""},
		"tuple without key":   {nil, fakeTupleData(nil), ""},
	} {
		b := &txBuilder{}
		b.HandleBegin(fakeBeginMsg(1, 100))
		if err := b.HandleRow(OpUpdate, 42, tc.oldTuple, tc.newTuple, cache); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if tx := b.HandleCommit(fakeCommitMsg(100)); len(tx.Changes) != 1 || tx.Changes[0].PK != tc.want {
			t.Errorf("%s: changes = %+v; want one with PK %q", name, tx.Changes, tc.want)
		}
	}
}

func TestHandleRow_UpdateNullValue(t *testing.T) {
	cache, _ := fakeRelationCache()
	b := &txBuilder{}
	b.HandleBegin(fakeBeginMsg(50, pglogrepl.LSN(5000)))

	updMsg := &pglogrepl.UpdateMessage{
		RelationID: 42,
		NewTuple:   fakeTupleData([]fakeCol{textCol("3"), nullCol()}),
	}
	if err := b.HandleRow(OpUpdate, updMsg.RelationID, updMsg.OldTuple, updMsg.NewTuple, cache); err != nil {
		t.Fatalf("update with NULL: %v", err)
	}

	tx := b.HandleCommit(fakeCommitMsg(pglogrepl.LSN(5000)))
	if tx == nil || len(tx.Changes) != 1 {
		t.Fatal("expected one change")
	}
	ch := tx.Changes[0]
	nameVal, hasName := ch.Data["name"]
	if !hasName {
		t.Error("Data should contain 'name' (NULL is different from absent)")
	}
	if nameVal != nil {
		t.Errorf("Data[name] should be nil for NULL, got %v", nameVal)
	}
}

func TestHandleRow_InsertUnknownRelation(t *testing.T) {
	cache := newRelationCache(nil)
	b := &txBuilder{}
	b.HandleBegin(fakeBeginMsg(1, pglogrepl.LSN(100)))

	insMsg := &pglogrepl.InsertMessage{
		RelationID: 9999,
		Tuple:      fakeTupleData([]fakeCol{textCol("1")}),
	}
	err := b.HandleRow(OpInsert, insMsg.RelationID, nil, insMsg.Tuple, cache)
	if err == nil {
		t.Error("expected error for unknown relation OID, got nil")
	}
}

func TestHandleRow_InsertWithoutBegin(t *testing.T) {
	cache, _ := fakeRelationCache()
	b := &txBuilder{}

	insMsg := &pglogrepl.InsertMessage{
		RelationID: 42,
		Tuple:      fakeTupleData([]fakeCol{textCol("1"), textCol("x")}),
	}
	if err := b.HandleRow(OpInsert, insMsg.RelationID, nil, insMsg.Tuple, cache); err != nil {
		t.Errorf("an insert without Begin should return nil, got %v", err)
	}
}

// The router needs to know whose row it was, or it cannot tell a second root.
func TestUndecodableRowKeepsItsIdentity(t *testing.T) {
	t.Parallel()
	cache := newRelationCache(nil)
	if err := cache.Update(makeRelMsg(42, "public", "events",
		testColumn{flags: 1, name: "id", dataType: pgtype.Int4OID}, testColumn{name: "data", dataType: pgtype.JSONBOID},
	)); err != nil {
		t.Fatal(err)
	}
	row := fakeTupleData([]fakeCol{textCol("7"), textCol("{s3cret")})
	b := &txBuilder{}
	b.HandleBegin(fakeBeginMsg(1, 0x100))
	for _, err := range []error{
		b.HandleRow(OpInsert, 42, nil, row, cache),
		b.HandleRow(OpUpdate, 42, nil, row, cache),
	} {
		if err == nil || strings.Contains(err.Error(), "s3cret") {
			t.Errorf("err = %v; want one without the value", err)
		}
	}
	want := []Change{
		{Schema: "public", Table: "events", Op: OpInsert, PK: "7", PKCol: "id", Undecoded: true},
		{Schema: "public", Table: "events", Op: OpUpdate, PK: "7", PKCol: "id", Undecoded: true},
	}
	if got := b.HandleCommit(fakeCommitMsg(0x100)).Changes; !reflect.DeepEqual(got, want) {
		t.Errorf("changes = %+v; want %+v", got, want)
	}
}
