package wal

import (
	"errors"
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
)

func makeRelMsg(id uint32, schema, table string, cols ...testColumn) *pglogrepl.RelationMessage {
	msg := &pglogrepl.RelationMessage{RelationID: id, Namespace: schema, RelationName: table, ReplicaIdentity: 'd'}
	for _, c := range cols {
		msg.Columns = append(msg.Columns, &pglogrepl.RelationMessageColumn{Flags: c.flags, Name: c.name, DataType: c.dataType})
	}
	return msg
}

func TestRelationCacheUpdate(t *testing.T) {
	t.Parallel()
	cache := newRelationCache(nil)

	msg := makeRelMsg(100, "public", "users",
		testColumn{flags: 1, name: "id", dataType: pgtype.Int4OID},
		testColumn{name: "name", dataType: pgtype.TextOID},
		testColumn{name: "email", dataType: pgtype.VarcharOID},
	)

	if err := cache.Update(msg); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	info, ok := cache.Get(100)
	if !ok {
		t.Fatal("expected relation 100 to be in cache")
	}
	if info.Schema != "public" {
		t.Errorf("Schema: got %q, want %q", info.Schema, "public")
	}
	if info.Table != "users" {
		t.Errorf("Table: got %q, want %q", info.Table, "users")
	}
	if info.PKCol != "id" {
		t.Errorf("PKCol: got %q, want id", info.PKCol)
	}
	if len(info.Columns) != 3 {
		t.Errorf("Columns count: got %d, want 3", len(info.Columns))
	}
}

func TestRelationCacheCompositePKRejected(t *testing.T) {
	t.Parallel()
	cache := newRelationCache(nil)

	msg := makeRelMsg(101, "public", "order_items",
		testColumn{flags: 1, name: "order_id", dataType: pgtype.Int4OID},
		testColumn{flags: 1, name: "item_id", dataType: pgtype.Int4OID},
		testColumn{name: "qty", dataType: pgtype.Int4OID},
	)

	err := cache.Update(msg)
	if err == nil {
		t.Fatal("expected errCompositePK, got nil")
	}
	if !errors.Is(err, errCompositePK) {
		t.Errorf("expected errCompositePK, got: %v", err)
	}
}

func TestRelationCacheUnsupportedPKOID(t *testing.T) {
	t.Parallel()

	unsupportedOIDs := []struct {
		name string
		oid  uint32
	}{
		{"jsonb", pgtype.JSONBOID},
		{"bytea", pgtype.ByteaOID},
		{"numeric", pgtype.NumericOID},
		{"float4", pgtype.Float4OID},
		{"float8", pgtype.Float8OID},
		{"bool", pgtype.BoolOID},
		{"timestamp", pgtype.TimestampOID},
		{"timestamptz", pgtype.TimestamptzOID},
		{"custom_oid_9999", 9999},
	}

	for _, tc := range unsupportedOIDs {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cache := newRelationCache(nil)
			msg := makeRelMsg(200, "public", "bad_table",
				testColumn{flags: 1, name: "id", dataType: tc.oid},
				testColumn{name: "value", dataType: pgtype.TextOID},
			)
			err := cache.Update(msg)
			if err == nil {
				t.Fatalf("OID %d (%s): expected errUnsupportedPKType, got nil", tc.oid, tc.name)
			}
			if !errors.Is(err, errUnsupportedPKType) {
				t.Errorf("OID %d (%s): expected errUnsupportedPKType, got: %v", tc.oid, tc.name, err)
			}
		})
	}
}

func TestRelationCacheUUIDDataType(t *testing.T) {
	t.Parallel()

	allowedCases := []struct {
		name string
		oid  uint32
	}{
		{"uuid", pgtype.UUIDOID},
		{"text", pgtype.TextOID},
		{"int8", pgtype.Int8OID},
		{"int2", pgtype.Int2OID},
		{"int4", pgtype.Int4OID},
	}

	for _, tc := range allowedCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cache := newRelationCache(nil)
			msg := makeRelMsg(300, "app", "entities",
				testColumn{flags: 1, name: "id", dataType: tc.oid},
				testColumn{name: "data", dataType: pgtype.TextOID},
			)
			if err := cache.Update(msg); err != nil {
				t.Errorf("OID %d (%s): unexpected error: %v", tc.oid, tc.name, err)
			}
			if _, ok := cache.Get(300); !ok {
				t.Errorf("OID %d: relation not found in cache after update", tc.oid)
			}
		})
	}
}

func TestRelationCacheOverwrite(t *testing.T) {
	t.Parallel()
	cache := newRelationCache(nil)

	msg1 := makeRelMsg(400, "public", "products",
		testColumn{flags: 1, name: "id", dataType: pgtype.Int4OID},
		testColumn{name: "name", dataType: pgtype.TextOID},
	)
	if err := cache.Update(msg1); err != nil {
		t.Fatalf("first update: %v", err)
	}
	info1, _ := cache.Get(400)
	if len(info1.Columns) != 2 {
		t.Fatalf("first update: expected 2 columns, got %d", len(info1.Columns))
	}

	msg2 := makeRelMsg(400, "public", "products",
		testColumn{flags: 1, name: "id", dataType: pgtype.Int4OID},
		testColumn{name: "name", dataType: pgtype.TextOID},
		testColumn{name: "price", dataType: pgtype.NumericOID},
	)
	if err := cache.Update(msg2); err != nil {
		t.Fatalf("second update: %v", err)
	}
	info2, ok := cache.Get(400)
	if !ok {
		t.Fatal("relation 400 not found after second update")
	}
	if len(info2.Columns) != 3 {
		t.Errorf("second update: expected 3 columns, got %d", len(info2.Columns))
	}

	if info1 == info2 {
		t.Error("second update: expected a new relationInfo pointer, got same pointer")
	}
}

func TestRelationCacheNoPKRejected(t *testing.T) {
	t.Parallel()
	cache := newRelationCache(nil)

	msg := makeRelMsg(500, "public", "logs",
		testColumn{name: "message", dataType: pgtype.TextOID},
		testColumn{name: "created_at", dataType: pgtype.TimestamptzOID},
	)

	err := cache.Update(msg)
	if err == nil {
		t.Fatal("expected error for table with no PK, got nil")
	}

	if !errors.Is(err, errCompositePK) {
		t.Errorf("expected errCompositePK, got: %v", err)
	}
}

// A rejected layout must not leave the old one behind: rows decoded by the old
// positions would put a hidden column's value under an allowed name.
func TestRejectedRelation_RowsAreNotDecodedByOldLayout(t *testing.T) {
	t.Parallel()
	cache := newRelationCache(nil)
	if err := cache.Update(makeRelMsg(600, "public", "items",
		testColumn{flags: 1, name: "id", dataType: pgtype.Int4OID}, testColumn{name: "title", dataType: pgtype.TextOID}, testColumn{name: "secret", dataType: pgtype.TextOID},
	)); err != nil {
		t.Fatal(err)
	}
	// REPLICA IDENTITY FULL flags every column as key; title is gone.
	if err := cache.Update(makeRelMsg(600, "public", "items",
		testColumn{flags: 1, name: "id", dataType: pgtype.Int4OID}, testColumn{flags: 1, name: "secret", dataType: pgtype.TextOID},
	)); err == nil {
		t.Fatal("the new layout was accepted; want it rejected")
	}

	b := &txBuilder{}
	b.HandleBegin(fakeBeginMsg(1, 0x100))
	row := fakeTupleData([]fakeCol{textCol("1"), textCol("hidden")})
	_ = b.HandleInsert(&pglogrepl.InsertMessage{RelationID: 600, Tuple: row}, cache)
	_ = b.HandleUpdate(&pglogrepl.UpdateMessage{RelationID: 600, NewTuple: row}, cache)
	_ = b.HandleDelete(&pglogrepl.DeleteMessage{RelationID: 600, OldTuple: row}, cache)
	if tx := b.HandleCommit(fakeCommitMsg(0x100)); len(tx.Changes) != 0 {
		t.Errorf("changes = %+v; want them skipped", tx.Changes)
	}
}

// Only DEFAULT flags the primary key. The setting can change while Walera runs.
func TestRelationCacheReplicaIdentity(t *testing.T) {
	t.Parallel()
	msg := makeRelMsg(700, "public", "users",
		testColumn{name: "id", dataType: pgtype.Int4OID}, testColumn{flags: 1, name: "email", dataType: pgtype.TextOID},
	)
	for _, identity := range "ifn" {
		cache := newRelationCache(nil)
		if err := cache.Update(makeRelMsg(700, "public", "users", testColumn{flags: 1, name: "id", dataType: pgtype.Int4OID})); err != nil {
			t.Fatal(err)
		}
		msg.ReplicaIdentity = uint8(identity)
		if err := cache.Update(msg); !errors.Is(err, errReplicaIdentity) {
			t.Errorf("%c: err = %v; want errReplicaIdentity", identity, err)
		}
		if _, ok := cache.Get(700); ok {
			t.Errorf("%c: the table is still decoded", identity)
		}
	}
}
