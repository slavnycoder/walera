package auth

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/walera/walera/internal/wal"
)

func TestWhitelist_Filter(t *testing.T) {
	t.Parallel()
	parsed, err := ParseWhitelist([]byte(`{"user_id":"u1","tables":{"users":["id","name"],"keys":[]}}`))
	if err != nil {
		t.Fatal(err)
	}
	grant := parsed.Grant
	type row = map[string]any
	for _, tc := range []struct {
		name     string
		table    string
		op       wal.Op
		in, want row
		drop     bool
	}{
		{"insert", "users", wal.OpInsert, row{"id": "42", "name": "Alice", "secret": "s"}, row{"id": "42", "name": "Alice"}, false},
		{"insert_primary_key_always_visible", "keys", wal.OpInsert, row{"id": "42", "secret": "s"}, row{"id": "42"}, false},
		{"update", "users", wal.OpUpdate, row{"id": "42", "name": "Alice", "secret": "s"}, row{"id": "42", "name": "Alice"}, false},
		{"update_of_hidden_columns", "users", wal.OpUpdate, row{"id": "42", "secret": "s"}, nil, true},
		{"delete", "users", wal.OpDelete, nil, nil, false},
		{"unknown_op", "users", "merge", row{"id": "42", "name": "Alice"}, nil, true},
		{"insert_other_table", "orders", wal.OpInsert, row{"id": "42", "name": "Alice"}, nil, true},
		{"update_other_table", "orders", wal.OpUpdate, row{"id": "42", "name": "Alice"}, nil, true},
		{"delete_other_table", "orders", wal.OpDelete, nil, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			out, drop := grant.Filter(wal.Change{Schema: "public", Table: tc.table, Op: tc.op, PK: "42", PKCol: "id", Data: tc.in})
			var want wal.Change // nothing of a dropped change may leak
			if !tc.drop {
				want = wal.Change{Schema: "public", Table: tc.table, Op: tc.op, PK: "42", PKCol: "id", Data: tc.want}
			}
			if drop != tc.drop || !reflect.DeepEqual(out, want) {
				t.Errorf("Filter = %+v, %v; want %+v, %v", out, drop, want, tc.drop)
			}
		})
	}
}

func TestParseWhitelist(t *testing.T) {
	t.Parallel()
	got, err := ParseWhitelist([]byte(`{"user_id":"u1","roots":["legacy"],"tables":{"users":["id","name"]},"ttl_seconds":60,"expires_at":0,"initial_data":{"foo":1}}`))
	want := &Whitelist{
		UserID: "u1",
		Grant: &Grant{
			Tables:  map[string]map[string]struct{}{"users": {"id": {}, "name": {}}},
			key:     `{"users":{"id":{},"name":{}}}`,
			columns: map[string]string{"users": `{"id":{},"name":{}}`},
		},
		TTLSeconds:  60,
		InitialData: []byte(`{"foo":1}`),
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("ParseWhitelist = %+v, %v; want %+v", got, err, want)
	}
}

func TestParseWhitelist_SharesGrant(t *testing.T) {
	t.Parallel()
	a, errA := ParseWhitelist([]byte(`{"user_id":"u1","tables":{"users":["id"]}}`))
	b, errB := ParseWhitelist([]byte(`{"user_id":"u2","tables":{"users":["id"]}}`))
	if errA != nil || errB != nil {
		t.Fatal(errA, errB)
	}
	if a.Grant != b.Grant || a.UserID != "u1" || b.UserID != "u2" {
		t.Errorf("%+v and %+v; want one grant and two users", a, b)
	}
}

// Anything but Unix seconds is refused: some would never end a stream, a
// duration would end each one at once.
func TestParseWhitelist_ExpiresAt(t *testing.T) {
	t.Parallel()
	year := int64(365 * 24 * 60 * 60)
	now := time.Now().Unix()
	for _, at := range []int64{now + year, now - year} {
		got, err := ParseWhitelist(fmt.Appendf(nil, `{"user_id":"u1","expires_at":%d}`, at))
		if err != nil || got.ExpiresAt != at {
			t.Errorf("a year from now: %+v, %v; want %d", got, err, at)
		}
	}
	for _, value := range []string{
		"1", "-1", "3600", "-62135596800", "-9223372036854775808", // the fourth is Go's zero time
		fmt.Sprint(now + year + 2*24*60*60), fmt.Sprint(now - year - 2*24*60*60), "1766500000000",
		"9223372036854775807", "99999999999999999999", "1766500000.5", `"2026-12-24"`,
	} {
		if got, err := ParseWhitelist([]byte(`{"user_id":"u1","expires_at":` + value + `}`)); err == nil {
			t.Errorf("%s: ExpiresAt = %d; want an error", value, got.ExpiresAt)
		}
	}
}

// The error goes to the log: it must say what to look at, and quote nothing.
func TestParseWhitelist_WrongTables(t *testing.T) {
	t.Parallel()
	for _, tables := range []string{`"secret"`, `["secret"]`, `{"users":"secret"}`, `{"users":[{"secret":1}]}`} {
		_, err := ParseWhitelist([]byte(`{"user_id":"u1","tables":` + tables + `}`))
		if err == nil || !strings.Contains(err.Error(), "tables") || strings.Contains(err.Error(), "secret") {
			t.Errorf("%s: %v; want an error that names tables and hides the value", tables, err)
		}
	}
}

func TestWhitelist_Key(t *testing.T) {
	t.Parallel()
	key := func(tables string) string {
		m, err := ParseWhitelist([]byte(`{"user_id":"u","tables":` + tables + `}`))
		if err != nil {
			t.Fatal(err)
		}
		return m.Grant.Key()
	}
	if a, b := key(`{"a":["1","2","3","4","5","6"],"b":["z"]}`), key(`{"b":["z"],"a":["6","5","4","3","2","1","2"]}`); a != b {
		t.Errorf("the backend's order changes the key: %s, %s", a, b)
	}
	seen := map[string]string{}
	for _, tables := range []string{
		`{}`, `{"a":[]}`, `{"a":["x"]}`, `{"a":["x","y"]}`, `{"a":["x,y"]}`, `{"a":["x\",\"y"]}`,
		`{"a":["x"],"b":["y"]}`, `{"a":["y"],"b":["x"]}`, `{"a":["x"],"b":[]}`, `{"b":["x"]}`,
	} {
		k := key(tables)
		if other, ok := seen[k]; ok {
			t.Errorf("%s and %s have the same key %s", tables, other, k)
		}
		seen[k] = tables
	}
}

// The router must learn of it even when nothing is left to show.
func TestWhitelist_Filter_Undecoded(t *testing.T) {
	t.Parallel()
	grant := &Grant{Tables: map[string]map[string]struct{}{"users": {}}}
	for _, op := range []wal.Op{wal.OpInsert, wal.OpUpdate} {
		c := wal.Change{Schema: "public", Table: "users", Op: op, PK: "42", PKCol: "id", Undecoded: true}
		if out, drop := grant.Filter(c); drop || !reflect.DeepEqual(out, c) {
			t.Errorf("%s: Filter = %+v, %v; want the change", op, out, drop)
		}
		c.Table = "orders"
		if out, drop := grant.Filter(c); !drop || !reflect.DeepEqual(out, wal.Change{}) {
			t.Errorf("%s, table not granted: Filter = %+v, %v; want it hidden", op, out, drop)
		}
	}
}

// A backend that marshals a nil list means "nothing", not "the primary keys".
func TestParseWhitelist_NullColumns(t *testing.T) {
	t.Parallel()
	if got, err := ParseWhitelist([]byte(`{"user_id":"u1","tables":{"users":["id"],"items":null}}`)); err == nil {
		t.Errorf("ParseWhitelist = %+v; want an error", got)
	}
	got, err := ParseWhitelist([]byte(`{"user_id":"u1","tables":{"items":[]}}`))
	if err != nil || got.Grant.Tables["items"] == nil {
		t.Errorf("[]: %+v, %v; want the table without columns", got, err)
	}
}
