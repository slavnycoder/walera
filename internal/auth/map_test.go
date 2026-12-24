package auth

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/walera/walera/internal/wal"
)

func TestWhitelist_Filter(t *testing.T) {
	t.Parallel()
	grant, err := ParseWhitelist([]byte(`{"user_id":"u1","tables":{"users":["id","name"],"keys":[]}}`))
	if err != nil {
		t.Fatal(err)
	}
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
	got, err := ParseWhitelist([]byte(`{"user_id":"u1","roots":["legacy"],"tables":{"users":["id","name"]},"ttl_seconds":60,"initial_data":{"foo":1}}`))
	want := &Whitelist{
		UserID:      "u1",
		Tables:      map[string]map[string]struct{}{"users": {"id": {}, "name": {}}},
		TTLSeconds:  60,
		InitialData: []byte(`{"foo":1}`),
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("ParseWhitelist = %+v, %v; want %+v", got, err, want)
	}
}

func TestParseWhitelist_ExpiresAt(t *testing.T) {
	t.Parallel()
	for _, body := range []string{`{"user_id":"u1"}`, `{"user_id":"u1","expires_at":0}`} {
		if got, err := ParseWhitelist([]byte(body)); err != nil || !got.ExpiresAt.IsZero() {
			t.Errorf("%s: %+v, %v; want no end", body, got, err)
		}
	}
	at := time.Now().Add(365 * 24 * time.Hour).Unix()
	got, err := ParseWhitelist(fmt.Appendf(nil, `{"user_id":"u1","expires_at":%d}`, at))
	if err != nil || got.ExpiresAt.Unix() != at {
		t.Errorf("a year away: %+v, %v; want %d", got, err, at)
	}
}

// An absurd number is refused or already past, never "no end".
func TestParseWhitelist_ExpiresAtFailsClosed(t *testing.T) {
	t.Parallel()
	for _, value := range []string{
		"-1", "-62135596800", "-9223372036854775808", // the second is Go's zero time
		strconv.FormatInt(time.Now().Add(367*24*time.Hour).Unix(), 10),
		"1766500000000", "9223372036854775807", "99999999999999999999", "1766500000.5",
	} {
		got, err := ParseWhitelist([]byte(`{"user_id":"u1","expires_at":` + value + `}`))
		if err == nil && (got.ExpiresAt.IsZero() || time.Until(got.ExpiresAt) > 0) {
			t.Errorf("%s: ExpiresAt = %v; want an error or the past", value, got.ExpiresAt)
		}
		if err != nil && strings.Contains(err.Error(), value) {
			t.Errorf("%s: error quotes the value: %v", value, err)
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
		return m.Key()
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
