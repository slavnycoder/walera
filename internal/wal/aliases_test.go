package wal

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/rs/zerolog"
)

func TestAliases_Validate(t *testing.T) {
	for name, tc := range map[string]struct {
		aliases Aliases
		want    string // "" for valid
	}{
		"none":            {nil, ""},
		"ordinary":        {Aliases{"public.shop_order": "orders", "public.Order": "orders2"}, ""},
		"swapped":         {Aliases{"public.a": "b", "public.b": "a"}, ""},
		"own name":        {Aliases{"public.orders": "orders"}, ""},
		"64 characters":   {Aliases{"public.a": strings.Repeat("a", 64)}, ""},
		"65 characters":   {Aliases{"public.a": strings.Repeat("a", 65)}, `the alias of "public.a" must match`},
		"upper case":      {Aliases{"public.a": "Orders"}, `the alias of "public.a" must match`},
		"empty":           {Aliases{"public.a": ""}, `the alias of "public.a" must match`},
		"no schema":       {Aliases{"shop_order": "orders"}, `key "shop_order" must be`},
		"no table":        {Aliases{"public.": "orders"}, `key "public." must be`},
		"another schema":  {Aliases{"billing.orders": "orders"}, `key "billing.orders" must be`},
		"setting below":   {Aliases{"auth_ttl": "60s"}, "above [aliases]"},
		"used by another": {Aliases{"public.a": "x", "public.b": "x"}, `"public.a" and "public.b" have the same alias`},
	} {
		cfg := Config{PublicationName: "walera_pub", Aliases: tc.aliases}
		err := cfg.Validate()
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("%s: err = %v; want %q", name, err, tc.want)
		}
	}
}

func TestAliases_Hides(t *testing.T) {
	a := Aliases{"public.shop_order": "orders", "public.a": "b", "public.b": "a", "public.same": "same"}
	for name, want := range map[string]bool{
		"shop_order": true, "orders": false, "a": false, "b": false, "same": false, "other": false,
	} {
		if got := a.Hides(name); got != want {
			t.Errorf("Hides(%q) = %v; want %v", name, got, want)
		}
	}
}

func TestAliases_CheckTables(t *testing.T) {
	a := Aliases{"public.shop_order": "orders", "public.Item": "items"}
	for name, tc := range map[string]struct {
		published []string
		want      []string
	}{
		"all there":        {[]string{"public.shop_order", "public.Item", "public.tags", "billing.orders"}, nil},
		"not published":    {[]string{"public.Item"}, []string{`"public.shop_order" is not in the publication`}},
		"another case":     {[]string{"public.shop_order", "public.item"}, []string{`"public.Item" is not in the publication`}},
		"name taken":       {[]string{"public.shop_order", "public.Item", "public.orders"}, []string{`"public.orders" is published under its own name`}},
		"both at once":     {[]string{"public.shop_order", "public.items"}, []string{`"public.Item" is not`, `"public.items" is published`}},
		"none has aliases": {nil, []string{`"public.shop_order" is not`, `"public.Item" is not`}},
	} {
		err := a.CheckTables(tc.published)
		if (err == nil) != (len(tc.want) == 0) {
			t.Errorf("%s: err = %v; want %q", name, err, tc.want)
		}
		for _, want := range tc.want {
			if err != nil && !strings.Contains(err.Error(), want) {
				t.Errorf("%s: err = %v; want %q", name, err, want)
			}
		}
	}
	if err := (Aliases)(nil).CheckTables([]string{"public.a"}); err != nil {
		t.Errorf("no aliases: %v", err)
	}
}

// orders joins the publication without an alias, then tags is renamed to orders.
func TestReader_Aliases(t *testing.T) {
	var msgs []pgproto3.BackendMessage
	columns := []testColumn{{flags: 1, name: "id", dataType: pgtype.Int4OID}, {name: "note", dataType: pgtype.TextOID}}
	for _, msg := range [][]byte{
		encodeRelationMsg(1, "public", "shop_order", columns),
		encodeRelationMsg(2, "public", "orders", columns),
		encodeRelationMsg(3, "public", "tags", columns),
		encodeRelationMsg(4, "billing", "orders", columns),
		encodeRelationMsg(5, "public", "a", columns),
		encodeRelationMsg(6, "public", "b", columns),
		encodeBeginMsg(7, 100),
		encodeInsertMsg(1, []string{"1", "x"}),
		encodeUpdateMsg(1, []string{"1", "y"}),
		encodeDeleteMsg(1, []string{"1", "y"}),
		encodeInsertMsg(2, []string{"1", "secret"}),
		encodeInsertMsg(3, []string{"5", "z"}),
		encodeInsertMsg(4, []string{"6", "z"}),
		encodeInsertMsg(5, []string{"7", "z"}),
		encodeInsertMsg(6, []string{"8", "z"}),
		encodeInsertMsg(1, []string{"secret", "z"}), // not an integer
		encodeRelationMsg(3, "public", "orders", columns),
		encodeInsertMsg(3, []string{"9", "secret"}),
		encodeCommitMsg(100),
	} {
		msgs = append(msgs, buildXLogData(msg))
	}
	var log bytes.Buffer
	r := newReaderForTest(newFakeConnWithError(msgs, len(msgs), io.EOF), zerolog.New(&log))
	r.cfg.Aliases = Aliases{"public.shop_order": "orders", "public.a": "b", "public.b": "a"}
	if err := r.runLoop(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	var got []string
	for _, ch := range (<-r.txCh).Changes {
		s := string(ch.Op) + " " + ch.Key()
		if ch.Undecoded {
			s += " (undecoded)"
		}
		got = append(got, s)
	}
	want := "insert public.orders:1, update public.orders:1, delete public.orders:1, insert public.tags:5, " +
		"insert billing.orders:6, insert public.b:7, insert public.a:8, insert public.orders:secret (undecoded)"
	if s := strings.Join(got, ", "); s != want {
		t.Errorf("changes: %s\nwant:    %s", s, want)
	}
	// An undecodable row names the real table: the operator looks for it in the database.
	for _, want := range []string{`"level":"error"`, `"table":"public.orders"`, "alias of another table", "change skipped", "insert public.shop_order"} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("log = %s; want %s", &log, want)
		}
	}
	if strings.Contains(log.String(), "secret") {
		t.Errorf("row data in the log: %s", &log)
	}
}
