package wal

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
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
		cfg := Defaults()
		cfg.Aliases = tc.aliases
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

// The publication changes while Walera runs: orders joins it without an alias.
func TestReader_Aliases(t *testing.T) {
	var msgs []pgproto3.BackendMessage
	columns := []testColumn{{flags: 1, name: "id", dataType: OIDInt4}, {name: "note", dataType: OIDText}}
	for _, msg := range [][]byte{
		encodeRelationMsg(1, "public", "shop_order", columns),
		encodeRelationMsg(2, "public", "orders", columns),
		encodeRelationMsg(3, "public", "tags", columns),
		encodeRelationMsg(4, "billing", "orders", columns),
		encodeBeginMsg(7, 100),
		encodeInsertMsg(1, []string{"1", "x"}),
		encodeUpdateMsg(1, []string{"1", "y"}),
		encodeDeleteMsg(1, []string{"1", "y"}),
		encodeInsertMsg(2, []string{"1", "secret"}),
		encodeInsertMsg(3, []string{"5", "z"}),
		encodeInsertMsg(4, []string{"6", "z"}),
		encodeCommitMsg(100),
	} {
		msgs = append(msgs, buildXLogData(msg))
	}
	var log bytes.Buffer
	r := newReaderForTest(newFakeConnWithError(msgs, len(msgs), io.EOF), zerolog.New(&log))
	r.cfg.Aliases = Aliases{"public.shop_order": "orders"}
	if err := r.runLoop(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	var got []string
	for _, ch := range (<-r.txCh).Changes {
		got = append(got, string(ch.Op)+" "+ch.Key())
	}
	want := "insert public.orders:1, update public.orders:1, delete public.orders:1, insert public.tags:5, insert billing.orders:6"
	if s := strings.Join(got, ", "); s != want {
		t.Errorf("changes: %s\nwant:    %s", s, want)
	}
	if s := log.String(); !strings.Contains(s, `"level":"error"`) || !strings.Contains(s, `"table":"public.orders"`) ||
		!strings.Contains(s, "alias of another table") || strings.Contains(s, "secret") {
		t.Errorf("log = %s; want an error that names public.orders and no row data", s)
	}
}

// The operator looks for the table in the database, not for its alias.
func TestReader_AliasedTableKeepsItsNameInErrors(t *testing.T) {
	var log bytes.Buffer
	r := newReaderForTest(newFakeConn(nil), zerolog.New(&log))
	txBld, cache := newTxBuilder(), newRelationCache(Aliases{"public.shop_order": "orders"})
	for _, msg := range [][]byte{
		encodeRelationMsg(1, "public", "shop_order", []testColumn{{flags: 1, name: "id", dataType: OIDInt4}, {name: "at", dataType: OIDTimestampTZ}}),
		encodeBeginMsg(7, 100),
		encodeInsertMsg(1, []string{"1", "not a time"}),
	} {
		if err := r.processWALMessage(context.Background(), msg, txBld, cache); err != nil {
			t.Fatal(err)
		}
	}
	if !strings.Contains(log.String(), "public.shop_order") {
		t.Errorf("log = %s; want the real table name", log.String())
	}
}
