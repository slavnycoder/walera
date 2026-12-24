package wal

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestMapValue(t *testing.T) {

	type testCase struct {
		name   string
		oid    uint32
		raw    []byte
		isNull bool
		want   any

		wantErr bool
	}

	cases := []testCase{

		{name: "null_int4", oid: pgtype.Int4OID, raw: []byte("42"), isNull: true, want: nil},
		{name: "null_text", oid: pgtype.TextOID, raw: []byte("hello"), isNull: true, want: nil},
		{name: "null_bytea", oid: pgtype.ByteaOID, raw: []byte(`\x48656c6c6f`), isNull: true, want: nil},
		{name: "null_jsonb", oid: pgtype.JSONBOID, raw: []byte(`{"a":1}`), isNull: true, want: nil},
		{name: "null_unknown", oid: 99999, raw: []byte("whatever"), isNull: true, want: nil},

		{name: "int2_pos", oid: pgtype.Int2OID, raw: []byte("32767"), want: 32767},
		{name: "int2_neg", oid: pgtype.Int2OID, raw: []byte("-32768"), want: -32768},
		{name: "int2_zero", oid: pgtype.Int2OID, raw: []byte("0"), want: 0},

		{name: "int4_pos", oid: pgtype.Int4OID, raw: []byte("42"), want: 42},
		{name: "int4_neg", oid: pgtype.Int4OID, raw: []byte("-1"), want: -1},
		{name: "int4_max", oid: pgtype.Int4OID, raw: []byte("2147483647"), want: 2147483647},

		{name: "int8_max", oid: pgtype.Int8OID, raw: []byte("9223372036854775807"), want: "9223372036854775807"},
		{name: "int8_min", oid: pgtype.Int8OID, raw: []byte("-9223372036854775808"), want: "-9223372036854775808"},
		{name: "int8_small", oid: pgtype.Int8OID, raw: []byte("1"), want: "1"},

		{name: "float4_pi", oid: pgtype.Float4OID, raw: []byte("3.14"), want: 3.14},
		{name: "float8_e", oid: pgtype.Float8OID, raw: []byte("2.718281828"), want: 2.718281828},
		{name: "float8_neg", oid: pgtype.Float8OID, raw: []byte("-1.5"), want: -1.5},
		{name: "float4_nan", oid: pgtype.Float4OID, raw: []byte("NaN"), want: "NaN"},
		{name: "float8_nan", oid: pgtype.Float8OID, raw: []byte("NaN"), want: "NaN"},
		{name: "float8_inf", oid: pgtype.Float8OID, raw: []byte("Infinity"), want: "Infinity"},
		{name: "float8_neg_inf", oid: pgtype.Float8OID, raw: []byte("-Infinity"), want: "-Infinity"},
		{name: "float8_array_nonfinite", oid: pgtype.Float8ArrayOID, raw: []byte("{1.5,NaN,-Infinity}"), want: []any{1.5, "NaN", "-Infinity"}},

		{name: "bool_true", oid: pgtype.BoolOID, raw: []byte("t"), want: true},
		{name: "bool_false", oid: pgtype.BoolOID, raw: []byte("f"), want: false},

		{name: "text_hello", oid: pgtype.TextOID, raw: []byte("hello"), want: "hello"},
		{name: "text_empty", oid: pgtype.TextOID, raw: []byte(""), want: ""},
		{name: "text_multibyte", oid: pgtype.TextOID, raw: []byte("日本語"), want: "日本語"},
		{name: "varchar_hello", oid: pgtype.VarcharOID, raw: []byte("world"), want: "world"},
		{name: "bpchar_padded", oid: pgtype.BPCharOID, raw: []byte("x   "), want: "x   "},

		{name: "uuid", oid: pgtype.UUIDOID, raw: []byte("550e8400-e29b-41d4-a716-446655440000"), want: "550e8400-e29b-41d4-a716-446655440000"},

		{name: "numeric_pi", oid: pgtype.NumericOID, raw: []byte("3.14159"), want: "3.14159"},
		{name: "numeric_large", oid: pgtype.NumericOID, raw: []byte("99999999999999999999999.9999"), want: "99999999999999999999999.9999"},

		{name: "timestamp_naive_utc",
			oid:  pgtype.TimestampOID,
			raw:  []byte("2026-05-14 10:23:45.123456"),
			want: "2026-05-14T10:23:45.123456Z",
		},
		{name: "timestamp_no_frac",
			oid:  pgtype.TimestampOID,
			raw:  []byte("2026-05-14 10:23:45"),
			want: "2026-05-14T10:23:45Z",
		},

		{name: "timestamptz_utc", oid: pgtype.TimestamptzOID, raw: []byte("2026-05-14 08:23:45+00"), want: "2026-05-14T08:23:45Z"},
		{name: "timestamptz_frac", oid: pgtype.TimestamptzOID, raw: []byte("2026-05-14 08:23:45.123456+00"), want: "2026-05-14T08:23:45.123456Z"},
		{name: "timestamptz_frac_offset", oid: pgtype.TimestamptzOID, raw: []byte("2026-05-14 10:23:45.123+02"), want: "2026-05-14T08:23:45.123Z"},
		{name: "timestamptz_neg_offset", oid: pgtype.TimestamptzOID, raw: []byte("2026-05-14 10:23:45-05"), want: "2026-05-14T15:23:45Z"},

		{name: "timestamp_infinity", oid: pgtype.TimestampOID, raw: []byte("infinity"), want: "infinity"},
		{name: "timestamp_neg_infinity", oid: pgtype.TimestampOID, raw: []byte("-infinity"), want: "-infinity"},
		{name: "timestamptz_infinity", oid: pgtype.TimestamptzOID, raw: []byte("infinity"), want: "infinity"},
		{name: "timestamptz_neg_infinity", oid: pgtype.TimestamptzOID, raw: []byte("-infinity"), want: "-infinity"},

		{name: "date", oid: pgtype.DateOID, raw: []byte("2026-05-14"), want: "2026-05-14"},
		{name: "date_infinity", oid: pgtype.DateOID, raw: []byte("infinity"), want: "infinity"},
		{name: "interval_neg_infinity", oid: pgtype.IntervalOID, raw: []byte("-infinity"), want: "-infinity"},

		{name: "time_plain", oid: pgtype.TimeOID, raw: []byte("10:23:45"), want: "10:23:45"},
		{name: "time_frac", oid: pgtype.TimeOID, raw: []byte("10:23:45.123456"), want: "10:23:45.123456"},

		{name: "interval_iso", oid: pgtype.IntervalOID, raw: []byte("P1Y2M-3DT-4H-5M-6.7S"), want: "P1Y2M-3DT-4H-5M-6.7S"},

		{name: "json_object", oid: pgtype.JSONOID, raw: []byte(`{"a":1}`), want: json.RawMessage(`{"a":1}`)},
		{name: "jsonb_object", oid: pgtype.JSONBOID, raw: []byte(`{"a":1}`), want: json.RawMessage(`{"a":1}`)},
		{name: "jsonb_unicode", oid: pgtype.JSONBOID, raw: []byte(`{"msg":"こんにちは"}`), want: json.RawMessage(`{"msg":"こんにちは"}`)},
		{name: "jsonb_array", oid: pgtype.JSONBOID, raw: []byte(`[1,2,3]`), want: json.RawMessage(`[1,2,3]`)},
		{name: "jsonb_null", oid: pgtype.JSONBOID, raw: []byte(`null`), want: json.RawMessage(`null`)},

		{name: "bytea_hello", oid: pgtype.ByteaOID, raw: []byte(`\x48656c6c6f`), want: "SGVsbG8="},
		{name: "bytea_null_bytes", oid: pgtype.ByteaOID, raw: []byte(`\x004865006c006c006f00`), want: "AEhlAGwAbABvAA=="},
		{name: "bytea_empty", oid: pgtype.ByteaOID, raw: []byte(`\x`), want: ""},

		{name: "inet", oid: pgtype.InetOID, raw: []byte("192.168.1.1"), want: "192.168.1.1"},
		{name: "cidr", oid: pgtype.CIDROID, raw: []byte("192.168.0.0/24"), want: "192.168.0.0/24"},

		{name: "int4_array_123", oid: pgtype.Int4ArrayOID, raw: []byte("{1,2,3}"), want: []any{1, 2, 3}},
		{name: "int4_array_empty", oid: pgtype.Int4ArrayOID, raw: []byte("{}"), want: []any{}},
		{name: "int4_array_null_elem", oid: pgtype.Int4ArrayOID, raw: []byte("{1,NULL,3}"), want: []any{1, nil, 3}},

		{name: "text_array_simple", oid: pgtype.TextArrayOID, raw: []byte("{foo,bar}"), want: []any{"foo", "bar"}},
		{name: "text_array_quoted_comma", oid: pgtype.TextArrayOID, raw: []byte(`{"a,b","c"}`), want: []any{"a,b", "c"}},
		{name: "text_array_null_string", oid: pgtype.TextArrayOID, raw: []byte(`{"NULL",NULL,"q\"\\",""}`), want: []any{"NULL", nil, `q"\`, ""}},
		{name: "text_array_unicode", oid: pgtype.TextArrayOID, raw: []byte("{hello,世界}"), want: []any{"hello", "世界"}},

		{name: "int8_array", oid: pgtype.Int8ArrayOID, raw: []byte("{1,2,9223372036854775807}"), want: []any{"1", "2", "9223372036854775807"}},

		{name: "bool_array", oid: pgtype.BoolArrayOID, raw: []byte("{t,f,t}"), want: []any{true, false, true}},

		{name: "uuid_array", oid: pgtype.UUIDArrayOID, raw: []byte("{550e8400-e29b-41d4-a716-446655440000,6ba7b810-9dad-11d1-80b4-00c04fd430c8}"),
			want: []any{"550e8400-e29b-41d4-a716-446655440000", "6ba7b810-9dad-11d1-80b4-00c04fd430c8"},
		},

		{name: "multidim_array", oid: pgtype.Int4ArrayOID, raw: []byte("{{1,2},{3,4}}"), want: "{{1,2},{3,4}}"},

		{name: "unknown_oid", oid: 99999, raw: []byte("rawtext"), want: "rawtext"},
		{name: "unknown_oid_empty", oid: 88888, raw: []byte(""), want: ""},

		{name: "int4_bad", oid: pgtype.Int4OID, raw: []byte("notanint"), wantErr: true},
		{name: "float8_bad", oid: pgtype.Float8OID, raw: []byte("notafloat"), wantErr: true},
		{name: "bool_bad", oid: pgtype.BoolOID, raw: []byte("maybe"), wantErr: true},
		{name: "jsonb_invalid", oid: pgtype.JSONBOID, raw: []byte("{broken"), wantErr: true},
		{name: "bytea_no_prefix", oid: pgtype.ByteaOID, raw: []byte("48656c6c6f"), wantErr: true},
		{name: "bytea_bad_hex", oid: pgtype.ByteaOID, raw: []byte(`\xZZZZ`), wantErr: true},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			got, err := mapValue(tc.oid, tc.raw, tc.isNull)
			if tc.wantErr {
				if err == nil {
					t.Errorf("expected error, got nil (value=%v)", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			assertDeepEqual(t, tc.want, got)
		})
	}
}

// The errors are logged, and row data never is.
func TestMapValueErrorsDoNotQuoteTheValue(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		oid  uint32
		raw  string
	}{
		{"int", pgtype.Int4OID, "s3cret"},
		{"float", pgtype.Float8OID, "s3cret"},
		{"bool", pgtype.BoolOID, "s3cret"},
		{"timestamp", pgtype.TimestampOID, "s3cret"},
		{"timestamptz", pgtype.TimestamptzOID, "s3cret"},
		{"json", pgtype.JSONBOID, "{s3cret"},
		{"bytea_prefix", pgtype.ByteaOID, "s3cret"},
		{"bytea_hex", pgtype.ByteaOID, `\xs3cret`},
		{"array", pgtype.Int4ArrayOID, "{1,s3cret}"},
		{"array_malformed", pgtype.TextArrayOID, "{1}s3cret"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := mapValue(tc.oid, []byte(tc.raw), false)
			if err == nil {
				t.Fatal("no error")
			}
			if msg := err.Error(); strings.Contains(msg, "s3cret") || strings.Contains(msg, "'s'") {
				t.Errorf("error quotes the value: %s", msg)
			}
		})
	}
}

func TestMapValueNullVariants(t *testing.T) {
	t.Parallel()
	oids := []uint32{pgtype.Int4OID, pgtype.TextOID, pgtype.JSONBOID, pgtype.ByteaOID, pgtype.TimestamptzOID, 99999}
	for _, oid := range oids {
		oid := oid
		got, err := mapValue(oid, []byte("anything"), true)
		if err != nil {
			t.Errorf("OID %d: unexpected error: %v", oid, err)
		}
		if got != nil {
			t.Errorf("OID %d: expected nil for NULL, got %v (%T)", oid, got, got)
		}
	}
}

func TestMapValueMultidimArrayFallback(t *testing.T) {
	t.Parallel()
	raw := "{{1,2},{3,4}}"
	got, err := mapValue(pgtype.Int4ArrayOID, []byte(raw), false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != raw {
		t.Errorf("multidim array: got %q, want raw text passthrough %q", got, raw)
	}
}

func TestMapValueJSONBInlineNotString(t *testing.T) {
	t.Parallel()
	got, err := mapValue(pgtype.JSONBOID, []byte(`{"a":1}`), false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := got.(json.RawMessage); !ok {
		t.Errorf("expected json.RawMessage, got %T", got)
	}

	outer := struct {
		V any `json:"v"`
	}{V: got}
	b, err := json.Marshal(outer)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	want := `{"v":{"a":1}}`
	if string(b) != want {
		t.Errorf("got %s, want %s", b, want)
	}
}

func TestMapValueInt8AlwaysString(t *testing.T) {
	t.Parallel()
	cases := []string{"1", "0", "-1", "9223372036854775807", "-9223372036854775808"}
	for _, raw := range cases {
		got, err := mapValue(pgtype.Int8OID, []byte(raw), false)
		if err != nil {
			t.Errorf("int8 %q: unexpected error: %v", raw, err)
			continue
		}
		if _, ok := got.(string); !ok {
			t.Errorf("int8 %q: expected string, got %T = %v", raw, got, got)
		}
		if got.(string) != raw {
			t.Errorf("int8 %q: got %q, want %q", raw, got.(string), raw)
		}
	}
}

func TestMapValueNumericAlwaysString(t *testing.T) {
	t.Parallel()
	raw := "99999999999999999999999.9999"
	got, err := mapValue(pgtype.NumericOID, []byte(raw), false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := got.(string); !ok {
		t.Errorf("expected string, got %T", got)
	}
}

func TestChangeKey(t *testing.T) {
	t.Parallel()
	cases := []struct {
		schema, table, pk string
		want              string
	}{
		{"public", "users", "42", "public.users:42"},
		{"app", "orders", "abc-123", "app.orders:abc-123"},
		{"public", "events", "550e8400-e29b-41d4-a716-446655440000",
			"public.events:550e8400-e29b-41d4-a716-446655440000"},
	}
	for _, tc := range cases {
		c := Change{Schema: tc.schema, Table: tc.table, PK: tc.pk}
		if got := c.Key(); got != tc.want {
			t.Errorf("Key(): got %q, want %q", got, tc.want)
		}
	}
}

func assertDeepEqual(t *testing.T, want, got any) {
	t.Helper()

	wantJSON, err1 := json.Marshal(want)
	gotJSON, err2 := json.Marshal(got)
	if err1 != nil || err2 != nil {

		if want != got {
			t.Errorf("want %v (%T), got %v (%T)", want, want, got, got)
		}
		return
	}
	if string(wantJSON) != string(gotJSON) {
		t.Errorf("want %s, got %s", wantJSON, gotJSON)
	}
}
