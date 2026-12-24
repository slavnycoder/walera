package wal

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

var arrayElementOID = map[uint32]uint32{
	pgtype.Int2ArrayOID:    pgtype.Int2OID,
	pgtype.Int4ArrayOID:    pgtype.Int4OID,
	pgtype.Int8ArrayOID:    pgtype.Int8OID,
	pgtype.TextArrayOID:    pgtype.TextOID,
	pgtype.VarcharArrayOID: pgtype.VarcharOID,
	pgtype.BPCharArrayOID:  pgtype.BPCharOID,
	pgtype.Float4ArrayOID:  pgtype.Float4OID,
	pgtype.Float8ArrayOID:  pgtype.Float8OID,
	pgtype.BoolArrayOID:    pgtype.BoolOID,
	pgtype.UUIDArrayOID:    pgtype.UUIDOID,
	pgtype.NumericArrayOID: pgtype.NumericOID,
}

// sessionSettings make pgoutput print values the way mapValue reads them, whatever
// the database, the role or WALERA_DATABASE_URL sets. client_min_messages lets
// runLoop see the warning about a missing publication. wal_sender_timeout bounds
// PostgreSQL's silence: decoding a large transaction, it looks for our requests at
// least every half of it (see maxSilentIntervals). lock_timeout would cut off the
// wait for open transactions when the slot is created.
const sessionSettings = `SET datestyle = 'ISO';
SET intervalstyle = 'iso_8601';
SET timezone = 'UTC';
SET bytea_output = 'hex';
SET extra_float_digits = 1;
SET client_min_messages = 'warning';
SET wal_sender_timeout = '60s';
SET lock_timeout = 0;`

// mapValue's errors are logged, so they never carry the value, nor wrap an
// error that quotes it.
func mapValue(oid uint32, raw []byte, isNull bool) (any, error) {
	if isNull {
		return nil, nil
	}

	s := string(raw)

	if elemOID, ok := arrayElementOID[oid]; ok {
		return parseArray(s, elemOID)
	}

	switch oid {
	case pgtype.Int2OID, pgtype.Int4OID:
		n, err := strconv.Atoi(s)
		if err != nil {
			return nil, fmt.Errorf("wal: OID %d: not an integer", oid)
		}
		return n, nil

	case pgtype.Float4OID, pgtype.Float8OID:
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, fmt.Errorf("wal: OID %d: not a float", oid)
		}
		// JSON has no such numbers; to_json sends them as strings too.
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return s, nil
		}
		return f, nil

	case pgtype.BoolOID:
		switch s {
		case "t":
			return true, nil
		case "f":
			return false, nil
		default:
			return nil, errors.New("wal: OID 16 (bool): unexpected value")
		}

	case pgtype.TimestampOID:
		return parseTimestamp(time.DateTime, s)

	case pgtype.TimestamptzOID:
		return parseTimestamp(time.DateTime+"Z07", s)

	case pgtype.JSONBOID, pgtype.JSONOID:
		if !json.Valid(raw) {
			return nil, fmt.Errorf("wal: OID %d (json/jsonb): invalid JSON", oid)
		}
		return json.RawMessage(raw), nil

	case pgtype.ByteaOID:
		const maxByteaSize = 64 * 1024 * 1024
		if !strings.HasPrefix(s, `\x`) {
			return nil, errors.New("wal: OID 17 (bytea): expected \\x prefix")
		}
		hexStr := s[2:]
		if len(hexStr)/2 > maxByteaSize {
			return nil, fmt.Errorf("wal: OID 17 (bytea): payload exceeds 64 MiB limit")
		}
		decoded, err := hex.DecodeString(hexStr)
		if err != nil {
			return nil, errors.New("wal: OID 17 (bytea): invalid hex")
		}
		return base64.StdEncoding.EncodeToString(decoded), nil

	default: // also int8 and numeric: as JSON numbers they would lose digits
		return s, nil
	}
}

// parseTimestamp passes on as text what RFC 3339 cannot express: the infinities,
// years BC and years after 9999. It drops the parse error: it quotes the value.
func parseTimestamp(layout, s string) (any, error) {
	if s == "infinity" || s == "-infinity" || strings.HasSuffix(s, " BC") || strings.IndexByte(s, '-') > len("9999") {
		return s, nil
	}
	t, err := time.Parse(layout, s)
	if err != nil {
		return nil, errors.New("wal: unrecognized timestamp format")
	}
	return t.UTC().Format(time.RFC3339Nano), nil
}

// parseArray decodes a one-dimensional array; others stay text.
func parseArray(s string, elemOID uint32) (any, error) {
	if !strings.HasPrefix(s, "{") || strings.HasPrefix(s, "{{") {
		return s, nil
	}
	// As text[] whatever the element type: mapValue reads the elements.
	var elems []pgtype.Text
	err := pgtype.NewMap().Scan(pgtype.TextArrayOID, pgtype.TextFormatCode, []byte(s), &elems)
	if err != nil {
		return nil, errors.New("wal: malformed array")
	}
	result := make([]any, len(elems))
	for i, elem := range elems {
		v, err := mapValue(elemOID, []byte(elem.String), !elem.Valid)
		if err != nil {
			return nil, fmt.Errorf("wal: parse array element: %w", err)
		}
		result[i] = v
	}
	return result, nil
}
