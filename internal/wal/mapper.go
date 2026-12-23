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

const (
	OIDInt2        uint32 = 21
	OIDInt4        uint32 = 23
	OIDInt8        uint32 = 20
	OIDFloat4      uint32 = 700
	OIDFloat8      uint32 = 701
	OIDBool        uint32 = 16
	OIDText        uint32 = 25
	OIDVarchar     uint32 = 1043
	OIDBpchar      uint32 = 1042
	OIDUUID        uint32 = 2950
	OIDTimestamp   uint32 = 1114
	OIDTimestampTZ uint32 = 1184
	OIDDate        uint32 = 1082
	OIDTime        uint32 = 1083
	OIDTimeTZ      uint32 = 1266
	OIDInterval    uint32 = 1186
	OIDJSONB       uint32 = 3802
	OIDJSON        uint32 = 114
	OIDBytea       uint32 = 17
	OIDNumeric     uint32 = 1700
	OIDInet        uint32 = 869
	OIDCidr        uint32 = 650

	OIDInt2Array    uint32 = 1005
	OIDInt4Array    uint32 = 1007
	OIDInt8Array    uint32 = 1016
	OIDTextArray    uint32 = 1009
	OIDVarcharArray uint32 = 1015
	OIDBpcharArray  uint32 = 1014
	OIDFloat4Array  uint32 = 1021
	OIDFloat8Array  uint32 = 1022
	OIDBoolArray    uint32 = 1000
	OIDUUIDArray    uint32 = 2951
	OIDNumericArray uint32 = 1231
)

var arrayElementOID = map[uint32]uint32{
	OIDInt2Array:    OIDInt2,
	OIDInt4Array:    OIDInt4,
	OIDInt8Array:    OIDInt8,
	OIDTextArray:    OIDText,
	OIDVarcharArray: OIDVarchar,
	OIDBpcharArray:  OIDBpchar,
	OIDFloat4Array:  OIDFloat4,
	OIDFloat8Array:  OIDFloat8,
	OIDBoolArray:    OIDBool,
	OIDUUIDArray:    OIDUUID,
	OIDNumericArray: OIDNumeric,
}

// sessionSettings make pgoutput print values the way mapValue reads them, whatever
// the database, the role or WALERA_DATABASE_URL sets. client_min_messages lets
// runLoop see the warning about a missing publication. wal_sender_timeout bounds
// PostgreSQL's silence: decoding a large transaction, it looks for our requests at
// least every half of it (see maxSilentIntervals).
const sessionSettings = `SET datestyle = 'ISO';
SET intervalstyle = 'iso_8601';
SET timezone = 'UTC';
SET bytea_output = 'hex';
SET extra_float_digits = 1;
SET client_min_messages = 'warning';
SET wal_sender_timeout = '60s';`

// mapValue's errors are logged, so they never carry the value, nor wrap an
// error that quotes it.
func mapValue(oid uint32, raw []byte, isNull bool) (any, error) {
	if isNull {
		return nil, nil
	}

	s := string(raw)

	switch oid {
	case OIDInt2, OIDInt4:
		n, err := strconv.Atoi(s)
		if err != nil {
			return nil, fmt.Errorf("wal: OID %d: not an integer", oid)
		}
		return n, nil

	case OIDInt8:

		return s, nil

	case OIDFloat4, OIDFloat8:
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, fmt.Errorf("wal: OID %d: not a float", oid)
		}
		// JSON has no such numbers; to_json sends them as strings too.
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return s, nil
		}
		return f, nil

	case OIDBool:
		switch s {
		case "t", "true":
			return true, nil
		case "f", "false":
			return false, nil
		default:
			return nil, errors.New("wal: OID 16 (bool): unexpected value")
		}

	case OIDText, OIDVarchar, OIDBpchar:
		return s, nil

	case OIDUUID:
		return s, nil

	case OIDNumeric:

		return s, nil

	case OIDTimestamp:
		return parseTimestamp(time.DateTime, s)

	case OIDTimestampTZ:
		return parseTimestamp(time.DateTime+"Z07", s)

	case OIDDate:

		return s, nil

	case OIDTime, OIDTimeTZ:

		return s, nil

	case OIDJSONB, OIDJSON:
		if !json.Valid(raw) {
			return nil, fmt.Errorf("wal: OID %d (json/jsonb): invalid JSON", oid)
		}

		return json.RawMessage(raw), nil

	case OIDBytea:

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

	case OIDInet, OIDCidr:
		return s, nil

	case OIDInt2Array, OIDInt4Array, OIDInt8Array, OIDTextArray, OIDVarcharArray,
		OIDBpcharArray, OIDFloat4Array, OIDFloat8Array, OIDBoolArray, OIDUUIDArray,
		OIDNumericArray:
		elemOID := arrayElementOID[oid]
		return parseArray(s, elemOID)

	default:

		return s, nil
	}
}

// parseTimestamp passes the infinities through: they have no calendar value, and
// to_json sends them as strings too. It drops the parse error: it quotes the value.
func parseTimestamp(layout, s string) (any, error) {
	if s == "infinity" || s == "-infinity" {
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
