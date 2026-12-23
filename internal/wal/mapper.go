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

// sessionParams make pgoutput print values the way mapValue reads them, whatever
// the database or WALERA_DATABASE_URL sets.
var sessionParams = map[string]string{
	"datestyle":          "ISO",
	"intervalstyle":      "iso_8601",
	"timezone":           "UTC",
	"bytea_output":       "hex",
	"extra_float_digits": "1", // shortest exact output
}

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
		if isInfinity(s) {
			return s, nil
		}
		t, err := parseTimestamp(time.DateTime, s)
		if err != nil {
			return nil, fmt.Errorf("wal: OID 1114 (timestamp): %w", err)
		}
		return t, nil

	case OIDTimestampTZ:
		if isInfinity(s) {
			return s, nil
		}
		t, err := parseTimestamp(time.DateTime+"Z07", s)
		if err != nil {
			return nil, fmt.Errorf("wal: OID 1184 (timestamptz): %w", err)
		}
		return t, nil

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

// isInfinity reports a timestamp without a calendar value; to_json sends these
// as strings too.
func isInfinity(s string) bool { return s == "infinity" || s == "-infinity" }

// parseTimestamp drops the parse error: it quotes the value.
func parseTimestamp(layout, s string) (string, error) {
	t, err := time.Parse(layout, s)
	if err != nil {
		return "", errors.New("unrecognized format")
	}
	return t.UTC().Format(time.RFC3339Nano), nil
}

func parseArray(s string, elemOID uint32) (any, error) {
	s = strings.TrimSpace(s)
	if len(s) < 2 || s[0] != '{' || s[len(s)-1] != '}' {

		return s, nil
	}
	inner := s[1 : len(s)-1]

	trimmed := strings.TrimSpace(inner)
	if strings.HasPrefix(trimmed, "{") {

		return s, nil
	}

	if trimmed == "" {
		return []any{}, nil
	}

	elems, err := splitArrayElements(inner)
	if err != nil {
		return nil, fmt.Errorf("wal: parse array: %w", err)
	}

	result := make([]any, 0, len(elems))
	for _, elem := range elems {
		if strings.EqualFold(elem, "NULL") {
			result = append(result, nil)
			continue
		}
		v, err := mapValue(elemOID, []byte(elem), false)
		if err != nil {
			return nil, fmt.Errorf("wal: parse array element: %w", err)
		}
		result = append(result, v)
	}
	return result, nil
}

func splitArrayElements(s string) ([]string, error) {
	var elems []string
	i := 0
	for i < len(s) {

		for i < len(s) && s[i] == ' ' {
			i++
		}
		if i >= len(s) {
			break
		}

		if s[i] == '"' {

			i++
			var sb strings.Builder
			for i < len(s) {
				c := s[i]
				if c == '\\' && i+1 < len(s) {
					i++
					sb.WriteByte(s[i])
				} else if c == '"' {
					i++
					break
				} else {
					sb.WriteByte(c)
				}
				i++
			}
			elems = append(elems, sb.String())

			for i < len(s) && s[i] == ' ' {
				i++
			}
			if i < len(s) && s[i] == ',' {
				i++
			}
		} else {

			start := i
			for i < len(s) && s[i] != ',' {
				i++
			}
			elem := strings.TrimSpace(s[start:i])
			elems = append(elems, elem)
			if i < len(s) && s[i] == ',' {
				i++
			}
		}
	}
	return elems, nil
}
