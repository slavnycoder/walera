package sse

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"github.com/walera/walera/internal/wal"
)

var heartbeatBytes = []byte(":\n\n")

var shutdownBytes = []byte("event: shutdown\ndata: {\"reason\":\"service_restart\"}\n\n")

type txEvent struct {
	TxID     uint32        `json:"tx_id"`
	CommitTS string        `json:"commit_ts"`
	Changes  []changeEvent `json:"changes"`
}

type changeEvent struct {
	Op    string         `json:"op"`
	Table string         `json:"table"`
	PK    string         `json:"pk"`
	Data  map[string]any `json:"data,omitempty"`
}

func txToEvent(tx wal.Tx) txEvent {
	changes := make([]changeEvent, len(tx.Changes))
	for i, ch := range tx.Changes {
		changes[i] = changeEvent{Op: string(ch.Op), Table: ch.Table, PK: ch.PK, Data: ch.Data}
	}
	return txEvent{
		TxID:     tx.ID,
		CommitTS: tx.CommitTS.UTC().Format(time.RFC3339Nano),
		Changes:  changes,
	}
}

type Encoder struct {
	maxPayloadBytes int
}

func NewEncoder(maxPayloadBytes int) *Encoder {
	return &Encoder{maxPayloadBytes: maxPayloadBytes}
}

func (e *Encoder) Encode(tx wal.Tx) (frame []byte, tooLarge bool) {
	payload, err := json.Marshal(txToEvent(tx))
	if err != nil {
		return nil, true // no known input gets here; the caller closes the stream
	}
	frame = make([]byte, 0, len(payload)+48)
	frame = fmt.Appendf(frame, "event: tx\nid: %d\ndata: ", tx.ID)
	frame = append(append(frame, payload...), "\n\n"...)
	if e.maxPayloadBytes > 0 && len(frame) > e.maxPayloadBytes {
		return nil, true
	}
	return frame, false
}

func errorFrame(reason string) []byte {
	reasonJSON, _ := json.Marshal(reason) // a string always encodes
	return fmt.Appendf(nil, "event: error\ndata: {\"reason\":%s}\n\n", reasonJSON)
}

// initialDataFrame is the backend's snapshot, compacted because raw newlines
// would break SSE framing. It is nil when there is nothing to send. The auth
// client bounds the size.
func initialDataFrame(raw json.RawMessage) []byte {
	if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil
	}
	const prefix, suffix = "event: initial_data\ndata: ", "\n\n"
	buf := bytes.NewBuffer(make([]byte, 0, len(prefix)+len(raw)+len(suffix)))
	buf.WriteString(prefix)
	if err := json.Compact(buf, raw); err != nil {
		return nil
	}
	buf.WriteString(suffix)
	return buf.Bytes()
}
