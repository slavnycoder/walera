package app

import (
	"bytes"
	"strings"

	"github.com/rs/zerolog"
)

// StdLog takes what net/http writes with the standard logger.
type StdLog struct{ Logger zerolog.Logger }

func (l StdLog) Write(p []byte) (int, error) {
	level, msg := zerolog.WarnLevel, string(bytes.TrimSpace(p))
	// The rest quotes the bytes, which can be row data.
	const unsolicited = "Unsolicited response received on idle HTTP channel"
	if strings.HasPrefix(msg, unsolicited) {
		msg = unsolicited
	} else if strings.Contains(msg, "panic serving") {
		level = zerolog.ErrorLevel // shown at every WALERA_LOG_LEVEL
	}
	l.Logger.WithLevel(level).Msg(msg)
	return len(p), nil
}
