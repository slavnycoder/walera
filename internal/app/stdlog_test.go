package app

import (
	"bytes"
	"log"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

func TestStdLog(t *testing.T) {
	var out bytes.Buffer
	std := log.New(StdLog{Logger: zerolog.New(&out)}, "", 0)
	std.Printf("Unsolicited response received on idle HTTP channel starting with %q; err=%v", "s3cret", nil)
	std.Print("http: panic serving 127.0.0.1:1: boom starting with x\ngoroutine 1 [running]:")
	got := out.String()
	if strings.Contains(got, "s3cret") || !strings.Contains(got, `"message":"Unsolicited response received on idle HTTP channel"`) {
		t.Errorf("log = %s; want the event without the quoted bytes", got)
	}
	if !strings.Contains(got, `{"level":"error","message":"http: panic serving 127.0.0.1:1: boom starting with x\ngoroutine 1 [running]:"}`) {
		t.Errorf("log = %s; want the panic whole, as an error", got)
	}
}
