//go:build integration

package integration

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeTOML(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "walera.toml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// openRaw keeps every byte the client gets, headers included.
func openRaw(ctx context.Context, t *testing.T, url string) (*http.Response, *syncBuffer) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("Origin", "https://app.example")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	got := &syncBuffer{}
	_ = resp.Header.Write(got)
	go func() { _, _ = io.Copy(got, resp.Body) }()
	return resp, got
}

// Neither the backend nor the client ever sees shop_order or shop_orderitem.
func Test28TableAliases(t *testing.T) {
	t.Parallel()
	pg := NewPG(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	mustExec(ctx, t, pg, `CREATE TABLE shop_order (id int PRIMARY KEY, status text);
		CREATE TABLE shop_orderitem (id int PRIMARY KEY, order_id int, title text);
		CREATE TABLE purchases (id int PRIMARY KEY, status text);
		CREATE TABLE stock (id int PRIMARY KEY, title text);
		ALTER PUBLICATION cdc_sse_streamer ADD TABLE shop_order, shop_orderitem, stock`)

	backendGot := &syncBuffer{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.Header.Write(backendGot)
		body, _ := io.ReadAll(r.Body)
		_, _ = backendGot.Write(body)
		_, _ = io.WriteString(w, `{"user_id":"u","tables":{"purchases":["id","status"],"items":["id","order_id","title"],"stock":["id","title"],"shop_order":["id"]},`+
			`"initial_data":{"purchases":[{"id":42,"status":"new"}],"items":[]}}`)
	}))
	defer backend.Close()

	bin := SpawnBinary(t, pg.DSN, pg.ReplicationDSN(), backend.URL, WithConfigFile(writeTOML(t, `
cors_origins = ["https://app.example"]
[aliases]
"public.shop_order" = "purchases"
"public.shop_orderitem" = "items"
`)))
	bin.WaitForReplication(t, 15*time.Second)
	if ready, _ := openRaw(ctx, t, bin.BaseURL()+"/readyz"); ready.Header.Get("Access-Control-Allow-Origin") == "" {
		t.Error("/readyz does not allow an origin of cors_origins")
	}

	row, rowGot := openRaw(ctx, t, bin.BaseURL()+"/sse/v1/purchases/42")
	all, allGot := openRaw(ctx, t, bin.BaseURL()+"/sse/v1/purchases/all")
	if row.StatusCode != http.StatusOK || all.StatusCode != http.StatusOK {
		t.Fatalf("status = %d and %d; want 200; stderr:\n%s", row.StatusCode, all.StatusCode, bin.Stderr())
	}
	rowGot.waitFor(t, "initial_data", 15*time.Second)
	allGot.waitFor(t, "initial_data", 15*time.Second)
	// Sent as one query, so all statements share a transaction.
	mustExec(ctx, t, pg, `INSERT INTO shop_order VALUES (42, 'new');
		INSERT INTO shop_orderitem VALUES (7, 42, 'tea');
		INSERT INTO stock VALUES (1, 'cup');
		UPDATE shop_order SET status = 'paid' WHERE id = 42`)
	for _, got := range []*syncBuffer{rowGot, allGot} {
		got.waitFor(t, `{"op":"update","table":"purchases","pk":"42","data":{"id":42,"status":"paid"}}`, 15*time.Second)
		got.waitFor(t, `{"op":"insert","table":"items","pk":"7"`, 15*time.Second)
		got.waitFor(t, `{"op":"insert","table":"stock","pk":"1"`, 15*time.Second)
	}

	// Two published tables now have a name that means another table: purchases joins
	// the publication, stock, streamed until now, becomes items. Their rows would
	// reach users who were granted shop_order and shop_orderitem.
	mustExec(ctx, t, pg, "ALTER PUBLICATION cdc_sse_streamer ADD TABLE purchases")
	mustExec(ctx, t, pg, "INSERT INTO purchases VALUES (42, 'not-yours')")
	mustExec(ctx, t, pg, "ALTER TABLE stock RENAME TO items")
	mustExec(ctx, t, pg, "INSERT INTO items VALUES (8, 'not-yours'); DELETE FROM shop_order WHERE id = 42")
	for _, got := range []*syncBuffer{rowGot, allGot} {
		got.waitFor(t, `{"op":"delete","table":"purchases","pk":"42"}`, 15*time.Second)
		if s := got.String(); strings.Contains(s, "not-yours") || strings.Contains(s, "shop_") {
			t.Errorf("the client sees rows of the real purchases or items, or a real name:\n%s", s)
		}
	}
	for _, table := range []string{"purchases", "items"} {
		bin.WaitForStderr(t, `the table's name is the alias of another table","table":"public.`+table+`"`, 5*time.Second)
	}
	if s := backendGot.String(); !strings.Contains(s, "purchases:42") || strings.Contains(s, "shop_") {
		t.Errorf("the backend got:\n%s\nwant purchases:42 and no real names", s)
	}

	// The backend grants the real name too, which does not open a silent stream.
	if old, _ := openRaw(ctx, t, bin.BaseURL()+"/sse/v1/shop_order/42"); old.StatusCode != http.StatusForbidden {
		t.Errorf("the real name: status = %d; want 403", old.StatusCode)
	}

	// The same publication is refused at the next start.
	refused := exec.CommandContext(ctx, binaryPath(), bin.cmd.Args[1:]...) //nolint:gosec // G204: fixed test binary path
	refused.Env = bin.cmd.Env
	out, err := refused.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "is published under its own name") {
		t.Errorf("err = %v; want a refusal; output:\n%s", err, out)
	}

	addr := strings.TrimPrefix(bin.BaseURL(), "http://")
	probe := exec.CommandContext(ctx, binaryPath(), "--healthcheck", "--config", writeTOML(t, "addr = '"+addr+"'")) //nolint:gosec // G204: fixed test binary path
	probe.Env = []string{}
	if err := probe.Run(); err != nil {
		t.Errorf("--healthcheck with addr from the file: %v", err)
	}
}
