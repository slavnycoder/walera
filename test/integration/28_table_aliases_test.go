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

func waitForText(t *testing.T, got *syncBuffer, want string) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); !strings.Contains(got.String(), want); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no %q in:\n%s", want, got.String())
		}
	}
}

// Neither the backend nor the client ever sees shop_order or shop_orderitem.
func Test28TableAliases(t *testing.T) {
	t.Parallel()
	pg := NewPG(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, sql := range []string{
		"CREATE TABLE shop_order (id int PRIMARY KEY, status text)",
		"CREATE TABLE shop_orderitem (id int PRIMARY KEY, order_id int, title text)",
		"CREATE TABLE purchases (id int PRIMARY KEY, status text)",
		"CREATE TABLE stock (id int PRIMARY KEY, title text)",
		"ALTER PUBLICATION cdc_sse_streamer ADD TABLE shop_order, shop_orderitem, stock",
	} {
		mustExec(ctx, t, pg, sql)
	}

	backendGot := &syncBuffer{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.Header.Write(backendGot)
		body, _ := io.ReadAll(r.Body)
		_, _ = backendGot.Write(body)
		if strings.Contains(string(body), "shop_order") { // only when the client asks for it, below
			_, _ = io.WriteString(w, `{"user_id":"u","tables":{"shop_order":["id"]}}`)
			return
		}
		_, _ = io.WriteString(w, `{"user_id":"u","tables":{"purchases":["id","status"],"items":["id","order_id","title"],"stock":["id","title"]},`+
			`"initial_data":{"purchases":[{"id":42,"status":"new"}],"items":[]}}`)
	}))
	defer backend.Close()

	bin := SpawnBinary(t, pg.DSN, pg.ReplicationDSN(), backend.URL, WithConfigFile(writeTOML(t, `
[aliases]
"public.shop_order" = "purchases"
"public.shop_orderitem" = "items"
`)))
	bin.WaitForReplication(t, 15*time.Second)

	row, rowGot := openRaw(ctx, t, bin.BaseURL()+"/sse/v1/purchases/42")
	all, allGot := openRaw(ctx, t, bin.BaseURL()+"/sse/v1/purchases/all")
	if row.StatusCode != http.StatusOK || all.StatusCode != http.StatusOK {
		t.Fatalf("status = %d and %d; want 200; stderr:\n%s", row.StatusCode, all.StatusCode, bin.Stderr())
	}
	waitForText(t, rowGot, "initial_data")
	waitForText(t, allGot, "initial_data")
	// Sent as one query, so all statements share a transaction.
	mustExec(ctx, t, pg, `INSERT INTO shop_order VALUES (42, 'new');
		INSERT INTO shop_orderitem VALUES (7, 42, 'tea');
		INSERT INTO stock VALUES (1, 'cup');
		UPDATE shop_order SET status = 'paid' WHERE id = 42`)
	for _, got := range []*syncBuffer{rowGot, allGot} {
		waitForText(t, got, `{"op":"update","table":"purchases","pk":"42","data":{"id":42,"status":"paid"}}`)
		waitForText(t, got, `{"op":"insert","table":"items","pk":"7"`)
		waitForText(t, got, `{"op":"insert","table":"stock","pk":"1"`)
	}

	// Two published tables now have a name that means another table: purchases joins
	// the publication, stock, streamed until now, becomes items. Their rows would
	// reach users who were granted shop_order and shop_orderitem.
	mustExec(ctx, t, pg, "ALTER PUBLICATION cdc_sse_streamer ADD TABLE purchases")
	mustExec(ctx, t, pg, "INSERT INTO purchases VALUES (42, 'not-yours')")
	mustExec(ctx, t, pg, "ALTER TABLE stock RENAME TO items")
	mustExec(ctx, t, pg, "INSERT INTO items VALUES (8, 'not-yours'); DELETE FROM shop_order WHERE id = 42")
	for _, got := range []*syncBuffer{rowGot, allGot} {
		waitForText(t, got, `{"op":"delete","table":"purchases","pk":"42"}`)
		if s := got.String(); strings.Contains(s, "not-yours") {
			t.Errorf("rows of the real purchases or items reached the client:\n%s", s)
		}
		if s := got.String(); strings.Contains(s, "shop_") {
			t.Errorf("the client sees a real name:\n%s", s)
		}
	}
	for _, table := range []string{"purchases", "items"} {
		bin.WaitForStderr(t, `the table's name is the alias of another table","table":"public.`+table+`"`, 5*time.Second)
	}
	if s := backendGot.String(); !strings.Contains(s, "purchases:42") || strings.Contains(s, "shop_") {
		t.Errorf("the backend got:\n%s\nwant purchases:42 and no real names", s)
	}

	// A backend that still grants the real name does not open a silent stream.
	if old, _ := openRaw(ctx, t, bin.BaseURL()+"/sse/v1/shop_order/42"); old.StatusCode != http.StatusForbidden {
		t.Errorf("the real name: status = %d; want 403", old.StatusCode)
	}

	// The same publication is refused at the next start.
	refused := exec.CommandContext(ctx, binaryPath()) //nolint:gosec // G204: fixed test binary path
	refused.Env = []string{
		"WALERA_DATABASE_URL=" + pg.DSN,
		"WALERA_CONFIG=" + writeTOML(t, "auth_url = '"+backend.URL+"'\nauth_allow_plaintext = true\n"+
			"addr = '127.0.0.1:"+freePort(t)+"'\npublication = 'cdc_sse_streamer'\n[aliases]\n'public.shop_order' = 'purchases'\n"),
	}
	out, err := refused.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "is published under its own name") {
		t.Errorf("err = %v; want a refusal; output:\n%s", err, out)
	}

	addr := strings.TrimPrefix(bin.BaseURL(), "http://")
	probe := exec.CommandContext(ctx, binaryPath(), "--healthcheck") //nolint:gosec // G204: fixed test binary path
	probe.Env = []string{"WALERA_CONFIG=" + writeTOML(t, "addr = '"+addr+"'")}
	if err := probe.Run(); err != nil {
		t.Errorf("--healthcheck with addr from the file: %v", err)
	}
}
