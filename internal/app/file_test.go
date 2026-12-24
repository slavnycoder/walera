package app

import (
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/walera/walera/internal/wal"
)

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "walera.toml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

const databaseURL = "WALERA_DATABASE_URL=postgres://walera:s3cret@db:5432/app"

// The file and the variables must give the same configuration, key by key.
func TestConfigFile_AllKeysMatchVariables(t *testing.T) {
	path := writeConfig(t, `
auth_url = "http://auth:8000"
addr = "127.0.0.1:9000"
publication = "Pub_X"
tables = ["public.a", "Public.B"]
cors_origins = ["https://App.example", "https://b.example"]
auth_ttl = "90s"
auth_forward_cookies = ["session", "csrf"]
auth_forward_headers = ["X-Api-Key", "X-Tenant"]
auth_allow_plaintext = true
max_connections = 200
max_streams_per_user = 7
log_level = "debug"
`)
	file, err := readFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// A key missing here would not be compared below.
	for field, value := range reflect.ValueOf(file).Fields() {
		if value.IsZero() && field.Name != "Aliases" {
			t.Errorf("the test does not set %s", field.Name)
		}
	}
	fromFile, err := LoadFromEnv([]string{databaseURL, "WALERA_CONFIG=" + path})
	if err != nil {
		t.Fatal(err)
	}
	fromEnv, err := LoadFromEnv([]string{
		databaseURL,
		"WALERA_AUTH_URL=http://auth:8000",
		"WALERA_ADDR=127.0.0.1:9000",
		"WALERA_PUBLICATION=Pub_X",
		"WALERA_TABLES=public.a,Public.B",
		"WALERA_CORS_ORIGINS=https://App.example,https://b.example",
		"WALERA_AUTH_TTL=90s",
		"WALERA_AUTH_FORWARD_COOKIES=session,csrf",
		"WALERA_AUTH_FORWARD_HEADERS=X-Api-Key,X-Tenant",
		"WALERA_AUTH_ALLOW_PLAINTEXT=1",
		"WALERA_MAX_CONNECTIONS=200",
		"WALERA_MAX_STREAMS_PER_USER=7",
		"WALERA_LOG_LEVEL=debug",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fromFile, fromEnv) {
		t.Errorf("file: %+v\nenv:  %+v", fromFile, fromEnv)
	}
}

// Every variable but these two has a key, so a new one cannot be forgotten.
func TestConfigFile_HasKeyForEveryVariable(t *testing.T) {
	keys := map[string]bool{}
	for f := range reflect.TypeFor[fileConfig]().Fields() {
		keys["WALERA_"+strings.ToUpper(f.Tag.Get("toml"))] = true
	}
	for _, name := range envVars {
		if want := name != "WALERA_DATABASE_URL" && name != "WALERA_CONFIG"; keys[name] != want {
			t.Errorf("%s has a key in the file: %v; want %v", name, keys[name], want)
		}
	}
}

// Aliases are matched exactly; WALERA_TABLES is folded and replaced on its own.
func TestConfigFile_Aliases(t *testing.T) {
	cfg, err := LoadFromEnv(append(baseEnv(), "WALERA_TABLES=public.x", "WALERA_CONFIG="+writeConfig(t, `
tables = ["public.shop_order"]
[aliases]
"public.shop_order" = "orders"
"public.Item" = "items"
"public.item" = "old_items"
`)))
	if err != nil {
		t.Fatal(err)
	}
	if want := (wal.Aliases{"public.shop_order": "orders", "public.Item": "items", "public.item": "old_items"}); !maps.Equal(cfg.WAL.Aliases, want) {
		t.Errorf("aliases = %v; want %v", cfg.WAL.Aliases, want)
	}
}

func TestConfigFile_VariablesWin(t *testing.T) {
	path := writeConfig(t, `
auth_url = "https://file.example"
tables = ["public.a", "public.b"]
max_connections = 5
auth_allow_plaintext = true
`)
	cfg, err := LoadFromEnv([]string{
		databaseURL, "WALERA_CONFIG=" + path,
		"WALERA_AUTH_URL=", // empty counts as not set, as docker compose passes it
		"WALERA_TABLES=public.c",
		"WALERA_MAX_CONNECTIONS=9",
		"WALERA_AUTH_ALLOW_PLAINTEXT=0",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Auth.BackendURL != "https://file.example" || strings.Join(cfg.WAL.Tables, ",") != "public.c" ||
		cfg.Limits.GlobalConcurrent != 9 || cfg.Auth.AllowPlaintext {
		t.Errorf("auth %q, tables %v, connections %d, plaintext %v", cfg.Auth.BackendURL, cfg.WAL.Tables,
			cfg.Limits.GlobalConcurrent, cfg.Auth.AllowPlaintext)
	}
}

func TestConfigFile_Errors(t *testing.T) {
	const secret = "hunter2secret"
	for name, tc := range map[string]struct{ content, want string }{
		"unknown key":       {"auth_url = 'https://a'\nauth_urll = '" + secret + "'", `line 2, key "auth_urll": unknown key`},
		"unknown section":   {"[auth]\nurl = '" + secret + "'", `key "auth`},
		"database url":      {"database_url = 'postgres://u:" + secret + "@db/app'", `line 1, key "database_url": holds a password`},
		"repeated key":      {"auth_ttl = '1m'\nauth_ttl = '" + secret + "'", `line 2, key "auth_ttl"`},
		"text for a number": {"max_connections = '" + secret + "'", `line 1, key "max_connections": must be a whole number`},
		"huge number":       {"max_connections = 1e98765", `line 1, key "max_connections": unable to parse float`},
		"text for a list":   {"\ntables = '" + secret + "'", `line 2, key "tables": must be a list of strings, like ["a", "b"]`},
		"number in a list":  {"tables = ['" + secret + "', 98765]", `line 1, key "tables": must be a list of strings, like ["a", "b"]`},
		"number for a flag": {"auth_allow_plaintext = 98765", `line 1, key "auth_allow_plaintext": must be true or false`},
		"number for text":   {"auth_ttl = 98765", `line 1, key "auth_ttl": must be a string in quotes`},
		"section for text":  {"[auth_url]\nx = '" + secret + "'", `line 1, key "auth_url": must be a string in quotes`},
		"section for lists": {"[[tables]]\na = '" + secret + "'", `line 1, key "tables": must be a list of strings, like ["a", "b"]`},
		"text for aliases":  {"aliases = '" + secret + "'", `line 1, key "aliases": must be "public.<table>" = "<alias>"`},
		"upper-case key":    {"AUTH_TTL = 98765", `line 1, key "AUTH_TTL": must be a string in quotes`},
		"key in two cases":  {"auth_url = 'https://a'\nAUTH_URL = 'https://" + secret + "'", `key "auth_url" is set twice`},
		"no quotes":         {"auth_url = " + secret, `line 1: unexpected character at start of value`},
		"text after value":  {"auth_url = 'https://a'" + secret, `line 1: expected newline`},
		"open string":       {"auth_url = \"" + secret, `line 1`},
		"bad duration":      {"auth_ttl = '" + secret + "'", `WALERA_AUTH_TTL must be`},
		"zero limit":        {"max_connections = 0", `WALERA_MAX_CONNECTIONS must be a positive integer`},
		"alias, no quotes":  {"[aliases]\npublic.shop_order = '" + secret + "'", `line 2, key "aliases.public.shop_order": must be "public.<table>"`},
		"number at the end": {"[Aliases]\n'public.a' = 'b'\nmax_connections = 5", `line 3, key "Aliases.max_connections": must be "public.<table>"`},
		"text at the end":   {"[aliases]\n'public.a' = 'b'\nauth_ttl = '" + secret + "'", `aliases: key "auth_ttl" must be "public.<table>"; put other settings above`},
		"bad alias":         {"[aliases]\n'public.a' = '" + secret + "!'", `aliases: the alias of "public.a" must match`},
		"comma in a list":   {"cors_origins = ['https://a.example,https://" + secret + "']", `WALERA_CORS_ORIGINS: an entry`},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadFromEnv([]string{databaseURL, "WALERA_AUTH_URL=", "WALERA_CONFIG=" + writeConfig(t, tc.content)})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v; want %q", err, tc.want)
			}
			for _, leak := range []string{secret, "98765", "fileConfig", "U+"} {
				if strings.Contains(err.Error(), leak) {
					t.Errorf("%q is in the error: %v", leak, err)
				}
			}
		})
	}
}

func TestConfigFile_Unreadable(t *testing.T) {
	dir := t.TempDir()
	for path, want := range map[string]string{
		dir:                          "is a directory", // what docker mounts for a missing file
		filepath.Join(dir, "absent"): "no such file",
	} {
		_, err := LoadFromEnv(append(baseEnv(), "WALERA_CONFIG="+path))
		if err == nil || !strings.Contains(err.Error(), "WALERA_CONFIG: cannot read the file: "+want) || strings.Contains(err.Error(), dir) {
			t.Errorf("err = %v; want %q without the path", err, want)
		}
	}
}

func TestListenAddr(t *testing.T) {
	good, broken := writeConfig(t, "addr = ':9000'"), writeConfig(t, "addr = ")
	for _, tc := range []struct{ env, file, want string }{
		{"", "", ""},
		{":7000", "", ":7000"},
		{"", good, ":9000"},
		{":7000", good, ":7000"},
		{"", broken, ""},
	} {
		t.Setenv("WALERA_ADDR", tc.env)
		t.Setenv("WALERA_CONFIG", tc.file)
		if got := ListenAddr(); got != tc.want {
			t.Errorf("ListenAddr with %+v = %q; want %q", tc, got, tc.want)
		}
	}
}
