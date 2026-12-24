package app

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"

	"github.com/pelletier/go-toml/v2"

	"github.com/walera/walera/internal/wal"
)

// DefaultConfigFile is read from the working directory when --config is not given.
const DefaultConfigFile = "walera.toml"

// fileConfig is the TOML configuration file. A key is the name of its variable
// without WALERA_, in lower case.
type fileConfig struct {
	AuthURL            string   `toml:"auth_url"`
	Addr               string   `toml:"addr"`
	Publication        string   `toml:"publication"`
	Tables             []string `toml:"tables"`
	CORSOrigins        []string `toml:"cors_origins"`
	AuthTTL            string   `toml:"auth_ttl"`
	AuthForwardCookies []string `toml:"auth_forward_cookies"`
	AuthForwardHeaders []string `toml:"auth_forward_headers"`
	AuthAllowPlaintext bool     `toml:"auth_allow_plaintext"`
	MaxConnections     *int     `toml:"max_connections"`
	MaxStreamsPerUser  *int     `toml:"max_streams_per_user"`
	LogLevel           string   `toml:"log_level"`

	Aliases wal.Aliases `toml:"aliases"` // has no variable
}

// envOnly are the keys that hold secrets and so may not be in the file.
var envOnly = map[string]string{ //nolint:gosec // G101: key names, not credentials
	"database_url": "holds a password, so it is read only from WALERA_DATABASE_URL",
	"auth_secret":  "is read only from WALERA_AUTH_SECRET",
}

// tomlNoiseRe is what the errors of go-toml must lose: its prefix, numbers from
// the file, the names of Go types and single characters of a value.
var tomlNoiseRe = regexp.MustCompile(`^toml: | value -?[0-9]+|: strconv\..*| into struct field .*|(:| but got)? U\+[0-9A-F]+( '.')?`)

// readFile reads path or, when it is empty, DefaultConfigFile, which may be
// absent. A named file must exist: without its aliases real table names would
// get out. It returns the file it used, and never puts a value into its errors.
func readFile(path string) (f fileConfig, used string, err error) {
	used = cmp.Or(path, DefaultConfigFile)
	raw, err := os.ReadFile(used) //nolint:gosec // G304: the operator names the file
	if path == "" && errors.Is(err, fs.ErrNotExist) {
		return fileConfig{}, "", nil
	}
	if err != nil {
		return fileConfig{}, "", fmt.Errorf("configuration file: %w", err)
	}
	err = toml.NewDecoder(bytes.NewReader(raw)).DisallowUnknownFields().Decode(&f)
	var unknown *toml.StrictMissingError
	var invalid *toml.DecodeError
	switch {
	case errors.As(err, &unknown):
		var errs []error
		for i := range unknown.Errors {
			problem := "unknown key"
			if key := unknown.Errors[i].Key(); len(key) == 1 {
				problem = cmp.Or(envOnly[strings.ToLower(key[0])], problem)
			}
			errs = append(errs, fileError(used, &unknown.Errors[i], problem))
		}
		return fileConfig{}, "", errors.Join(errs...)
	case errors.As(err, &invalid):
		problem := tomlNoiseRe.ReplaceAllString(invalid.Error(), "")
		if key := invalid.Key(); len(key) > 1 && strings.EqualFold(key[0], "aliases") ||
			len(key) == 1 && (strings.Contains(problem, "cannot decode TOML") || strings.Contains(problem, "cannot store")) {
			problem = wantedValue(key[0])
		}
		return fileConfig{}, "", fileError(used, invalid, problem)
	case err != nil:
		return fileConfig{}, "", fmt.Errorf("configuration file %s: not valid TOML", used)
	}

	// go-toml ignores the case of a key, so the last of two spellings would win.
	var keys map[string]any
	_ = toml.Unmarshal(raw, &keys) // it was decoded above
	seen := map[string]bool{}
	for key := range keys {
		name := strings.ToLower(key)
		if seen[name] {
			return fileConfig{}, "", fmt.Errorf("configuration file %s: key %q is set twice, in different letter case", used, name)
		}
		seen[name] = true
	}
	return f, used, nil
}

// wantedText says what a key of the file must hold, by the kind of its field.
var wantedText = map[reflect.Kind]string{
	reflect.String:  "must be a string in quotes",
	reflect.Slice:   `must be a list of strings, like ["a", "b"]`,
	reflect.Bool:    "must be true or false",
	reflect.Pointer: "must be a whole number",
	reflect.Map:     `must be "public.<table>" = "<alias>", both in quotes; put other settings above [aliases]`,
}

func wantedValue(key string) string {
	for f := range reflect.TypeFor[fileConfig]().Fields() {
		if strings.EqualFold(f.Tag.Get("toml"), key) {
			return wantedText[f.Type.Kind()]
		}
	}
	return ""
}

func fileError(path string, e *toml.DecodeError, problem string) error {
	line, _ := e.Position()
	if key := e.Key(); len(key) > 0 {
		return fmt.Errorf("configuration file %s, line %d, key %q: %s", path, line, strings.Join(key, "."), problem)
	}
	return fmt.Errorf("configuration file %s, line %d: %s", path, line, problem)
}

// fillEnv sets the variables that env lacks, so that both sources go through
// the same parsing and validation.
func (f fileConfig) fillEnv(env map[string]string) []error {
	var errs []error
	set := func(name, value string) {
		if env[name] == "" {
			env[name] = value
		}
	}
	setList := func(name string, values []string) {
		for _, v := range values {
			if strings.Contains(v, ",") {
				errs = append(errs, fmt.Errorf("%s: an entry of the list in the configuration file contains a comma", name))
			}
		}
		set(name, strings.Join(values, ","))
	}
	setInt := func(name string, value *int) {
		if value != nil {
			set(name, strconv.Itoa(*value))
		}
	}
	set("WALERA_AUTH_URL", f.AuthURL)
	set("WALERA_ADDR", f.Addr)
	set("WALERA_PUBLICATION", f.Publication)
	setList("WALERA_TABLES", f.Tables)
	setList("WALERA_CORS_ORIGINS", f.CORSOrigins)
	set("WALERA_AUTH_TTL", f.AuthTTL)
	setList("WALERA_AUTH_FORWARD_COOKIES", f.AuthForwardCookies)
	setList("WALERA_AUTH_FORWARD_HEADERS", f.AuthForwardHeaders)
	if f.AuthAllowPlaintext {
		set("WALERA_AUTH_ALLOW_PLAINTEXT", "1")
	}
	setInt("WALERA_MAX_CONNECTIONS", f.MaxConnections)
	setInt("WALERA_MAX_STREAMS_PER_USER", f.MaxStreamsPerUser)
	set("WALERA_LOG_LEVEL", f.LogLevel)
	return errs
}

// ListenAddr is the configured listen address, for --healthcheck. When the file
// cannot be read, it is WALERA_ADDR or empty, and the probe tries the default.
func ListenAddr(configFile string) string {
	f, _, _ := readFile(configFile)
	return cmp.Or(os.Getenv("WALERA_ADDR"), f.Addr)
}
