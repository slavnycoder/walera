package app

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/pelletier/go-toml/v2"

	"github.com/walera/walera/internal/wal"
)

// fileConfig is the TOML file named by WALERA_CONFIG. A key is the name of its
// variable without WALERA_, in lower case.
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

// tomlNoiseRe is what the errors of go-toml must lose: its prefix, numbers from
// the file, the names of Go types and single characters of a value.
var tomlNoiseRe = regexp.MustCompile(`^toml: | value -?[0-9]+|: strconv\..*| into struct field .*|(:| but got)? U\+[0-9A-F]+( '.')?`)

// readFile never puts the path or a value from the file into its errors.
func readFile(path string) (fileConfig, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // G304: the operator names the file
	if err != nil {
		// Unwrap drops the *PathError, which holds the path.
		return fileConfig{}, fmt.Errorf("WALERA_CONFIG: cannot read the file: %w", errors.Unwrap(err))
	}
	var f fileConfig
	err = toml.NewDecoder(bytes.NewReader(raw)).DisallowUnknownFields().Decode(&f)
	var unknown *toml.StrictMissingError
	var invalid *toml.DecodeError
	switch {
	case errors.As(err, &unknown):
		var errs []error
		for i := range unknown.Errors {
			problem := "unknown key"
			if key := unknown.Errors[i].Key(); len(key) == 1 && strings.EqualFold(key[0], "database_url") {
				problem = "holds a password, so it is read only from WALERA_DATABASE_URL"
			}
			errs = append(errs, fileError(&unknown.Errors[i], problem))
		}
		return fileConfig{}, errors.Join(errs...)
	case errors.As(err, &invalid):
		problem := tomlNoiseRe.ReplaceAllString(invalid.Error(), "")
		switch key := invalid.Key(); {
		case len(key) > 1 && strings.EqualFold(key[0], "aliases"):
			problem = `must be "public.<table>" = "<alias>", both in quotes; put other settings above [aliases]`
		case len(key) == 1 && strings.Contains(problem, "cannot decode TOML"):
			problem = cmp.Or(wantedValue(key[0]), problem)
		}
		return fileConfig{}, fileError(invalid, problem)
	case err != nil:
		return fileConfig{}, errors.New("WALERA_CONFIG: the file is not valid TOML")
	}

	// go-toml ignores the case of a key, so the last of two spellings would win.
	var keys map[string]any
	_ = toml.Unmarshal(raw, &keys) // it was decoded above
	seen := map[string]bool{}
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		name := strings.ToLower(key)
		if seen[name] {
			return fileConfig{}, fmt.Errorf("WALERA_CONFIG: key %q is set twice, in different letter case", name)
		}
		seen[name] = true
	}
	return f, nil
}

// wantedValue says what a key of the file must hold.
func wantedValue(key string) string {
	for _, f := range reflect.VisibleFields(reflect.TypeFor[fileConfig]()) {
		if !strings.EqualFold(f.Tag.Get("toml"), key) {
			continue
		}
		switch f.Type.Kind() {
		case reflect.Slice:
			return `must be a list of strings, like ["a", "b"]`
		case reflect.Pointer:
			return "must be a whole number"
		case reflect.Bool:
			return "must be true or false"
		case reflect.String:
			return "must be a string in quotes"
		default:
			return ""
		}
	}
	return ""
}

func fileError(e *toml.DecodeError, problem string) error {
	line, _ := e.Position()
	if key := e.Key(); len(key) > 0 {
		return fmt.Errorf("WALERA_CONFIG line %d, key %q: %s", line, strings.Join(key, "."), problem)
	}
	return fmt.Errorf("WALERA_CONFIG line %d: %s", line, problem)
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
				errs = append(errs, fmt.Errorf("%s: an entry of the list in WALERA_CONFIG contains a comma", name))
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
func ListenAddr() string {
	f, _ := readFile(os.Getenv("WALERA_CONFIG"))
	return cmp.Or(os.Getenv("WALERA_ADDR"), f.Addr)
}
