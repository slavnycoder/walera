package app

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"strings"

	"github.com/pelletier/go-toml/v2"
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
}

// readFile never puts the path or a value from the file into its errors.
func readFile(path string) (*fileConfig, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // G304: the operator names the file
	if err != nil {
		var pathErr *fs.PathError
		if errors.As(err, &pathErr) {
			err = pathErr.Err
		}
		return nil, fmt.Errorf("WALERA_CONFIG: cannot read the file: %w", err)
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
		return nil, errors.Join(errs...)
	case errors.As(err, &invalid):
		// The error of strconv.ParseFloat quotes the value.
		problem, _, _ := strings.Cut(strings.TrimPrefix(invalid.Error(), "toml: "), ": strconv.")
		return nil, fileError(invalid, problem)
	case err != nil:
		return nil, errors.New("WALERA_CONFIG: the file is not valid TOML")
	}
	return &f, nil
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
func (f *fileConfig) fillEnv(env map[string]string) error {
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
	return errors.Join(errs...)
}

// ListenAddr is where a running Walera listens, for --healthcheck. A file that
// broke after the start must not fail the probe, so its errors are ignored.
func ListenAddr() string {
	addr := os.Getenv("WALERA_ADDR")
	if path := os.Getenv("WALERA_CONFIG"); addr == "" && path != "" {
		if f, err := readFile(path); err == nil {
			addr = f.Addr
		}
	}
	return addr
}
