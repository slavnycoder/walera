package config

import "fmt"

// FormatError builds a config error; the remediation may be empty. The key names
// the variable: the text must never hold what the operator set. The loader adds
// the "config:" prefix once.
func FormatError(key, problem, remediation string) error {
	if remediation == "" {
		return fmt.Errorf("%s %s", key, problem)
	}
	return fmt.Errorf("%s %s; %s", key, problem, remediation)
}
