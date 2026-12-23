package wal

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
)

// Aliases maps "public.<table>", spelled exactly as in the catalog, to the
// name that clients and the auth backend use for the table.
type Aliases map[string]string

const publicPrefix = "public." // the only schema that is streamed

// What the stream address accepts as a table.
var aliasRe = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,63}$`)

func (a Aliases) validate() []error {
	var errs []error
	tableOf := map[string]string{}
	for _, table := range slices.Sorted(maps.Keys(a)) {
		if !strings.HasPrefix(table, publicPrefix) || table == publicPrefix {
			errs = append(errs, fmt.Errorf(`aliases: key %q must be "public.<table>"; put other settings above [aliases]`, table))
		}
		alias := a[table]
		if !aliasRe.MatchString(alias) {
			errs = append(errs, fmt.Errorf("aliases: the alias of %q must match %s", table, aliasRe))
		} else if other, taken := tableOf[alias]; taken {
			errs = append(errs, fmt.Errorf("aliases: %q and %q have the same alias", other, table))
		}
		tableOf[alias] = table
	}
	return errs
}

func (a Aliases) isAlias(name string) bool {
	return slices.Contains(slices.Collect(maps.Values(a)), name)
}

// publicName returns the name clients see. It is false when the table has no
// alias and its own name is the alias of another table: streaming it would
// send its rows to users who were granted that other table. The router drops
// other schemas, so their tables take no name.
func (a Aliases) publicName(schema, table string) (string, bool) {
	if alias, ok := a[schema+"."+table]; ok {
		return alias, true
	}
	return table, schema != "public" || !a.isAlias(table)
}

// Hides reports whether name belongs to a table that clients know only by
// another name.
func (a Aliases) Hides(name string) bool {
	_, ok := a[publicPrefix+name]
	return ok && !a.isAlias(name)
}

// CheckTables compares the aliases with the tables of the publication, given
// as schema.table.
func (a Aliases) CheckTables(published []string) error {
	var errs []error
	for _, table := range slices.Sorted(maps.Keys(a)) {
		if !slices.Contains(published, table) {
			errs = append(errs, fmt.Errorf("aliases: table %q is not in the publication; names are case-sensitive", table))
		}
	}
	for _, qualified := range published {
		schema, table, _ := strings.Cut(qualified, ".")
		if _, ok := a.publicName(schema, table); !ok {
			errs = append(errs, fmt.Errorf("aliases: %q is published under its own name, which is also the alias of another table; give it an alias too", qualified))
		}
	}
	return errors.Join(errs...)
}
