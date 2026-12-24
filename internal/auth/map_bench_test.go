package auth

import (
	"encoding/json"
	"fmt"
	"testing"
)

// BenchmarkParseWhitelist is what a re-check with an unchanged answer costs besides HTTP.
func BenchmarkParseWhitelist(b *testing.B) {
	for _, size := range []struct{ tables, columns int }{{3, 6}, {50, 30}} {
		b.Run(fmt.Sprintf("tables=%d/columns=%d", size.tables, size.columns), func(b *testing.B) {
			tables := make(map[string][]string)
			for t := range size.tables {
				for c := range size.columns {
					name := fmt.Sprintf("table_%d", t)
					tables[name] = append(tables[name], fmt.Sprintf("column_%d", c))
				}
			}
			body, err := json.Marshal(map[string]any{"user_id": "u", "tables": tables})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				grant, err := ParseWhitelist(body)
				if err != nil {
					b.Fatal(err)
				}
				_ = grant.Grant.Key()
			}
		})
	}
}
