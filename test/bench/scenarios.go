package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type scenario struct {
	name, unit   string
	start, limit float64
	plan         func(load float64) plan
}

const schema = `
CREATE TABLE orders (id bigint PRIMARY KEY, customer_name text, total_cents bigint, status text, version int, updated_at timestamptz);
INSERT INTO orders SELECT i, 'customer-' || i, 10000, 'pending', 1, now() FROM generate_series(1, 60000) i;
CREATE TABLE bulk (id bigint PRIMARY KEY, n int, note text);
INSERT INTO bulk SELECT i, 0, 'note ' || i FROM generate_series(1, 1000000) i;
CREATE TABLE docs (id bigint PRIMARY KEY, doc jsonb, bin bytea, nums numeric[], tags text[], updated_at timestamptz);
INSERT INTO docs SELECT i FROM generate_series(1, 10) i;
CREATE TABLE foreign_log (id bigint PRIMARY KEY, payload text);
ALTER TABLE foreign_log ALTER payload SET STORAGE EXTERNAL;
VACUUM ANALYZE;`

// reset drops what the last step left: dead rows would slow the next one down,
// and foreign-wal alone can write several gigabytes a step.
const reset = `
TRUNCATE foreign_log;
INSERT INTO foreign_log SELECT i, '' FROM generate_series(1, 1000) i;
VACUUM orders, docs, bulk;
CHECKPOINT`

const grantAll = `{"orders":["id","customer_name","total_cents","status","version","updated_at"],` +
	`"docs":["doc","bin","nums","tags","updated_at"],"bulk":["n","note"]}`

const steady = 20 * time.Second

// basic is what most scenarios share.
func basic(streams []*stream, feeds ...feed) plan {
	return plan{
		streams: streams, feeds: feeds,
		warm: 5 * time.Second, window: steady, drain: 10 * time.Second,
		auth: backend{delay: time.Millisecond, tables: func(string) string { return grantAll }},
	}
}

// many opens n streams, ten of them a user.
func many(n int, set func(i int, s *stream)) []*stream {
	streams := make([]*stream, n)
	for i := range streams {
		streams[i] = &stream{user: "u" + strconv.Itoa(i/10)}
		set(i, streams[i])
	}
	return streams
}

func onTable(g *group) func(int, *stream) {
	return func(_ int, s *stream) { s.channel, s.group = "orders/all", g }
}

// updateOrder changes one of the rows from first on, in turn.
func updateOrder(first, rows int64, to func(row int64) []*group) func(i int64) change {
	return func(i int64) change {
		row := first + i%rows
		return change{
			sql:  "UPDATE orders SET version = version + 1, total_cents = total_cents + 1, updated_at = now() WHERE id = $1",
			args: []any{row}, to: to(row),
		}
	}
}

func always(g ...*group) func(int64) []*group { return func(int64) []*group { return g } }

func updateBulk(rows int) func(int64) change {
	return func(int64) change {
		return change{sql: "UPDATE bulk SET n = n + 1 WHERE id <= $1", args: []any{rows}}
	}
}

func sharedTable(streams int, h2 bool) func(load float64) plan {
	return func(rate float64) plan {
		g := &group{}
		return basic(many(streams, func(i int, s *stream) { onTable(g)(i, s); s.h2 = h2 }),
			feed{rate: rate, tx: updateOrder(1, 1000, always(g))})
	}
}

// distinctGrants is shared-table with a grant of its own for each stream.
func distinctGrants(tables func(user string) string) func(load float64) plan {
	return func(rate float64) plan {
		p := sharedTable(1000, false)(rate)
		for i, s := range p.streams {
			s.user = "u" + strconv.Itoa(i)
		}
		p.auth.tables = tables
		return p
	}
}

func bulkUpdate(anyLatency bool) func(load float64) plan {
	return func(rows float64) plan {
		g := &group{}
		p := basic(many(100, onTable(g)),
			feed{rate: 10, tx: updateOrder(1, 1000, always(g))},
			feed{count: 1, after: 7 * time.Second, tx: updateBulk(int(rows))})
		p.drain, p.anyLatency = time.Minute, anyLatency
		return p
	}
}

func reconnectStorm(delay time.Duration) func(load float64) plan {
	return func(n float64) plan {
		p := basic(many(int(n), func(i int, s *stream) { s.channel = "orders/" + strconv.Itoa(1+i) }))
		filler := []byte(`{"orders":[{"note":"` + strings.Repeat("x", 10<<10) + `"}]}`)
		p.storm, p.auth.delay = true, delay
		p.auth.snapshot = func(string) []byte { return filler }
		p.warm, p.window = 0, 15*time.Second // the openings wait up to 10 s
		return p
	}
}

// wideRow has values of about kb KB in all, in types that cost more than a copy.
func wideRow(kb float64) []any {
	n := max(int(kb*1024), 64)
	doc, _ := json.Marshal(map[string]any{"text": strings.Repeat("lorem ipsum ", n/2/12)})
	nums, tags := make([]string, n/8/8), make([]string, n/8/8)
	for i := range nums {
		nums[i], tags[i] = "1234.567", "tag "+strconv.Itoa(1000+i%9000)
	}
	return []any{string(doc), make([]byte, n/4), "{" + strings.Join(nums, ",") + "}", tags}
}

// roleGrant hides one more column from each of five roles.
func roleGrant(user string) string {
	columns := []string{"version", "id", "status", "total_cents", "customer_name", "updated_at"}
	n, _ := strconv.Atoi(strings.TrimPrefix(user, "u"))
	raw, _ := json.Marshal(map[string][]string{"orders": columns[:2+n%5]})
	return string(raw)
}

func mixed(load float64) plan {
	const changed = 1000 // rows 1..1000 change, the others never do
	table := &group{}
	rows := make([]*group, changed+1)
	for i := range rows {
		rows[i] = &group{}
	}
	streams := many(int(2000*load), func(i int, s *stream) {
		row := int64(1 + i%changed)
		switch {
		case i%50 == 49:
			s.channel, s.slow = "orders/all", true
		case i%10 < 2:
			s.channel, s.group = "orders/all", table
		case i%10 == 2:
			s.channel, s.group = fmt.Sprintf("orders/%d", changed+1+i%50000), &group{}
		case i%100 == 3:
			s.channel, s.row = fmt.Sprintf("orders/%d", row), row // the ones that reconnect
		default:
			s.channel, s.group = fmt.Sprintf("orders/%d", row), rows[row]
		}
	})
	p := basic(streams,
		feed{rate: 50 * load, tx: updateOrder(1, changed, func(row int64) []*group { return []*group{table, rows[row]} })},
		feed{count: 1, after: 10 * time.Second, tx: updateBulk(5000)})
	p.churn = float64(len(streams)) * 0.01 / 60
	p.auth.delay, p.auth.tables = 20*time.Millisecond, roleGrant
	p.auth.snapshot = orderSnapshot
	return p
}

// snapshotDB is set once by main; the backend reads versions from it.
var snapshotDB *pgxpool.Pool

func orderSnapshot(channel string) []byte {
	_, pk, _ := strings.Cut(channel, ":")
	id, err := strconv.ParseInt(pk, 10, 64)
	if err != nil {
		return []byte(`{"version":0}`) // a table stream
	}
	var version int64
	if err := snapshotDB.QueryRow(context.Background(), "SELECT version FROM orders WHERE id = $1", id).Scan(&version); err != nil {
		return nil
	}
	return fmt.Appendf(nil, `{"version":%d}`, version)
}

var scenarios = []scenario{
	{"shared-table", "tx/s", 25, 5000, sharedTable(1000, false)},
	{"shared-table-h2", "tx/s", 25, 5000, sharedTable(1000, true)},
	{"distinct-grants", "tx/s", 5, 5000, distinctGrants(func(user string) string {
		return strings.Replace(grantAll, `{"orders":[`, `{"orders":["extra_`+user+`",`, 1)
	})},
	{"distinct-elsewhere", "tx/s", 5, 5000, distinctGrants(func(user string) string {
		return strings.TrimSuffix(grantAll, "}") + `,"grant_` + user + `":["id"]}`
	})},
	{"own-row", "tx/s", 500, 50_000, func(rate float64) plan {
		const n = 3000 // with 256 MB Walera allows 3686 streams; idle looks for that limit
		rows := make([]*group, n+1)
		streams := many(n, func(i int, s *stream) {
			rows[i+1] = &group{}
			s.channel, s.group = "orders/"+strconv.Itoa(i+1), rows[i+1]
		})
		return basic(streams, feed{rate: rate, tx: updateOrder(1, n, func(row int64) []*group { return rows[row : row+1] })})
	}},
	{"idle", "streams", 1000, 49_900, func(n float64) plan {
		g := &group{}
		streams := many(int(n), func(i int, s *stream) {
			s.channel, s.group = "orders/"+strconv.Itoa(2000+i), &group{}
		})
		for i := range 10 {
			s := &stream{user: "control"}
			onTable(g)(i, s)
			streams = append(streams, s)
		}
		p := basic(streams, feed{rate: 100, tx: updateOrder(1, 1000, always(g))})
		p.window = 70 * time.Second // every grant is checked again once a minute
		return p
	}},
	{"bulk-update", "rows", 10_000, 1_000_000, bulkUpdate(false)},
	{"bulk-memory", "rows", 10_000, 1_000_000, bulkUpdate(true)},
	{"wide-rows", "KB", 1, 5 << 10, func(kb float64) plan {
		g := &group{}
		row := wideRow(kb)
		return basic(many(10, func(_ int, s *stream) { s.channel, s.group = "docs/all", g }),
			feed{rate: 5, tx: func(i int64) change {
				return change{
					sql:  "UPDATE docs SET doc = $2, bin = $3, nums = $4::text::numeric[], tags = $5, updated_at = now() WHERE id = $1",
					args: append([]any{1 + i%10}, row...), to: []*group{g},
				}
			}})
	}},
	{"burst", "tx at once", 50, 20_000, func(n float64) plan {
		g := &group{}
		p := basic(many(2000, func(i int, s *stream) {
			s.channel, s.group = "orders/all", g
			if i%2 == 0 {
				s.channel = "orders/1"
			}
		}), feed{count: int64(n), after: 10 * time.Second, async: true, tx: updateOrder(1, 1, always(g))})
		return p
	}},
	{"slow-clients", "% of clients", 1, 50, func(percent float64) plan {
		p := sharedTable(1000, false)(slowClientsRate)
		for i := range int(math.Ceil(percent * 10)) {
			p.streams[i].slow, p.streams[i].group = true, nil
		}
		p.window = 40 * time.Second
		return p
	}},
	{"reconnect-storm-10ms", "streams at once", 1000, 40_000, reconnectStorm(10 * time.Millisecond)},
	{"reconnect-storm-100ms", "streams at once", 1000, 40_000, reconnectStorm(100 * time.Millisecond)},
	{"reconnect-storm-500ms", "streams at once", 500, 40_000, reconnectStorm(500 * time.Millisecond)},
	{"churn", "reconnects/s", 5, 20_000, func(rate float64) plan {
		const n = 2000
		p := basic(many(n, func(i int, s *stream) { s.channel, s.row = "orders/"+strconv.Itoa(i+1), int64(i+1) }),
			feed{rate: 100, tx: updateOrder(1, n, always())})
		p.churn, p.auth.snapshot = rate, orderSnapshot
		return p
	}},
	{"auth-refresh", "checks/s", 50, 2000, func(rate float64) plan {
		const ttl = 2 // whole seconds, so the number of streams sets the rate
		streams := int(rate * ttl)
		g := &group{}
		p := basic(many(streams, onTable(g)), feed{rate: 1, tx: updateOrder(1, 1000, always(g))})
		tables := map[string][]string{"orders": {"version"}}
		for t := range 49 {
			for c := range 30 {
				name := "table_" + strconv.Itoa(t)
				tables[name] = append(tables[name], "column_"+strconv.Itoa(c))
			}
		}
		raw, _ := json.Marshal(tables)
		p.auth.tables = func(string) string { return string(raw) }
		p.auth.delay, p.auth.ttl = 50*time.Millisecond, ttl
		return p
	}},
	{"foreign-wal", "MB/s", 5, 200, func(mb float64) plan {
		g := &group{}
		payload := strings.Repeat("x", 64<<10)
		return basic(many(100, onTable(g)),
			feed{rate: 10, tx: updateOrder(1, 1000, always(g))},
			feed{rate: mb * 16, tx: func(i int64) change {
				return change{sql: "UPDATE foreign_log SET payload = $2 WHERE id = $1", args: []any{1 + i%1000, payload}}
			}})
	}},
	{"mixed", "x (2000 streams, 50 tx/s)", 0.5, 16, mixed},
}

// slowClientsRate is half the ceiling of shared-table on one CPU; see the report.
var slowClientsRate = 50.0

func prepareDatabase(ctx context.Context) error {
	var conn *pgx.Conn
	var err error
	for range 300 { // the server restarts once while it is being initialized
		if conn, err = pgx.Connect(ctx, pgDSN); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		return err
	}
	defer conn.Close(ctx) //nolint:errcheck
	return execAll(ctx, conn, schema)
}

func resetDatabase(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, pgDSN)
	if err != nil {
		return err
	}
	defer conn.Close(ctx) //nolint:errcheck
	return execAll(ctx, conn, reset)
}

// execAll runs the statements one by one: VACUUM refuses a transaction.
func execAll(ctx context.Context, conn *pgx.Conn, statements string) error {
	for statement := range strings.SplitSeq(strings.TrimSuffix(statements, ";"), ";") {
		if _, err := conn.Exec(ctx, statement); err != nil {
			return fmt.Errorf("%s: %w", strings.TrimSpace(statement), err)
		}
	}
	return nil
}
