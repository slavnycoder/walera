export interface TablesOptions<T> {
  /** Every table of the screen, the root included. Rows of other tables are ignored with a warning. */
  tables: readonly (keyof T & string)[];
  /** Converts column values, in snapshots and changes alike. Not called for null. */
  parse?: NoInfer<{ [K in keyof T]?: { [C in keyof T[K]]?: (value: any) => T[K][C] } }>;
  /** The primary key columns that are not called "id". */
  key?: NoInfer<{ [K in keyof T]?: keyof T[K] & string }>;
}

interface RawChange {
  op: "insert" | "update" | "delete";
  table: string;
  pk: string;
  data?: Record<string, unknown>;
}

type Row = Record<string, unknown>;

/** Turns what Walera sends into keyed, parsed rows of the listed tables. */
export function createReader(options: TablesOptions<any>) {
  const { tables } = options;
  if (!Array.isArray(tables)) throw new Error('walera: "tables" must be a list of table names');
  const keyColumns = new Map(Object.entries(options.key ?? {})); // not the object: a table may be called "constructor"
  const warned = new Set<string>();

  function known(table: string): boolean {
    if (tables.includes(table)) return true;
    if (!warned.has(table)) {
      warned.add(table);
      console.warn(`walera: table "${table}" is not listed in "tables"; its rows are ignored`);
    }
    return false;
  }

  /** Converts in place: the row is fresh from JSON.parse. */
  function parse(table: string, row: Row): Row {
    for (const [column, convert] of Object.entries(options.parse?.[table] ?? {})) {
      if (row[column] != null) row[column] = convert!(row[column]);
    }
    return row;
  }

  return {
    snapshot(raw: unknown): Record<string, Map<string, Row>> {
      if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
        throw new Error("walera: initial_data must be an object: table name to array of rows");
      }
      const out: Record<string, Map<string, Row>> = {};
      for (const table of tables) out[table] = new Map();
      for (const [table, rows] of Object.entries(raw)) {
        if (!known(table)) continue;
        if (!Array.isArray(rows)) throw new Error(`walera: initial_data.${table} must be an array`);
        const column = keyColumns.get(table) ?? "id";
        for (const row of rows) {
          const key = row?.[column];
          if (key == null) throw new Error(`walera: a row of initial_data.${table} has no "${column}"`);
          if (typeof key === "number" && !Number.isSafeInteger(key)) {
            throw new Error(`walera: initial_data.${table} has a "${column}" that is not an exact integer; send such keys as strings`);
          }
          out[table]!.set(String(key), parse(table, row));
        }
      }
      return out;
    },

    changes(raw: RawChange[]) {
      return raw
        .filter((change) => known(change.table))
        .map(({ op, table, pk: key, data }) =>
          op === "delete" ? { op, table, key } : { op, table, key, data: parse(table, data ?? {}) },
        );
    },
  };
}
