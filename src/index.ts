#!/usr/bin/env node
import { config } from "dotenv";
import { resolve, dirname } from "path";
import { fileURLToPath } from "url";
import { readFileSync } from "fs";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { z } from "zod";

const __dirname = dirname(fileURLToPath(import.meta.url));
config({ path: resolve(__dirname, "../.env") });

const CUSTOMER_ID = process.env.OBSERVE_CUSTOMER_ID;
const TOKEN = process.env.OBSERVE_TOKEN;
const DEFAULT_DATASET = process.env.OBSERVE_DEFAULT_DATASET ?? "";

if (!CUSTOMER_ID || !TOKEN) {
  process.stderr.write(
    "Missing OBSERVE_CUSTOMER_ID or OBSERVE_TOKEN env vars\n"
  );
  process.exit(1);
}

const BASE_URL = `https://${CUSTOMER_ID}.observeinc.com`;

// ---------- Cached field schema ----------
interface FieldMeta {
  example: string;
  filter?: { description: string; opal: string };
}
interface DatasetSchema {
  sampledAt: string;
  rowCount: number;
  fields: Record<string, FieldMeta>;
  error?: string;
}
interface FieldsJson {
  generatedAt: string | null;
  datasets: Record<string, DatasetSchema>;
}

let FIELD_SCHEMA: FieldsJson = { generatedAt: null, datasets: {} };
try {
  FIELD_SCHEMA = JSON.parse(
    readFileSync(resolve(__dirname, "../data/fields.json"), "utf8")
  ) as FieldsJson;
} catch {
  // file doesn't exist — generate it externally and mount it, or use inspect_dataset
}

interface QueryResult {
  rows: unknown[];
  totalRows: number | null;
  returnedRows: number;
  truncated: boolean;
}

function parseNdjson(text: string): unknown[] {
  return text
    .split("\n")
    .filter((line) => line.trim())
    .map((line) => {
      try {
        return JSON.parse(line);
      } catch {
        return line;
      }
    });
}

async function fetchAllPages(
  firstPageUrl: string
): Promise<{ rows: unknown[]; totalRows: number | null }> {
  let nextUrl: string | null = firstPageUrl;
  const allRows: unknown[] = [];
  let totalRows: number | null = null;

  while (nextUrl) {
    let res: Response;
    let retries = 0;
    const MAX_RETRIES = 30;
    do {
      if (retries > 0) await new Promise(resolve => setTimeout(resolve, 200));
      res = await fetch(nextUrl, {
        headers: {
          Accept: "application/x-ndjson",
          Authorization: `Bearer ${CUSTOMER_ID} ${TOKEN}`,
        },
        signal: AbortSignal.timeout(30000),
      });
      if (!res.ok && res.status !== 202) {
        const text = await res.text();
        throw new Error(`Observe pagination error ${res.status}: ${text}`);
      }
      retries++;
    } while (res.status === 202 && retries < MAX_RETRIES);

    if (res.status === 202) {
      throw new Error("Observe query timed out after 30 retries");
    }

    if (totalRows === null) {
      const h = res.headers.get("X-Observe-Total-Rows");
      if (h) totalRows = parseInt(h, 10);
    }

    allRows.push(...parseNdjson(await res.text()));
    nextUrl = res.headers.get("X-Observe-Next-Page");
  }

  return { rows: allRows, totalRows };
}

async function observeQuery(
  pipeline: string,
  startTime: string,
  endTime: string,
  rowCount = 200,
  datasetPath?: string
): Promise<QueryResult> {
  const dataset = datasetPath ?? DEFAULT_DATASET;
  if (!dataset) {
    throw new Error(
      "No dataset specified. Pass dataset_path or set OBSERVE_DEFAULT_DATASET."
    );
  }

  const params = new URLSearchParams({ startTime, endTime });
  const url = `${BASE_URL}/v1/meta/export/query?${params}`;

  const body = {
    query: {
      outputStage: "main",
      stages: [
        {
          input: [{ inputName: "main", datasetPath: dataset }],
          stageID: "main",
          pipeline,
        },
      ],
    },
    rowCount: String(rowCount),
    paginate: true,
  };

  const res = await fetch(url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Accept: "application/x-ndjson",
      Authorization: `Bearer ${CUSTOMER_ID} ${TOKEN}`,
    },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(30000),
  });

  if (res.status !== 200 && res.status !== 202) {
    const text = await res.text();
    throw new Error(`Observe API error ${res.status}: ${text}`);
  }

  const nextPage = res.headers.get("X-Observe-Next-Page");
  let rows: unknown[];
  let totalRows: number | null = null;

  if (res.status === 202) {
    if (!nextPage) throw new Error("Observe returned 202 but no X-Observe-Next-Page header");
    ({ rows, totalRows } = await fetchAllPages(nextPage));
  } else {
    const totalHeader = res.headers.get("X-Observe-Total-Rows");
    if (totalHeader) totalRows = parseInt(totalHeader, 10);

    const text = await res.text();
    rows = text.trim() ? parseNdjson(text) : [];

    if (nextPage) {
      const { rows: moreRows, totalRows: t } = await fetchAllPages(nextPage);
      rows = [...rows, ...moreRows];
      if (totalRows === null && t !== null) totalRows = t;
    }
  }

  return {
    rows,
    totalRows,
    returnedRows: rows.length,
    truncated: totalRows !== null && rows.length < totalRows,
  };
}

function hoursAgo(hours: number): string {
  return new Date(Date.now() - hours * 60 * 60 * 1000).toISOString();
}

function extractFields(rows: unknown[]): string {
  const fieldMap = new Map<string, unknown>();

  for (const row of rows) {
    if (typeof row !== "object" || row === null) continue;
    const r = row as Record<string, unknown>;

    for (const [key, val] of Object.entries(r)) {
      if ((key === "EXTRA" || key === "FIELDS") && typeof val === "object" && val !== null) {
        for (const [subkey, subval] of Object.entries(val as Record<string, unknown>)) {
          const path = `${key}.${subkey}`;
          if (!fieldMap.has(path) && subval !== null && subval !== undefined) {
            fieldMap.set(path, subval);
          }
        }
      } else if (!fieldMap.has(key) && val !== null && val !== undefined) {
        fieldMap.set(key, val);
      }
    }
  }

  if (fieldMap.size === 0) return "  (no fields found in sample)";

  const lines: string[] = [];
  for (const [field, val] of [...fieldMap.entries()].sort()) {
    const example =
      typeof val === "string"
        ? val.length > 100 ? val.slice(0, 100) + "…" : val
        : (JSON.stringify(val) ?? "").slice(0, 100);
    lines.push(`  ${field}: ${example}`);
  }
  return lines.join("\n");
}

function formatRows(rows: unknown[]): string {
  if (!Array.isArray(rows) || rows.length === 0) return "(no results)";

  const lines: string[] = [];

  for (const row of rows) {
    if (typeof row !== "object" || row === null) {
      lines.push(String(row));
      continue;
    }

    const r = row as Record<string, unknown>;

    const ts =
      (r["timestamp"] as string | undefined) ??
      (r["TIMESTAMP"] as string | undefined) ??
      (r["time"] as string | undefined) ??
      "";

    let tsDisplay = ts;
    if (/^\d{18,19}$/.test(ts)) {
      tsDisplay = new Date(Number(ts) / 1_000_000).toISOString();
    } else if (/^\d{13}$/.test(ts)) {
      tsDisplay = new Date(Number(ts)).toISOString();
    }

    const rawLevel =
      (r["level"] as string | undefined) ??
      (r["severity"] as string | undefined) ??
      (r["log_level"] as string | undefined) ??
      (r["java_log_level"] as string | undefined) ??
      "";
    const levelMap: Record<string, string> = { I: "INFO", W: "WARN", E: "ERROR", D: "DEBUG", F: "FATAL" };
    const level = levelMap[rawLevel] ?? rawLevel;

    const service =
      (r["service"] as string | undefined) ??
      (r["container"] as string | undefined) ??
      (
        (r["resource_attributes"] as Record<string, string> | undefined)?.[
          "service.name"
        ]
      ) ??
      "";

    const rawMessage =
      (r["message"] as string | undefined) ??
      (r["msg"] as string | undefined) ??
      (r["body"] as string | undefined) ??
      (r["log"] as string | undefined) ??
      "";

    const logLines = rawMessage
      .split(/\r?\n/)
      .map((l) => l.trim())
      .filter(Boolean);

    const parts = [tsDisplay, level.toUpperCase(), service]
      .filter(Boolean)
      .join(" | ");

    if (logLines.length <= 1) {
      lines.push(`[${parts}] ${logLines[0] ?? "(empty)"}`);
    } else {
      lines.push(`[${parts}] (${logLines.length} lines)`);
      for (const l of logLines) {
        lines.push(`  ${l}`);
      }
    }
  }

  return lines.join("\n");
}

const server = new McpServer({
  name: "observe-mcp",
  version: "1.0.0",
});

server.tool(
  "observe_query",
  "Run a raw OPAL pipeline query against Observe. Returns up to rowCount rows.",
  {
    pipeline: z
      .string()
      .describe(
        "OPAL pipeline string, e.g. 'filter service = \"api-server\" | limit 50'"
      ),
    dataset_path: z
      .string()
      .optional()
      .describe(
        "Observe dataset path, e.g. 'Default.Logs'. Falls back to OBSERVE_DEFAULT_DATASET env var."
      ),
    start_time: z
      .string()
      .optional()
      .describe("ISO8601 start time. Defaults to 1 hour ago."),
    end_time: z
      .string()
      .optional()
      .describe("ISO8601 end time. Defaults to now."),
    row_count: z
      .number()
      .optional()
      .describe("Max rows to return (default 200)"),
    raw_json: z
      .boolean()
      .optional()
      .describe("Return raw JSON instead of formatted text. Use only when you need structured data for further OPAL analysis."),
  },
  async ({ pipeline, dataset_path, start_time, end_time, row_count, raw_json }) => {
    const startTime = start_time ?? hoursAgo(1);
    const endTime = end_time ?? new Date().toISOString();

    const result = await observeQuery(
      pipeline,
      startTime,
      endTime,
      row_count,
      dataset_path
    );

    const meta = result.truncated
      ? `Showing ${result.returnedRows} of ${result.totalRows} rows (truncated — increase row_count to see more)\n\n`
      : `Showing ${result.returnedRows} row(s)\n\n`;

    const body = raw_json
      ? JSON.stringify(result.rows, null, 2)
      : formatRows(result.rows);

    return {
      content: [{ type: "text", text: meta + body }],
    };
  }
);

server.tool(
  "search_service_logs",
  "Search Observe logs for a specific service. Convenience wrapper around OPAL.",
  {
    service: z.string().describe("Service name, e.g. 'api-server'"),
    level: z
      .enum(["error", "warn", "info", "debug"])
      .optional()
      .describe("Filter by log level"),
    keyword: z
      .string()
      .optional()
      .describe("Keyword to filter log messages"),
    hours_ago: z
      .number()
      .optional()
      .describe("How many hours back to search (default 1)"),
    limit: z.number().optional().describe("Max rows (default 100)"),
    dataset_path: z
      .string()
      .optional()
      .describe(
        "Observe dataset path. Falls back to OBSERVE_DEFAULT_DATASET env var."
      ),
  },
  async ({ service, level, keyword, hours_ago, limit, dataset_path }) => {
    const parts = [`filter service = "${service.replace(/"/g, '\\"')}"`];
    if (level) parts.push(`filter level = "${level}"`);
    if (keyword) parts.push(`filter message ~ "${keyword.replace(/"/g, '\\"')}"`);
    parts.push(`limit ${limit ?? 100}`);

    const pipeline = parts.join("\n| ");
    const startTime = hoursAgo(hours_ago ?? 1);
    const endTime = new Date().toISOString();

    const result = await observeQuery(
      pipeline,
      startTime,
      endTime,
      limit ?? 100,
      dataset_path
    );

    const meta = result.truncated
      ? `Showing ${result.returnedRows} of ${result.totalRows} rows (truncated — increase limit to see more)\n\n`
      : "";

    return {
      content: [{ type: "text", text: meta + formatRows(result.rows) }],
    };
  }
);

server.tool(
  "search_entity_logs",
  "Search Observe logs filtered by a specific field value — useful for correlating logs to a particular entity such as a user ID, request ID, device ID, or any other identifier.",
  {
    field_name: z
      .string()
      .describe("Field name to filter on, e.g. 'userId', 'requestId', 'deviceId'"),
    field_value: z
      .string()
      .describe("Value to match against the field"),
    service: z
      .string()
      .optional()
      .describe("Optional service name to narrow results"),
    hours_ago: z
      .number()
      .optional()
      .describe("How many hours back to search (default 2)"),
    limit: z.number().optional().describe("Max rows (default 100)"),
    dataset_path: z
      .string()
      .optional()
      .describe(
        "Observe dataset path. Falls back to OBSERVE_DEFAULT_DATASET env var."
      ),
  },
  async ({ field_name, field_value, service, hours_ago, limit, dataset_path }) => {
    if (!/^[a-zA-Z0-9_.]+$/.test(field_name)) {
      return {
        content: [{ type: "text", text: `Invalid field_name "${field_name}". Only alphanumeric characters, underscores, and dots are allowed.` }],
      };
    }

    const parts: string[] = [];
    if (service) parts.push(`filter service = "${service.replace(/"/g, '\\"')}"`);
    parts.push(`filter string(${field_name}) = "${field_value.replace(/"/g, '\\"')}" or message ~ "${field_value.replace(/"/g, '\\"')}"`);
    parts.push(`limit ${limit ?? 100}`);

    const pipeline = parts.join("\n| ");
    const startTime = hoursAgo(hours_ago ?? 2);
    const endTime = new Date().toISOString();

    const result = await observeQuery(
      pipeline,
      startTime,
      endTime,
      limit ?? 100,
      dataset_path
    );

    const meta = result.truncated
      ? `Showing ${result.returnedRows} of ${result.totalRows} rows (truncated — increase limit to see more)\n\n`
      : "";

    return {
      content: [{ type: "text", text: meta + formatRows(result.rows) }],
    };
  }
);

server.tool(
  "get_dataset_schema",
  "Return cached field names, example values, and suggested OPAL filter snippets for a dataset. Instant — no API call. Call this before writing any OPAL query. Generate the cache by running the discover script externally.",
  {
    dataset_path: z
      .string()
      .optional()
      .describe("Dataset path. Falls back to OBSERVE_DEFAULT_DATASET. Use list_datasets to find paths."),
  },
  async ({ dataset_path }) => {
    const path = dataset_path ?? DEFAULT_DATASET;

    if (!FIELD_SCHEMA.generatedAt) {
      return {
        content: [{
          type: "text",
          text: "No schema cache found. Generate data/fields.json by sampling your datasets, then restart the MCP server. Use inspect_dataset for a live field sample instead.",
        }],
      };
    }

    const schema = FIELD_SCHEMA.datasets[path];
    if (!schema) {
      const known = Object.keys(FIELD_SCHEMA.datasets).join("\n  ");
      return {
        content: [{
          type: "text",
          text: `No cached schema for "${path}".\n\nCached datasets:\n  ${known}`,
        }],
      };
    }

    if (schema.error) {
      return {
        content: [{ type: "text", text: `Schema for "${path}" has an error: ${schema.error}` }],
      };
    }

    const lines: string[] = [
      `Dataset: ${path}`,
      `Schema sampled: ${schema.sampledAt}  (${schema.rowCount} rows)`,
      `Cache generated: ${FIELD_SCHEMA.generatedAt}`,
      "",
      "## Fields",
    ];

    for (const [field, meta] of Object.entries(schema.fields).sort()) {
      lines.push(`  ${field}`);
      lines.push(`    example : ${meta.example}`);
      if (meta.filter) {
        lines.push(`    filter  : ${meta.filter.description}`);
        const opalLines = meta.filter.opal.split("\n").map((l) => `              ${l}`);
        lines.push(`    opal    : ${opalLines.join("\n")}`);
      }
    }

    lines.push("");
    lines.push("## Tip");
    lines.push("EXTRA.* and FIELDS.* are nested — use make_col to promote before filtering:");
    lines.push("  make_col action:string(EXTRA.action)");
    lines.push("  filter action = \"create_order\"");

    return { content: [{ type: "text", text: lines.join("\n") }] };
  }
);

server.tool(
  "inspect_dataset",
  "Sample a dataset to discover available field names and example values. Call this before writing OPAL queries so you know exactly which fields to filter on.",
  {
    dataset_path: z
      .string()
      .optional()
      .describe("Observe dataset path. Falls back to OBSERVE_DEFAULT_DATASET env var."),
    sample_size: z
      .number()
      .optional()
      .describe("Number of rows to sample (default 5). More rows = better field coverage."),
    pipeline: z
      .string()
      .optional()
      .describe("Optional OPAL filter to scope the sample, e.g. 'filter service = \"api-server\"'. Defaults to no filter."),
  },
  async ({ dataset_path, sample_size, pipeline }) => {
    const n = sample_size ?? 5;
    const opal = pipeline ? `${pipeline}\nlimit ${n}` : `limit ${n}`;
    const result = await observeQuery(opal, hoursAgo(24), new Date().toISOString(), n, dataset_path);

    if (result.rows.length === 0) {
      return {
        content: [{ type: "text", text: "(no rows found — try a wider time range or different dataset)" }],
      };
    }

    const dataset = dataset_path ?? DEFAULT_DATASET;
    const fields = extractFields(result.rows);

    const text = [
      `Dataset: ${dataset}`,
      `Sampled ${result.rows.length} row(s) from the last 24 hours.`,
      "",
      "## Available fields",
      fields,
      "",
      "## Tips",
      "- Top-level fields (e.g. service, level, message) can be used directly in OPAL filter/sort.",
      "- EXTRA.* and FIELDS.* are nested — access with EXTRA.key or FIELDS.key in OPAL.",
      "- Use make_col to promote nested fields: make_col action:string(EXTRA.action)",
    ].join("\n");

    return { content: [{ type: "text", text }] };
  }
);

server.tool(
  "list_datasets",
  "List all datasets in Observe, optionally filtered by name keyword. Use this to discover dataset paths before running queries.",
  {
    filter: z
      .string()
      .optional()
      .describe("Case-insensitive keyword to filter dataset names, e.g. 'logs', 'metrics'"),
  },
  async ({ filter }) => {
    const res = await fetch(`${BASE_URL}/v1/meta`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${CUSTOMER_ID} ${TOKEN}`,
      },
      body: JSON.stringify({
        query: "{ datasetSearch { dataset { id name path } } }",
      }),
      signal: AbortSignal.timeout(30000),
    });

    if (!res.ok) {
      const text = await res.text();
      throw new Error(`Observe API error ${res.status}: ${text}`);
    }

    const data = (await res.json()) as {
      data: { datasetSearch: Array<{ dataset: { id: string; name: string; path: string } }> };
    };

    let datasets = data.data.datasetSearch.map((d) => d.dataset);

    if (filter) {
      const lower = filter.toLowerCase();
      datasets = datasets.filter(
        (d) => d.name.toLowerCase().includes(lower) || d.path.toLowerCase().includes(lower)
      );
    }

    const rows = datasets.map((d) => `${d.id}\t${d.path}`).join("\n");
    const header = `id\tpath\n${"-".repeat(80)}\n`;
    return {
      content: [
        {
          type: "text",
          text: `${header}${rows}\n\nTotal: ${datasets.length} dataset(s). Use the path value as dataset_path in observe_query.`,
        },
      ],
    };
  }
);

const OPAL_DOCS = `
# How to Query Observe Logs

## Recommended workflow

1. **Find the dataset** — call \`list_datasets\` (filter: "logs", "metrics", etc.) to get the path.
2. **Get field schema** — call \`get_dataset_schema\` (instant, cached). This gives you exact field
   names, example values, and ready-to-use OPAL filter snippets. Use this first, every time.
   If the cache is missing or stale, fall back to \`inspect_dataset\` (live API sample).
3. **Run a targeted query** — use the field names + filter snippets from step 2.
   Prefer \`search_service_logs\` or \`search_entity_logs\` for common patterns.
   Use \`observe_query\` for anything custom.
4. **Narrow via OPAL, not code** — filter/count/aggregate with \`filter\`, \`statsby\`, \`sort\`.
   Never post-process the output with scripts.
5. If you get 0 rows: widen \`hours_ago\`, or re-check field names with \`get_dataset_schema\`.

---

# OPAL — Observe's Query Language

OPAL is a pipeline-based query language. Each step transforms the dataset:
  input → verb → verb → ... → output

Verbs are chained with newlines (no separator needed). You can also use \`|\` explicitly.

---

## Core Verbs

### filter
Keep only rows matching a predicate.
  filter severity = "error"
  filter status_code != 200
  filter count >= 5 and count <= 100
  filter message ~ "timeout"          // case-insensitive contains
  filter message ~ /^ERROR.*/         // regex
  filter * ~ "someId"                 // search all fields
  filter not severity = "info"
  filter contains(log, "ERROR")       // case-sensitive

Tilde (~) is case-insensitive match. Use contains() for case-sensitive.
Use !~ to negate a match.

### make_col
Add or transform columns.
  make_col status:string(FIELDS.status)
  make_col level:string(EXTRA.level)
  make_col ts:from_milliseconds(int64(FIELDS.timestamp))
  make_col path:string(EXTRA.path)

Access nested JSON via FIELDS.key or EXTRA.key or FIELDS["key name"].

### pick_col
Select (and optionally rename) only certain columns for output.
  pick_col timestamp, service, message, level
  pick_col ts:timestamp, svc:service, msg:message

### statsby
Aggregate data — like GROUP BY in SQL.
  statsby count(), group_by(service)
  statsby count(), avg(duration), group_by(service, level)
  statsby count(), group_by(bin_time(1m))   // count per minute

### sort
  sort timestamp desc
  sort count desc, service asc

### limit
  limit 100

### union
Combine two datasets.
  union @otherDataset

---

## Common Functions

| Function | Example | Description |
|---|---|---|
| string() | string(FIELDS.x) | Cast to string |
| int64() | int64(FIELDS.count) | Cast to integer |
| float64() | float64(FIELDS.val) | Cast to float |
| contains() | contains(msg, "foo") | Case-sensitive substring |
| match_regex() | match_regex(msg, "foo.*") | Regex match |
| extract_regex() | extract_regex(msg, "id=(?P<id>\\\\S+)") | Extract named groups |
| parse_kvs() | parse_kvs(FIELDS.log) | Parse key=value pairs |
| trim() | trim(string(FIELDS.x), "\\r\\n") | Strip chars |
| from_milliseconds() | from_milliseconds(int64(ts)) | Unix ms → timestamp |
| parse_timestamp() | parse_timestamp(s, "2006-01-02") | Custom format → timestamp |
| bin_time() | bin_time(1m) | Bucket timestamp to interval |
| count() | count() | Row count (in statsby) |
| avg() | avg(duration) | Average (in statsby) |
| sum() | sum(bytes) | Sum (in statsby) |

---

## Subqueries
  @errors <- @ {
    filter level = "error"
  }
  <- @errors {
    statsby count(), group_by(service)
  }

---

## Practical Log Search Examples

Search for errors from a service in the last hour:
  filter service = "api-server"
  filter level = "error"
  limit 100

Find logs correlated to a specific entity ID:
  filter string(userId) = "abc-123"
  sort timestamp desc
  limit 50

Count errors by service:
  filter level = "error"
  statsby count(), group_by(service)
  sort count desc

Find 5xx responses:
  filter string(status_code) ~ /^5.*/
  sort timestamp desc
  limit 100

Extract and count by a nested field:
  make_col action:string(EXTRA.action)
  filter action != null
  statsby count(), group_by(action)
  sort count desc

---

## Tips
- OPAL is case-sensitive for field names and string equality (= operator)
- ~ operator is case-insensitive; use contains() for case-sensitive substring
- Access structured log fields via FIELDS.key or EXTRA.key
- Use extract_regex() with named groups (?P<name>...) to parse unstructured logs
- bin_time() in statsby enables time-series aggregation
- Docs: https://docs.observeinc.com/docs/what-is-opal
`;

server.tool(
  "observe_docs",
  "Show OPAL query language reference and examples for writing Observe queries. Call this before writing OPAL pipelines.",
  {},
  async () => ({
    content: [{ type: "text", text: OPAL_DOCS }],
  })
);

const transport = new StdioServerTransport();
await server.connect(transport);
