import { readSheet } from "read-excel-file/node";

/**
 * Turns an uploaded file into a stream of flat records ({column: value}) for the landing zone.
 *
 * - csv:  delimiter auto-detected (, ; tab |), first row is the header, RFC 4180 quoting.
 * - json: an array of objects, an object wrapping one such array ({"data": [...]}), a single object,
 *         or newline-delimited JSON.
 * - txt:  newline-delimited JSON if the first line is a JSON object, delimited text if the first two
 *         lines agree on a delimiter, otherwise one {"line": ...} record per non-empty line.
 */
export type LandingRecord = Record<string, unknown>;

const DELIMITERS = [",", ";", "\t", "|"] as const;

export function* parseFile(text: string, fileType: string): Generator<LandingRecord> {
  if (text.charCodeAt(0) === 0xfeff) text = text.slice(1); // strip BOM
  switch (fileType) {
    case "csv":
      yield* parseDelimited(csvFileRows(text));
      return;
    case "json":
      yield* parseJson(text);
      return;
    case "txt":
      yield* parseText(text);
      return;
    default:
      throw new Error(`Unsupported file type "${fileType}"`);
  }
}

export async function parseWorkbook(file: Blob): Promise<Iterable<LandingRecord>> {
  const rows = await readSheet(await file.arrayBuffer(), 1);
  const firstDataRow = rows.findIndex((row) => row.some((value) => value !== null));
  if (firstDataRow === -1) throw new Error("The first worksheet is empty.");

  const header = normalizeHeader(rows[firstDataRow].map((value) => String(value ?? "")));

  return (function* () {
    for (let i = firstDataRow + 1; i < rows.length; i++) {
      const row = rows[i];
      if (row.every((value) => value === null)) continue;
      yield Object.fromEntries(header.map((name, column) => [name, row[column] ?? null]));
    }
  })();
}

/** Groups a record stream into arrays of at most `size`. */
export function* batches<T>(items: Iterable<T>, size: number): Generator<T[]> {
  let batch: T[] = [];
  for (const item of items) {
    batch.push(item);
    if (batch.length === size) {
      yield batch;
      batch = [];
    }
  }
  if (batch.length) yield batch;
}

// ---------------------------------------------------------------------------

function firstLine(text: string, from = 0): string {
  const end = text.indexOf("\n", from);
  return text.slice(from, end === -1 ? undefined : end).replace(/\r$/, "");
}

/** Count of `delim` outside double quotes. */
function countOutsideQuotes(line: string, delim: string): number {
  let n = 0;
  let quoted = false;
  for (const ch of line) {
    if (ch === '"') quoted = !quoted;
    else if (ch === delim && !quoted) n++;
  }
  return n;
}

function detectDelimiter(line: string): string | null {
  let best: string | null = null;
  let bestCount = 0;
  for (const d of DELIMITERS) {
    const n = countOutsideQuotes(line, d);
    if (n > bestCount) {
      best = d;
      bestCount = n;
    }
  }
  return best;
}

/** RFC 4180 rows: quoted fields may contain delimiters, doubled quotes and newlines. */
export function* csvRows(text: string, delim: string): Generator<string[]> {
  let row: string[] = [];
  let field = "";
  let quoted = false;
  let i = 0;
  const n = text.length;
  while (i < n) {
    const ch = text[i];
    if (quoted) {
      if (ch === '"') {
        if (text[i + 1] === '"') {
          field += '"';
          i += 2;
          continue;
        }
        quoted = false;
      } else {
        field += ch;
      }
      i++;
      continue;
    }
    if (ch === '"' && field === "") {
      quoted = true;
    } else if (ch === delim) {
      row.push(field);
      field = "";
    } else if (ch === "\n" || ch === "\r") {
      row.push(field);
      field = "";
      yield row;
      row = [];
      if (ch === "\r" && text[i + 1] === "\n") i++;
    } else {
      field += ch;
    }
    i++;
  }
  if (field !== "" || row.length) {
    row.push(field);
    yield row;
  }
}

/** Unique, non-empty header names: blanks become column_N, repeats get _2, _3… */
function normalizeHeader(raw: string[]): string[] {
  const seen = new Map<string, number>();
  return raw.map((h, i) => {
    let name = h.trim() || `column_${i + 1}`;
    const count = seen.get(name.toLowerCase()) ?? 0;
    seen.set(name.toLowerCase(), count + 1);
    if (count) name = `${name}_${count + 1}`;
    return name;
  });
}

function* csvFileRows(text: string): Generator<string[]> {
  const line = firstLine(text.trimStart());
  const delim = detectDelimiter(line);
  const rows = csvRows(text, delim ?? ",");
  if (delim || !line.startsWith('"') || !line.endsWith('"')) {
    yield* rows;
    return;
  }

  // Some exports encode each CSV record as one quoted cell in a second CSV.
  const nonblank = (row: string[]) => row.length !== 1 || row[0].trim() !== "";
  const data = (function* () {
    for (const row of rows) if (nonblank(row)) yield row;
  })();
  const header = data.next().value;
  const sample = data.next().value;
  const inner = header?.length === 1 ? detectDelimiter(header[0]) : null;
  if (header && sample?.length === 1 && inner &&
      countOutsideQuotes(header[0], inner) === countOutsideQuotes(sample[0], inner)) {
    yield* csvRows(header[0], inner);
    yield* csvRows(sample[0], inner);
    for (const row of data) {
      if (row.length !== 1) throw new Error("Expected one quoted CSV record per row.");
      yield* csvRows(row[0], inner);
    }
    return;
  }
  if (header) yield header;
  if (sample) yield sample;
  yield* data;
}

function* parseDelimited(rows: Iterable<string[]>): Generator<LandingRecord> {
  let header: string[] | null = null;
  for (const row of rows) {
    if (row.length === 1 && row[0].trim() === "") continue; // blank line
    if (!header) {
      header = normalizeHeader(row);
      continue;
    }
    const record: LandingRecord = {};
    header.forEach((name, i) => {
      record[name] = i < row.length ? row[i] : null;
    });
    for (let i = header.length; i < row.length; i++) record[`_extra_${i + 1}`] = row[i];
    yield record;
  }
  if (!header) throw new Error("File is empty: no header row found.");
}

function asRecord(value: unknown): LandingRecord {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as LandingRecord)
    : { value };
}

function* parseNdjson(text: string): Generator<LandingRecord> {
  const lines = text.split(/\r?\n/);
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i].trim();
    if (!line) continue;
    try {
      yield asRecord(JSON.parse(line));
    } catch {
      throw new Error(`Line ${i + 1} is not valid JSON.`);
    }
  }
}

function* parseJson(text: string): Generator<LandingRecord> {
  let doc: unknown;
  try {
    doc = JSON.parse(text);
  } catch {
    yield* parseNdjson(text); // not one document: try one JSON value per line
    return;
  }
  if (Array.isArray(doc)) {
    for (const item of doc) yield asRecord(item);
    return;
  }
  if (doc !== null && typeof doc === "object") {
    const arrays = Object.values(doc).filter(Array.isArray);
    if (arrays.length === 1) {
      for (const item of arrays[0]) yield asRecord(item);
      return;
    }
  }
  yield asRecord(doc);
}

function* parseText(text: string): Generator<LandingRecord> {
  const start = text.search(/\S/);
  if (start === -1) return;
  const line1 = firstLine(text, text.lastIndexOf("\n", start) + 1);
  if (line1.trimStart().startsWith("{")) {
    try {
      JSON.parse(line1);
      yield* parseNdjson(text);
      return;
    } catch {
      // not NDJSON, fall through
    }
  }
  const delim = detectDelimiter(line1);
  if (delim) {
    const nextStart = text.indexOf("\n", start);
    const line2 = nextStart === -1 ? "" : firstLine(text, nextStart + 1);
    if (line2 && countOutsideQuotes(line2, delim) === countOutsideQuotes(line1, delim)) {
      yield* parseDelimited(csvRows(text, delim));
      return;
    }
  }
  for (const line of text.split(/\r?\n/)) if (line.trim()) yield { line };
}
