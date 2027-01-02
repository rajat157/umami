import { createWriteStream } from 'node:fs';
import { readFile, stat } from 'node:fs/promises';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import JSZip from 'jszip';
import { Client, escapeIdentifier } from 'pg';
import { from as copyFrom, to as copyTo } from 'pg-copy-streams';

const MANIFEST = 'manifest.json';
const MIGRATIONS_TABLE = '_prisma_migrations';
const UNDATED = 'undated';

// Session recordings are bulky, so they are left out unless asked for.
const RECORDINGS_TABLE = 'session_replay';

// Tables that grow all the time are stored as one file per UTC day of `created_at`. Days that did
// not change are taken from the previous backup instead of being read from the database again:
// hosted databases limit how much data may leave them each month.
const DAILY_TABLES = new Set([
  'error_event',
  'event_data',
  'heatmap_event',
  'revenue',
  'session',
  'session_data',
  'session_link',
  'website_event',
]);

export interface BackupManifest {
  format: 1 | 2;
  createdAt: string;
  lastMigration: string | null;
  tables: Record<string, number>;
  /** Table > day > row count and content hash. */
  days?: Record<string, Record<string, string>>;
  skipped?: string[];
}

export interface BackupOptions {
  /** An earlier backup file to take unchanged days from. */
  previous?: string;
  includeRecordings?: boolean;
}

function connect(connectionString: string) {
  const url = new URL(connectionString);
  // `schema` is a Prisma-only parameter that Postgres itself does not know.
  const schema = url.searchParams.get('schema') || 'public';
  url.searchParams.delete('schema');

  return { client: new Client({ connectionString: url.toString() }), schema };
}

async function getColumns(client: Client, schema: string) {
  const { rows } = await client.query<{ table: string; column: string }>(
    `select c.table_name as table, c.column_name as column
     from information_schema.columns c
     join information_schema.tables t using (table_schema, table_name)
     where c.table_schema = $1 and t.table_type = 'BASE TABLE' and c.table_name <> $2
     order by c.table_name, c.ordinal_position`,
    [schema, MIGRATIONS_TABLE],
  );
  const tables = new Map<string, string[]>();

  for (const { table, column } of rows) {
    tables.set(table, [...(tables.get(table) ?? []), column]);
  }

  return tables;
}

async function getLastMigration(client: Client, schema: string): Promise<string | null> {
  const name = `${escapeIdentifier(schema)}.${escapeIdentifier(MIGRATIONS_TABLE)}`;
  const { rows } = await client.query('select to_regclass($1) is not null as found', [name]);

  if (!rows[0].found) return null;

  const result = await client.query(
    `select migration_name from ${name} where finished_at is not null
     order by migration_name desc limit 1`,
  );

  return result.rows[0]?.migration_name ?? null;
}

async function getDays(client: Client, target: string) {
  const { rows } = await client.query<{ day: string; fingerprint: string }>(
    `select coalesce(to_char(created_at, 'YYYY-MM-DD'), '${UNDATED}') as day,
            count(*) || ':' || sum(hashtextextended(t::text, 0)) as fingerprint
     from ${target} t group by 1 order by 1`,
  );

  return rows;
}

function getDayFilter(day: string) {
  return day === UNDATED
    ? 'created_at is null'
    : `created_at >= '${day}' and created_at < date '${day}' + 1`;
}

async function readPrevious(file?: string) {
  if (!file) return null;

  const zip = await JSZip.loadAsync(await readFile(file));
  const entry = zip.file(MANIFEST);
  const manifest: BackupManifest | null = entry ? JSON.parse(await entry.async('string')) : null;

  return manifest?.days ? { zip, days: manifest.days } : null;
}

/** Writes the tables as CSV files into one zip, all read from a single point in time. */
export async function createBackup(
  connectionString: string,
  file: string,
  { previous, includeRecordings = false }: BackupOptions = {},
) {
  const before = await readPrevious(previous);
  const { client, schema } = connect(connectionString);
  await client.connect();

  try {
    await client.query('begin transaction isolation level repeatable read read only');
    await client.query(`set local timezone to 'UTC'`);
    await client.query('set local datestyle to ISO');

    const columns = await getColumns(client, schema);

    if (!columns.size) throw new Error(`No tables found in schema "${schema}".`);

    const skipped = includeRecordings ? [] : [RECORDINGS_TABLE];
    const days: Record<string, Record<string, string>> = {};
    const manifest: BackupManifest = {
      format: 2,
      createdAt: new Date().toISOString(),
      lastMigration: await getLastMigration(client, schema),
      tables: {},
      days,
      skipped,
    };
    const zip = new JSZip();
    let reusedDays = 0;
    let bytesRead = 0;

    // The zip reads its entries one after another. Each generator starts its COPY only when its
    // turn comes, because a Postgres connection can run one COPY at a time.
    const addCopy = (name: string, table: string, source: string) => {
      zip.file(
        name,
        Readable.from(
          (async function* () {
            const stream = client.query(
              copyTo(`copy ${source} to stdout with (format csv, header)`),
            );
            for await (const chunk of stream) {
              bytesRead += chunk.length;
              yield chunk;
            }
            manifest.tables[table] += stream.rowCount;
          })(),
          { objectMode: false },
        ),
      );
    };

    for (const [table, names] of columns) {
      if (skipped.includes(table)) continue;

      const target = `${escapeIdentifier(schema)}.${escapeIdentifier(table)}`;
      const list = names.map(escapeIdentifier).join(', ');
      manifest.tables[table] = 0;

      if (!DAILY_TABLES.has(table)) {
        addCopy(`${table}.csv`, table, `${target} (${list})`);
        continue;
      }

      days[table] = {};

      for (const { day, fingerprint } of await getDays(client, target)) {
        const name = `${table}/${day}.csv`;
        const unchanged = before?.days[table]?.[day] === fingerprint && before.zip.file(name);
        days[table][day] = fingerprint;

        if (unchanged) {
          zip.file(name, await unchanged.async('nodebuffer'));
          manifest.tables[table] += Number(fingerprint.split(':')[0]);
          reusedDays += 1;
        } else {
          addCopy(name, table, `(select ${list} from ${target} where ${getDayFilter(day)})`);
        }
      }
    }

    // Last entry, so the row counts above are known by the time it is read.
    zip.file(
      MANIFEST,
      Readable.from(
        (async function* () {
          yield Buffer.from(JSON.stringify(manifest, null, 2));
        })(),
        { objectMode: false },
      ),
    );

    await pipeline(
      zip.generateNodeStream({ streamFiles: true, compression: 'DEFLATE' }),
      createWriteStream(file),
    );

    for (const [table, parts] of Object.entries(days)) {
      const expected = Object.values(parts).reduce((sum, v) => sum + Number(v.split(':')[0]), 0);

      if (manifest.tables[table] !== expected) {
        throw new Error(`${table}: saved ${manifest.tables[table]} rows, expected ${expected}.`);
      }
    }

    return { manifest, size: (await stat(file)).size, bytesRead, reusedDays };
  } finally {
    await client.end();
  }
}

/** Loads a backup into a migrated database that holds no websites or events yet. */
export async function restoreBackup(connectionString: string, file: string) {
  const zip = await JSZip.loadAsync(await readFile(file));
  const entry = zip.file(MANIFEST);

  if (!entry) throw new Error(`Not an Umami backup: ${MANIFEST} is missing.`);

  const manifest: BackupManifest = JSON.parse(await entry.async('string'));
  const { client, schema } = connect(connectionString);
  const qualify = (table: string) => `${escapeIdentifier(schema)}.${escapeIdentifier(table)}`;
  await client.connect();

  try {
    await client.query('begin');

    const existing = await getColumns(client, schema);
    const missing = Object.keys(manifest.tables).filter(table => !existing.has(table));

    if (missing.length) {
      throw new Error(`The database has no table for: ${missing.join(', ')}.`);
    }

    const { rows } = await client.query(
      `select exists(select 1 from ${qualify('website')})
           or exists(select 1 from ${qualify('website_event')}) as used`,
    );

    if (rows[0].used) {
      throw new Error('The database already holds Umami data. Restore into a new, empty one.');
    }

    // Migrations seed a default admin, which the backup's own users replace.
    await client.query(`truncate ${[...existing.keys()].map(qualify).join(', ')}`);

    // `user` first: other tables have foreign keys to it.
    const tables = Object.keys(manifest.tables).sort(
      (a, b) => Number(b === 'user') - Number(a === 'user'),
    );

    for (const table of tables) {
      const parts = manifest.days?.[table]
        ? Object.keys(manifest.days[table]).map(day => `${table}/${day}.csv`)
        : [`${table}.csv`];
      let rowCount = 0;

      for (const name of parts) {
        const csv = zip.file(name);

        if (!csv) throw new Error(`Backup is damaged: ${name} is missing.`);

        // Name the columns, so a backup from an older version still fits a newer table.
        const header = (await csv.async('string')).split(/\r?\n/, 1)[0];
        const stream = client.query(
          copyFrom(`copy ${qualify(table)} (${header}) from stdin with (format csv, header)`),
        );
        await pipeline(csv.nodeStream(), stream);
        rowCount += stream.rowCount;
      }

      if (rowCount !== manifest.tables[table]) {
        throw new Error(`${table}: restored ${rowCount} rows, expected ${manifest.tables[table]}.`);
      }
    }

    await client.query('commit');

    return manifest;
  } finally {
    // Ending the connection without a commit rolls everything back.
    await client.end();
  }
}
