import { createWriteStream } from 'node:fs';
import { readFile, stat } from 'node:fs/promises';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import JSZip from 'jszip';
import { Client, escapeIdentifier } from 'pg';
import { from as copyFrom, to as copyTo } from 'pg-copy-streams';

const MANIFEST = 'manifest.json';
const MIGRATIONS_TABLE = '_prisma_migrations';

export interface BackupManifest {
  format: 1;
  createdAt: string;
  lastMigration: string | null;
  tables: Record<string, number>;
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

/** Writes every table as a CSV file into one zip, all read from a single point in time. */
export async function createBackup(connectionString: string, file: string) {
  const { client, schema } = connect(connectionString);
  await client.connect();

  try {
    await client.query('begin transaction isolation level repeatable read read only');
    await client.query(`set local timezone to 'UTC'`);
    await client.query('set local datestyle to ISO');

    const columns = await getColumns(client, schema);

    if (!columns.size) throw new Error(`No tables found in schema "${schema}".`);

    const manifest: BackupManifest = {
      format: 1,
      createdAt: new Date().toISOString(),
      lastMigration: await getLastMigration(client, schema),
      tables: {},
    };
    const zip = new JSZip();

    // The zip reads its entries one after another. Each generator starts its COPY only when its
    // turn comes, because a Postgres connection can run one COPY at a time.
    for (const [table, names] of columns) {
      const target = `${escapeIdentifier(schema)}.${escapeIdentifier(table)}`;
      const sql = `copy ${target} (${names.map(escapeIdentifier).join(', ')}) to stdout with (format csv, header)`;

      zip.file(
        `${table}.csv`,
        Readable.from(
          (async function* () {
            const stream = client.query(copyTo(sql));
            yield* stream;
            manifest.tables[table] = stream.rowCount;
          })(),
          { objectMode: false },
        ),
      );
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

    if (Object.keys(manifest.tables).length !== columns.size) {
      throw new Error('Backup is incomplete: some tables were not written.');
    }

    return { manifest, size: (await stat(file)).size };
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
      const csv = zip.file(`${table}.csv`);

      if (!csv) throw new Error(`Backup is damaged: ${table}.csv is missing.`);

      // Name the columns, so a backup from an older version still fits a newer table.
      const header = (await csv.async('string')).split(/\r?\n/, 1)[0];
      const stream = client.query(
        copyFrom(`copy ${qualify(table)} (${header}) from stdin with (format csv, header)`),
      );
      await pipeline(csv.nodeStream(), stream);

      if (stream.rowCount !== manifest.tables[table]) {
        throw new Error(
          `${table}: restored ${stream.rowCount} rows, expected ${manifest.tables[table]}.`,
        );
      }
    }

    await client.query('commit');

    return manifest;
  } finally {
    // Ending the connection without a commit rolls everything back.
    await client.end();
  }
}
