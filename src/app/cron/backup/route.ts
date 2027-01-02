import { timingSafeEqual } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { del, get, list, put } from '@vercel/blob';
import { createBackup } from '@/lib/backup/archive';
import { deleteOldRecordings } from '@/lib/backup/recordings';
import { getExpiredBackups } from '@/lib/backup/retention';

export const dynamic = 'force-dynamic';
export const maxDuration = 300;

const PREFIX = 'umami-backups/daily/';

function isAuthorized(request: Request) {
  const secret = process.env.CRON_SECRET;

  if (!secret) return false;

  const actual = Buffer.from(request.headers.get('authorization') ?? '');
  const expected = Buffer.from(`Bearer ${secret}`);

  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

async function listBackups() {
  const names: string[] = [];
  let cursor: string | undefined;

  do {
    const page = await list({ prefix: PREFIX, cursor });
    names.push(...page.blobs.map(blob => blob.pathname));
    cursor = page.hasMore ? page.cursor : undefined;
  } while (cursor);

  return names;
}

/** Fetches the newest backup. Without it the next one still works, but reads every row again. */
async function downloadLatest(names: string[], file: string) {
  const latest = names
    .filter(name => name.endsWith('.zip'))
    .sort()
    .at(-1);

  if (!latest) return undefined;

  const result = await get(latest, { access: 'private' });

  if (result?.statusCode !== 200) throw new Error(`Could not read ${latest}.`);

  await pipeline(Readable.fromWeb(result.stream as any), createWriteStream(file));

  return file;
}

// Called once a day by Vercel Cron (see vercel.json). Lives outside /api so it stays out of the
// published API contract.
export async function GET(request: Request) {
  if (!isAuthorized(request)) {
    return Response.json({ error: 'Unauthorized' }, { status: 401 });
  }

  const dir = await mkdtemp(path.join(tmpdir(), 'umami-backup-'));

  try {
    const file = path.join(dir, 'backup.zip');
    const databaseUrl = process.env.DATABASE_URL_UNPOOLED || process.env.DATABASE_URL;

    if (!databaseUrl) throw new Error('DATABASE_URL is not defined.');

    const previous = await downloadLatest(await listBackups(), path.join(dir, 'previous.zip'));
    const { manifest, size, bytesRead, reusedDays } = await createBackup(databaseUrl, file, {
      previous,
    });
    const pathname = `${PREFIX}umami-${manifest.createdAt.slice(0, 10)}.zip`;

    await put(pathname, createReadStream(file), {
      access: 'private',
      allowOverwrite: true,
      contentType: 'application/zip',
      multipart: true,
    });

    // Only reached after a good upload, so a failing backup never removes an older one.
    const expired = getExpiredBackups(await listBackups());

    if (expired.length) await del(expired);

    const recordingsDeleted = await deleteOldRecordings(databaseUrl).catch(error => {
      console.error('Deleting old recordings failed', error);
      return null;
    });

    const result = {
      pathname,
      size,
      bytesRead,
      reusedDays,
      tables: manifest.tables,
      deleted: expired.length,
      recordingsDeleted,
    };
    console.log('Backup saved', JSON.stringify(result));

    return Response.json(result);
  } catch (error) {
    console.error('Backup failed', error);

    return Response.json({ error: 'Backup failed' }, { status: 500 });
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}
