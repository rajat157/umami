/* eslint-disable no-console */
import 'dotenv/config';
import { createBackup } from '@/lib/backup/archive';

const databaseUrl = process.env.DATABASE_URL_UNPOOLED || process.env.DATABASE_URL;

if (!databaseUrl) throw new Error('DATABASE_URL is not defined.');

const args = process.argv.slice(2);
const includeRecordings = args.includes('--recordings');
const file =
  args.find(arg => !arg.startsWith('--')) ?? `umami-${new Date().toISOString().slice(0, 10)}.zip`;
const { manifest, size } = await createBackup(databaseUrl, file, { includeRecordings });

console.table(manifest.tables);
console.log(`Saved ${file} (${size} bytes)`);
