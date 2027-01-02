/* eslint-disable no-console */
import { execFileSync } from 'node:child_process';
import { restoreBackup } from '@/lib/backup/archive';

// Takes the target from RESTORE_DATABASE_URL only, never from .env's DATABASE_URL, so the live
// database can't be picked by accident.
const file = process.argv[2];
const databaseUrl = process.env.RESTORE_DATABASE_URL;

if (!file || !databaseUrl) {
  console.error('Usage: RESTORE_DATABASE_URL=<new empty database> pnpm db:restore <backup.zip>');
  process.exit(1);
}

execFileSync('prisma', ['migrate', 'deploy'], {
  env: { ...process.env, DATABASE_URL: databaseUrl },
  stdio: 'inherit',
});

const manifest = await restoreBackup(databaseUrl, file);

console.table(manifest.tables);
console.log(`Restored the backup from ${manifest.createdAt}`);
