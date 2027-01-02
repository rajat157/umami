# Backups

Every day around 03:00 UTC, Vercel Cron calls `/cron/backup`. It saves your Umami data as one zip
in the private Blob store `umami-backups`, which is separate from the database.

- **Inside the zip:** CSV files (open in Excel or Sheets) and `manifest.json` with row counts. Big
  tables are folders with one file per day, such as `website_event/2027-01-01.csv` for pageviews and
  events. `website.csv` maps website IDs to names.
- **Not inside:** session recordings (`session_replay`). `pnpm db:backup --recordings` includes them.
- **Light on the database:** days that didn't change are copied from the previous backup. Neon's free
  plan suspends a database after 5 GB of transfer a month, so reading everything daily would lock it.
- **Kept:** the newest 30 backups, plus the first of each month for 12 months.
- **Treat zips as secret.** They hold password hashes, 2FA secrets and visitor data.

## Old recordings are deleted

After each good backup, the same job deletes session recordings older than 14 days, so they can't
fill the database. Visits saved under Replays are kept. Stats are not touched. The cutoff is
`KEEP_RECORDINGS_DAYS` in `src/lib/backup/recordings.ts`.

`umami-backups/umami-2027-01-02.zip` is a full copy from 2 January 2027 with the recordings up to then.

## Read the data while the database is down

Vercel dashboard > Storage > `umami-backups` > `umami-backups/daily` > download the
newest zip. Umami itself isn't needed.

## Get Umami running again

1. Download the newest zip, as above.
2. Create a new, empty Postgres database (for example in Vercel > Storage > Neon).
3. Load the backup, using the new database's direct (unpooled) URL:

   ```bash
   RESTORE_DATABASE_URL='postgresql://...' pnpm db:restore umami-YYYY-MM-DD.zip
   ```

   It stops without changing anything if that database already holds Umami data.
4. In the Vercel project, point `DATABASE_URL` and `DATABASE_URL_UNPOOLED` at the new database and
   redeploy. Keep `APP_SECRET` the same.

Events after the last backup, and visits while the database was down, are not in the zip.

## Run one by hand

`pnpm db:backup [file.zip] [--recordings]` writes a backup of `DATABASE_URL` to your machine. To check the
daily runs, open Vercel > Observability > Schedules > Cron Jobs > View Logs. A failed run logs
`Backup failed` and is not retried until the next day.

## Setup

- A **private** Blob store connected to the project.
- `CRON_SECRET`, a random string. Without it the endpoint refuses every call.
