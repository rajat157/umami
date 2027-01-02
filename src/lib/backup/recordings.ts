import { Client } from 'pg';

export const KEEP_RECORDINGS_DAYS = 14;

// Everything recorded up to here was cleared out once, on request, to free database space.
const CLEARED_UNTIL = '2027-01-02T07:55:00Z';

// Shrinking the table locks it for a moment, so skip it for small clean-ups.
const SHRINK_THRESHOLD = 1000;

/**
 * Deletes session recordings older than `days` or from before the clear-out, except for visits
 * someone saved in Umami.
 */
export async function deleteOldRecordings(connectionString: string, days = KEEP_RECORDINGS_DAYS) {
  const url = new URL(connectionString);
  const schema = url.searchParams.get('schema') || 'public';
  url.searchParams.delete('schema');

  const client = new Client({ connectionString: url.toString() });
  await client.connect();

  try {
    await client.query(`select set_config('search_path', $1, false)`, [schema]);

    const { rowCount } = await client.query(
      `delete from session_replay r
       where r.created_at < greatest(now() - make_interval(days => $1), $2::timestamptz)
         and not exists (
           select 1 from session_replay_saved s
           where s.website_id = r.website_id and s.visit_id = r.visit_id
         )`,
      [days, CLEARED_UNTIL],
    );
    const deleted = rowCount ?? 0;

    // A delete alone keeps the space reserved for this table. This gives it back to the database.
    if (deleted >= SHRINK_THRESHOLD) await client.query('vacuum full session_replay');

    return deleted;
  } finally {
    await client.end();
  }
}
