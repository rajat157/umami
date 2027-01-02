export const KEEP_DAILY = 30;
export const KEEP_MONTHLY = 12;

const NAME = /umami-(\d{4}-\d{2})-\d{2}\.zip$/;

/**
 * Picks the backups to delete: everything except the newest 30, and the first backup of each of
 * the newest 12 months. Counts backups rather than days, so an outage never ages them out.
 */
export function getExpiredBackups(pathnames: string[]): string[] {
  const backups = pathnames.filter(name => NAME.test(name)).sort();
  const keep = new Set(backups.slice(-KEEP_DAILY));
  const firstOfMonth = new Map<string, string>();

  for (const name of backups) {
    const month = name.slice(-14, -7);
    if (!firstOfMonth.has(month)) firstOfMonth.set(month, name);
  }

  for (const name of [...firstOfMonth.values()].slice(-KEEP_MONTHLY)) keep.add(name);

  return backups.filter(name => !keep.has(name));
}
