import { expect, test } from 'vitest';
import { getExpiredBackups } from './retention';

function daily(start: string, days: number) {
  return Array.from({ length: days }, (_, i) => {
    const date = new Date(Date.parse(start) + i * 86400000).toISOString().slice(0, 10);
    return `umami-backups/umami-${date}.zip`;
  });
}

test('keeps everything while there are 30 or fewer', () => {
  expect(getExpiredBackups(daily('2026-01-01', 30))).toEqual([]);
});

test('keeps the newest 30 and the first of each of the newest 12 months', () => {
  const all = daily('2025-01-01', 730);
  const expired = new Set(getExpiredBackups(all));
  const kept = all.filter(name => !expired.has(name));

  expect(kept.slice(-30)).toEqual(all.slice(-30));
  expect(kept.slice(0, -30)).toEqual(
    Array.from(
      { length: 12 },
      (_, i) => `umami-backups/umami-2026-${String(i + 1).padStart(2, '0')}-01.zip`,
    ).filter(name => !all.slice(-30).includes(name)),
  );
});

test('never touches files it did not create', () => {
  const other = ['umami-backups/keep-me.zip', 'notes.txt'];
  const expired = getExpiredBackups([...other, ...daily('2026-01-01', 60)]);

  expect(expired.length).toBeGreaterThan(0);
  expect(expired.some(name => other.includes(name))).toBe(false);
});
