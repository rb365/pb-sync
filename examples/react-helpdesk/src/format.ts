/** The local time of a PocketBase date ("2026-01-31 12:00:00.000Z"). */
export function time(date: string | undefined): string {
  return date ? new Date(date.replace(" ", "T")).toLocaleTimeString() : "";
}
