/**
 * The small JSON helpers the Python implementation got from ``json.dumps``.
 *
 * Receipts are compared and replayed byte-for-byte across restarts, so their key order
 * must be stable. ``JSON.stringify`` preserves insertion order instead; this sorts keys
 * the way ``sort_keys=True`` did.
 */

function sorted(value: unknown): unknown {
  if (Array.isArray(value)) return value.map((item) => sorted(item));
  if (value !== null && typeof value === 'object') {
    if (value instanceof Uint8Array || value instanceof Date) return value;
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value as Record<string, unknown>).sort()) {
      const item = (value as Record<string, unknown>)[key];
      if (item !== undefined) out[key] = sorted(item);
    }
    return out;
  }
  return value;
}

export interface DumpsOptions {
  sortKeys?: boolean;
  indent?: number | null;
}

/** Serialise like ``json.dumps(value, sort_keys=..., separators=(',', ':'))``. */
export function jsonDumps(value: unknown, options: DumpsOptions = {}): string {
  const prepared = options.sortKeys === false ? value : sorted(value);
  return JSON.stringify(prepared, null, options.indent ?? undefined);
}
