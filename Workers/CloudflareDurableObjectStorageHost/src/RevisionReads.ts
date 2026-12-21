type Binding = string | number | ArrayBuffer | Uint8Array | null;
type Rows = Record<string, unknown>[];
type RetainedRead = { rows: Rows; bytes: number; reusable: boolean };

export class RevisionReads {
  private readonly retained = new Map<string, RetainedRead>();
  private bytes = 0;
  private revision: string | undefined;
  private active = false;

  constructor(private readonly storage: { version?(): string; exec(statement: string, ...bindings: Binding[]): Rows },
    private readonly maximumBytes = 8 * 1024 * 1024,
    private readonly maximumEntries = 256, private readonly current = false) {}

  private commitVersion(): string {
    const rows = this.storage.exec("SELECT value FROM storagekit_metadata WHERE key = ?", "commitVersion");
    const revision = rows[0]?.value;
    if (rows.length !== 1 || typeof revision !== "string" || !/^\d+$/.test(revision)) {
      throw new Error("Database commit version is unavailable");
    }
    return revision;
  }

  async read<Result>(body: (commitVersion: string) => Promise<Result>): Promise<Result> {
    if (this.active) throw Error("read_lease_conflict");
    try {
      // This uncached, metered read must succeed before any retained SQL is used.
      const revision = this.storage.version ? this.storage.version() : this.commitVersion();
      if (this.revision !== revision) this.invalidate();
      this.revision = revision;
      this.active = true;
      return await body(revision);
    } catch (error) {
      this.invalidate();
      throw error;
    } finally { this.active = false; }
  }

  exec(statement: string, ...bindings: Binding[]): Rows {
    const select = /^SELECT\s/i.test(statement);
    if (this.current && (!select || !this.active)) throw Error("read_lease_missing");
    if (!select) this.invalidate();
    const eligible = this.active && select
      && (this.current || /\bFROM storagekit_(?:kv|metadata|conflicts|conflict_versions|relation_101(?:_cover)?)\b/.test(statement));
    if (eligible && this.current && statement.startsWith("SELECT /*batch*/ ")) {
      return this.orderedBatch(statement, bindings);
    }
    const key = eligible ? this.queryIdentity(statement, bindings) : undefined;
    const saved = key === undefined ? undefined : this.retained.get(key);
    if (saved && key !== undefined) {
      this.retained.delete(key); this.retained.set(key, saved);
      return structuredClone(saved.rows);
    }
    // StorageKit opens the entire metadata table before querying individual
    // fields. Only borrow the exact projection from this immutable revision.
    if (key !== undefined && statement.startsWith("SELECT value FROM storagekit_metadata WHERE key = ")) {
      const field = statement === "SELECT value FROM storagekit_metadata WHERE key = ?" && bindings.length === 1
        ? bindings[0] : statement === "SELECT value FROM storagekit_metadata WHERE key = 'partitionIdentityName'"
          && !bindings.length ? "partitionIdentityName" : undefined;
      if (typeof field === "string") {
        const all = this.queryIdentity("SELECT key, value FROM storagekit_metadata", []);
        const record = all === undefined ? undefined : this.retained.get(all)?.rows.find(row => row.key === field);
        if (record && typeof record.value === "string") return [{value: record.value}];
      }
    }
    const rows = this.storage.exec(statement, ...bindings);
    if (key !== undefined) this.retain(key, rows, this.current && statement.startsWith("SELECT /*reuse*/ "));
    return rows;
  }

  // Host cache protocol for fixed-width keyed projections. The compiled
  // statement supplies three shared bindings followed by 30 padded keys.
  private orderedBatch(statement: string, bindings: Binding[]): Rows {
    if (bindings.length !== 33) throw Error("invalid_batch_width");
    const common = bindings.slice(0, 3);
    const ids = bindings.slice(3).filter(id => id !== "");
    const output: Rows = [];
    const missing: Binding[] = [];
    const positions: number[] = [];
    const keys = ids.map(id => this.queryIdentity(statement, [...common, id]));
    for (const [index, key] of keys.entries()) {
      const cached = key === undefined ? undefined : this.retained.get(key);
      if (cached && key !== undefined) {
        this.retained.delete(key);
        this.retained.set(key, cached);
        output[index] = structuredClone(cached.rows[0]!);
      } else {
        positions.push(index);
        missing.push(ids[index]!);
      }
    }
    if (missing.length) {
      const rows = this.storage.exec(statement, ...common, ...missing, ...Array(30 - missing.length).fill(""));
      if (rows.length !== missing.length || rows.some((row,i) => row.batchKey !== missing[i])) {
        throw Error("incomplete_batch");
      }
      for (const [i, row] of rows.entries()) {
        const index = positions[i]!;
        output[index] = row;
        const key = keys[index];
        if (key !== undefined && !this.retained.has(key)) this.retain(key, [row], true);
      }
    }
    return output;
  }

  private retain(key: string, rows: Rows, reusable: boolean): void {
    const bytes = key.length * 2 + this.rowBytes(rows);
    if (bytes <= this.maximumBytes && this.maximumEntries > 0) {
      while (this.retained.size >= this.maximumEntries || this.bytes + bytes > this.maximumBytes) {
        const oldest = this.evictionKey();
        if (oldest === undefined) break;
        this.bytes -= this.retained.get(oldest)!.bytes; this.retained.delete(oldest);
      }
      this.retained.set(key, { rows: structuredClone(rows), bytes,
        reusable }); this.bytes += bytes;
    }
  }

  private evictionKey(): string | undefined {
    const oldest = this.retained.keys().next().value;
    if (!this.current || oldest === undefined) return oldest;
    // Keep a recent working set available for repeated interactive requests.
    const protectedCount = Math.ceil(this.maximumEntries / 16);
    let remaining = this.retained.size - protectedCount;
    for (const [key, saved] of this.retained) {
      if (remaining-- <= 0) break;
      if (!saved.reusable) return key;
    }
    return oldest;
  }

  private invalidate(): void {
    this.retained.clear(); this.bytes = 0; this.revision = undefined;
  }

  private queryIdentity(statement: string, bindings: Binding[]): string | undefined {
    let inputBytes = statement.length * 2;
    for (const value of bindings) inputBytes += typeof value === "string" ? value.length * 2
      : value instanceof ArrayBuffer || value instanceof Uint8Array ? value.byteLength * 2 : 16;
    if (inputBytes > 64 * 1024) return undefined;
    return JSON.stringify([statement, bindings.map(value => {
      if (value instanceof ArrayBuffer || value instanceof Uint8Array) {
        const bytes = value instanceof Uint8Array ? value : new Uint8Array(value);
        return ["bytes", Array.from(bytes, byte => byte.toString(16).padStart(2, "0")).join("")];
      }
      return [typeof value, value];
    })]);
  }

  private rowBytes(rows: Rows): number {
    let bytes = 0;
    for (const row of rows) {
      bytes += 64;
      for (const [key, value] of Object.entries(row)) {
        bytes += key.length * 2 + 32;
        if (typeof value === "string") bytes += value.length * 2;
        else if (value instanceof ArrayBuffer || value instanceof Uint8Array) bytes += value.byteLength;
        else if (value === null || typeof value === "number") bytes += 8;
        else return Infinity;
      }
    }
    return bytes;
  }
}
