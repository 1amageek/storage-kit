type Atom = {null:object} | {text:{_0:string}} | {integer:{_0:number}} | {real:{_0:number}};
type Scalar = string | number | null;
export type Mutation = {sql:string; arguments:Atom[]; expected?:Atom[][]};

function binding(value:Atom): Scalar {
  if ("null" in value) return null;
  if ("text" in value) return value.text._0;
  if ("integer" in value && Number.isSafeInteger(value.integer._0)) return value.integer._0;
  if ("real" in value && Number.isFinite(value.real._0)) return value.real._0;
  throw Error("invalid_storage_binding");
}

/// Executes trusted compiler output under the caller's synchronous transaction.
/// Throwing from any step aborts the entire host transaction.
export function applyChanges(
  storage:{exec(statement:string,...args:Scalar[]):Record<string,unknown>[]},
  changes:Mutation[]
) {
  if (!changes.length) throw Error("empty_storage_transaction");
  for (const step of changes) {
    const rows = storage.exec(step.sql,...step.arguments.map(binding));
    const expected = step.expected ?? [];
    if (rows.length !== expected.length || rows.some((row,i) => {
      const values = Object.values(row);
      const wanted = expected[i]!;
      return values.length !== wanted.length || wanted.some((item,j) => binding(item) !== values[j]);
    })) throw Error("collection_precondition_failed");
  }
}
