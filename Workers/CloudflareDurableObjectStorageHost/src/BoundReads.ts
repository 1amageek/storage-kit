/// The caller supplies the active synchronous cursor and the wire encoder.
/// Only a trusted compiled module may use this host import.
export function readProjection(
  frame: Uint8Array,
  source: {exec(statement: string, ...args: string[]): Record<string,unknown>[]},
  encode: (rows: Record<string,unknown>[]) => Uint8Array,
): Uint8Array {
  if (!frame.length || frame.length > 2097152) throw Error("invalid_read_frame");
  const [statement, ...args] = new TextDecoder("utf-8", {fatal:true}).decode(frame).split("\0");
  if (!statement?.startsWith("SELECT ") || args.length > 100) throw Error("invalid_read_statement");
  const rows = source.exec(statement, ...args);
  const fields = rows.map(row => Object.fromEntries(Object.entries(row).map(([key,value]) =>
    key.startsWith("json_") && typeof value === "string" ? [key.slice(5),JSON.parse(value)] : [key,value])));
  const result = encode(fields);
  if (result.length > 2097152) throw Error("read_frame_too_large");
  return result;
}
