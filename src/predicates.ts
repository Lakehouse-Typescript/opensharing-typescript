import type { AddFile } from 'delta-typescript';
import { isRecord } from './protocol.js';

type Partitions = AddFile['partitionValues'];

function leaf(node: unknown, values: Partitions) {
  if (!isRecord(node)) return;
  const raw =
    node.op === 'literal'
      ? node.value
      : node.op === 'column' && typeof node.name === 'string' && Object.hasOwn(values, node.name)
        ? values[node.name]
        : undefined;
  // Delta serializes null partitions as empty strings. A literal keeps its SQL value.
  if (raw === null || (node.op === 'column' && raw === '')) return null;
  if (typeof raw !== 'string') return;
  switch (node.valueType) {
    case 'string':
      return raw;
    case 'date':
      return /^\d{4}-\d\d-\d\d$/.test(raw) ? raw : undefined;
    case 'bool':
      return raw === 'true' ? 1 : raw === 'false' ? 0 : undefined;
    case 'int':
    case 'long':
      return /^-?\d+$/.test(raw) ? BigInt(raw) : undefined;
    case 'float':
    case 'double': {
      const n = Number(raw);
      if (raw.trim() && Number.isFinite(n)) return node.valueType === 'float' ? Math.fround(n) : n;
    }
  }
}

// An unknown comparison keeps the file, including under NOT.
function matches(node: unknown, values: Partitions, depth = 0): boolean | undefined {
  if (depth > 48 || !isRecord(node) || !Array.isArray(node.children)) return;
  const children: unknown[] = node.children;
  if (node.op === 'and' || node.op === 'or') {
    if (children.length < 2) return;
    const parts = children.map((child) => matches(child, values, depth + 1));
    if (parts.includes(undefined)) return;
    return node.op === 'and' ? parts.every(Boolean) : parts.some(Boolean);
  }
  if (node.op === 'not' && children.length === 1) {
    const result = matches(children[0], values, depth + 1);
    return result === undefined ? undefined : !result;
  }
  const [a, b] = children;
  const left = leaf(a, values);
  if (node.op === 'isNull' && children.length === 1 && left !== undefined) return left === null;
  if (children.length !== 2 || !isRecord(a) || !isRecord(b) || a.valueType !== b.valueType) return;
  const right = leaf(b, values);
  if (left == null || right == null) return;
  if (node.op === 'equal') return left === right;
  if (typeof left === 'string' && typeof right === 'string' && /[^\x00-\x7f]/.test(left + right)) return;
  switch (node.op) {
    case 'lessThan':
      return left < right;
    case 'lessThanOrEqual':
      return left <= right;
    case 'greaterThan':
      return left > right;
    case 'greaterThanOrEqual':
      return left >= right;
  }
}

export function selectFiles(
  files: readonly AddFile[],
  hint: unknown,
  limit: number | undefined,
  hasSql: boolean,
) {
  if (limit === 0) return [];
  if (hint === undefined && (limit === undefined || hasSql)) return files;
  let predicate: unknown;
  if (typeof hint === 'string') {
    try {
      predicate = JSON.parse(hint);
    } catch {
      /* An unreadable hint leaves all files eligible. */
    }
  }
  const selected: AddFile[] = [];
  let rows = 0;
  for (const file of files) {
    const match = matches(predicate, file.partitionValues);
    if (match === false) continue;
    selected.push(file);
    if (limit === undefined || hasSql || (hint !== undefined && match !== true) || !file.stats) continue;
    try {
      const count = JSON.parse(file.stats).numRecords;
      if (Number.isSafeInteger(count))
        rows += Math.max(0, count - Number(file.deletionVector?.cardinality ?? 0));
    } catch {
      /* A file with unknown statistics contributes no rows toward the hint. */
    }
    if (rows >= limit) break;
  }
  return selected;
}
