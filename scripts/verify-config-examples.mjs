#!/usr/bin/env node
/**
 * Verify config examples and doc references for the MCP server.
 *
 * Root cause: examples/*.yaml are the copy-paste entry point for stdio/HTTP,
 * OIDC/mTLS and token-exchange setups, and docs/config.md points at them by
 * filename. A YAML file with tab indentation or a duplicated top-level key is
 * rejected by the config loader at startup with a confusing parse error; a
 * renamed file turns into a dead doc link. Neither is caught before release.
 *
 * No YAML dependency: checks the structural invariants the loader actually
 * cares about, and reports rather than "parsing" the whole document.
 *
 *   node scripts/verify-config-examples.mjs
 */
import { readdirSync, readFileSync } from 'node:fs';
import { join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

const REPO = join(fileURLToPath(new URL('.', import.meta.url)), '..');
const EX = join(REPO, 'examples');
const DOCS = join(REPO, 'docs');

let files;
try { files = readdirSync(EX).filter((f) => /\.ya?ml$/i.test(f)).sort(); } catch { files = []; }
const errors = [];
const examples = [];

for (const f of files) {
  const body = readFileSync(join(EX, f), 'utf8');
  const lines = body.split('\n');
  if (!body.trim()) errors.push(`${f}: empty`);
  const tabs = lines.findIndex((l) => /^\t/.test(l) || /\t/.test(l));
  if (tabs >= 0) errors.push(`${f}:${tabs + 1}: tab indentation breaks YAML parsers`);
  const keys = lines.filter((l) => /^[A-Za-z_][\w-]*\s*:/.test(l)).map((l) => l.split(':')[0].trim());
  const dup = keys.filter((k, i) => keys.indexOf(k) !== i);
  if (dup.length) errors.push(`${f}: duplicate top-level key(s): ${[...new Set(dup)].join(', ')}`);
  if (!keys.length) errors.push(`${f}: no top-level keys (config loader would get an empty config)`);
  if (/\b(TODO|TBD|FIXME|placeholder)\b/i.test(body)) errors.push(`${f}: placeholder text`);
  examples.push({ file: f, lines: lines.length, keys: keys.length });
}

const docs = [];
try {
  for (const f of readdirSync(DOCS)) if (/\.md$/i.test(f)) docs.push(join(DOCS, f));
} catch { /* docs/ optional */ }
const broken = [];
for (const d of docs) {
  const body = readFileSync(d, 'utf8');
  for (const m of body.matchAll(/examples\/([A-Za-z0-9._-]+\.ya?ml)/gi)) {
    if (!files.includes(m[1])) broken.push(`${relative(REPO, d)} -> examples/${m[1]}`);
  }
}
for (const b of [...new Set(broken)]) errors.push(`stale doc link: ${b}`);

const report = { examples: examples.length, docs: docs.length, errors };
if (process.argv.includes('--json')) console.log(JSON.stringify(report, null, 2));
else {
  console.log(`Config examples: ${examples.length} YAML files, ${docs.length} docs checked`);
  for (const e of examples) console.log(`  ${e.file} (${e.lines} lines, ${e.keys} top-level keys)`);
  if (errors.length) { for (const e of errors) console.error(`  - ${e}`); console.error(`\n${errors.length} problem(s).`); }
  else console.log('OK: examples structurally valid, doc links resolve.');
}
process.exitCode = errors.length ? 1 : examples.length === 0 ? 2 : 0;
