/**
 * Documentation drift, caught mechanically.
 *
 * The README describes files, and after the port it kept describing the Python modules
 * that no longer run. Nothing noticed, because prose is not compiled and no check read it.
 * These tests read the README and require what it names to be true, so a rename that
 * forgets the docs fails the suite instead of shipping.
 */

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join, resolve } from 'node:path';

const HERE = dirname(fileURLToPath(import.meta.url));
const ROOT = resolve(HERE, '..');
const README = readFileSync(join(ROOT, 'README.md'), 'utf8');

/** Paths that look like repository files rather than topics or runtime artifacts. */
const PREFIXES = ['src/', 'tests/', 'docker/', 'vendor/', 'scripts/', 'docs/', 'bin/'];
const ROOT_FILES = ['package.json', 'tsconfig.json', 'README.md'];

/** Named in the README, but not files in this repository. */
const NOT_REPO_PATHS = new Set([
  'pi/jobs',            // a topic
  'pi/results/+',       // a topic
  'pi/worker/status',   // a topic
  '.pi-run.lock',       // created at runtime inside a project
]);

function referencedPaths(): string[] {
  const found = new Set<string>();
  const pattern = /`([A-Za-z0-9_./<>*-]+?\.(?:py|ts|js|json|yml|yaml|md|sh))`/g;
  for (const match of README.matchAll(pattern)) {
    const candidate = match[1];
    if (NOT_REPO_PATHS.has(candidate)) continue;
    if (candidate.includes('<') || candidate.includes('*')) continue;      // a shape, not a path
    if (candidate.startsWith('/') || candidate.includes('://')) continue;  // absolute or a URL
    if (!PREFIXES.some((p) => candidate.startsWith(p)) && !ROOT_FILES.includes(candidate)) continue;
    found.add(candidate);
  }
  return [...found].sort();
}

test('every repository path named in the README exists', () => {
  const named = referencedPaths();
  // The floor exists so an empty candidate set cannot pass as a clean run (R24).
  assert.ok(named.length >= 5, `expected the README to name repository files, found ${named.length}`);
  const missing = named.filter((p) => !existsSync(join(ROOT, p)));
  assert.deepEqual(missing, [], `README names paths that do not exist: ${missing.join(', ')}`);
});

test('the README does not present the ported-away implementation as current', () => {
  const pythonModules = ['bridge.py', 'ledger.py', 'caller.py', 'house.py'];
  const offenders: string[] = [];
  for (const line of README.split('\n')) {
    if (!pythonModules.some((m) => line.includes(m))) continue;
    const isReference = /reference|goes away|not what runs|ported/i.test(line);
    if (!isReference) offenders.push(line.trim());
  }
  assert.deepEqual(offenders, [], `README presents the Python implementation as current:\n${offenders.join('\n')}`);
});

test('the README documents the checks the manifest actually defines', () => {
  const pkg = JSON.parse(readFileSync(join(ROOT, 'package.json'), 'utf8'));
  assert.ok(pkg.scripts?.test, 'package.json must define the test script');
  assert.ok(pkg.scripts?.typecheck, 'package.json must define the typecheck script');
  assert.match(README, /node --test/, 'the test command must be documented');
  assert.match(README, /tsc --noEmit/, 'the typecheck must be documented: Node does not enforce types');
});
