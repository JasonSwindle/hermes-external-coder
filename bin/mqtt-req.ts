#!/usr/bin/env node
/**
 * ``mqtt-req`` entry point: load the host broker settings, then hand off to caller.main().
 *
 * The extensionless name is a shell shim; this file is the Node program behind it. Node
 * strips TypeScript types on import, so the checkout needs no build step. When the shim is
 * deployed under /opt/data/scripts, this file sits beside it and locates the source tree
 * (and therefore the installed mqtt package) in the checkout.
 */

import * as fs from 'node:fs';
import * as path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

import type { main as Main } from '../src/hermes_external_coder/caller.ts';

interface CallerModule {
  main: typeof Main;
}

const DOT_ENV = '/opt/data/.env';

function unquote(value: string): string {
  let text = value.trim();
  if (
    text.length >= 2 &&
    ((text.startsWith('"') && text.endsWith('"')) ||
      (text.startsWith("'") && text.endsWith("'")))
  ) {
    text = text.slice(1, -1);
  } else {
    const comment = text.indexOf(' #');
    if (comment >= 0) text = text.slice(0, comment).trimEnd();
  }
  return text;
}

/**
 * Read the gateway's /opt/data/.env as the deployed shim used to source it.
 *
 * Existing process values win, so an explicit environment still overrides the file. The
 * house credentials are named MQTT_HERMES_* in the file but MQTT_USERNAME/MQTT_PASSWORD
 * in the client, so map them here rather than putting that logic in the shell shim.
 */
export function loadBrokerEnv(file: string = DOT_ENV): void {
  let text: string;
  try {
    text = fs.readFileSync(file, 'utf8');
  } catch {
    return; // No host .env: keep whatever the invoking environment supplied.
  }

  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim();
    if (line === '' || line.startsWith('#')) continue;
    const match = /^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$/.exec(line);
    if (match === null) continue;
    const [, key, value] = match;
    if (!key.startsWith('MQTT_') || process.env[key] !== undefined) continue;
    process.env[key] = unquote(value);
  }

  if (!process.env.MQTT_HOST) {
    const urlHost = process.env.MQTT_HERMES_URL?.replace(/^tcp:\/\//, '').split(':')[0];
    process.env.MQTT_HOST = urlHost || 'mqtt.intra.swindle.casa';
  }
  if (!process.env.MQTT_USERNAME) {
    process.env.MQTT_USERNAME = process.env.MQTT_HERMES_USER ?? '';
  }
  if (!process.env.MQTT_PASSWORD) {
    process.env.MQTT_PASSWORD = process.env.MQTT_HERMES_PASSWORD ?? '';
  }
}

/** Find the checkout whether this file runs from bin/ or from /opt/data/scripts/. */
async function loadCaller(): Promise<CallerModule> {
  const here = path.dirname(fileURLToPath(import.meta.url));
  const roots = [
    path.resolve(here, '..'), // repository bin/
    path.resolve(here, '..', 'work', 'pi-runner'), // /opt/data/scripts -> checkout
    path.resolve(here, '..', 'pi-runner'), // image bin/
    '/opt/data/work/pi-runner',
    '/opt/pi-runner',
    '/work/repo',
  ];

  let fallback: string | null = null;
  for (const root of roots) {
    const source = path.join(root, 'src', 'hermes_external_coder', 'caller.ts');
    if (!fs.existsSync(source)) continue;
    fallback ??= source;
    // Prefer a checkout whose node_modules can satisfy the caller's `mqtt` import.
    if (fs.existsSync(path.join(root, 'node_modules', 'mqtt', 'package.json'))) {
      return (await import(pathToFileURL(source).href)) as CallerModule;
    }
  }
  if (fallback !== null) {
    return (await import(pathToFileURL(fallback).href)) as CallerModule;
  }
  throw new Error(`cannot locate src/hermes_external_coder/caller.ts from ${here}`);
}

async function run(): Promise<void> {
  loadBrokerEnv();
  const caller = await loadCaller();
  process.exitCode = await caller.main();
}

const invoked = process.argv[1] ? path.resolve(process.argv[1]) : '';
if (invoked !== '' && fileURLToPath(import.meta.url) === invoked) {
  run().catch((error) => {
    process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
    process.exitCode = 1;
  });
}
