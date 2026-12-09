/**
 * Entry point for the exact acceptance command ``node --test tests/``.
 *
 * Node's test runner treats a positional argument as a module/file path. This tiny
 * index makes the directory resolve to the same suite that bare ``node --test`` discovers.
 */

import './intake.test.ts';
import './bridge.test.ts';
import './caller.test.ts';
import './docs.test.ts';
import './mqtt.test.ts';
