// Shared by the launcher and the tests.
import { fileURLToPath } from 'node:url';

export const PORT = 8089;
/** A second server, under a base path. */
export const BASE_PORT = 8087;
export const BASE_PATH = '/kafka/ui';
/** The stand-in for Cruise Control that serve.mjs runs. */
export const CRUISE_PORT = 8086;
/** The stand-in for the Messages API. */
export const MODEL_PORT = 8085;
export const USER = 'admin';
export const PASSWORD = 'secret';
export const CLUSTER = 'local';
/** The throwaway configuration file the server runs on and the Settings page edits. */
export const CONFIG = fileURLToPath(new URL('./.tmp/ottla.toml', import.meta.url));
