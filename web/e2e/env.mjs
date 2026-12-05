// Shared by the launcher and the tests.
import { fileURLToPath } from 'node:url';

export const PORT = 8089;
/** A second server, under a base path. */
export const BASE_PORT = 8087;
export const BASE_PATH = '/kafka/ui';
export const USER = 'admin';
export const PASSWORD = 'secret';
export const CLUSTER = 'local';
/** The throwaway configuration file the server runs on and the Settings page edits. */
export const CONFIG = fileURLToPath(new URL('./.tmp/ottla.toml', import.meta.url));
