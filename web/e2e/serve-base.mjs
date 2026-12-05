// A second server, mounted under a base path, for base.spec.ts.
import { execFileSync, spawn } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { BASE_PATH, BASE_PORT, CLUSTER, PASSWORD, USER } from './env.mjs';

const bin = process.env.OTTLA_BIN ?? fileURLToPath(new URL('../../target/debug/ottla', import.meta.url));
const hash = execFileSync(bin, ['hash-password'], { input: PASSWORD + '\n' }).toString().trim();
const dir = fileURLToPath(new URL('./.tmp-base', import.meta.url));
mkdirSync(dir, { recursive: true });
writeFileSync(dir + '/ottla.toml', `listen = "127.0.0.1:${BASE_PORT}"
base_path = "${BASE_PATH}"

[[clusters]]
name = "${CLUSTER}"
bootstrap = "${process.env.E2E_BOOTSTRAP ?? 'localhost:9092'}"

[auth]
type = "form"
[[auth.users]]
name = "${USER}"
password_hash = '${hash}'

[[roles]]
name = "admin"
subjects = ["user:${USER}"]
clusters = ["*"]
${['cluster_config', 'topic', 'consumer'].map((r) => `[[roles.permissions]]\nresource = "${r}"\nactions = ["*"]\n`).join('')}`);

const server = spawn(bin, { stdio: 'inherit', env: { ...process.env, OTTLA_CONFIG: dir + '/ottla.toml' } });
server.on('exit', (code) => process.exit(code ?? 1));
for (const s of ['SIGINT', 'SIGTERM']) process.on(s, () => server.kill(s));
