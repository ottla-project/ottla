// Starts the server the tests drive, on a throwaway configuration with sign-in and editing on.
// Needs a built binary ($OTTLA_BIN, default target/debug/ottla) and a broker ($E2E_BOOTSTRAP, default localhost:9092).
import { execFileSync, spawn } from 'node:child_process';
import { mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { CLUSTER, CONFIG, PASSWORD, PORT, USER } from './env.mjs';

const bin = process.env.OTTLA_BIN ?? fileURLToPath(new URL('../../target/debug/ottla', import.meta.url));
const hash = execFileSync(bin, ['hash-password'], { input: PASSWORD + '\n' }).toString().trim();
const resources = ['application_config', 'cluster_config', 'topic', 'consumer', 'schema', 'connect', 'connector', 'ksql', 'acl', 'audit', 'client_quota'];

rmSync(dirname(CONFIG), { recursive: true, force: true });
mkdirSync(dirname(CONFIG) + '/docs', { recursive: true });
writeFileSync(dirname(CONFIG) + '/docs/e2e-doc-orders.md', '# Orders\n\nEvery **paid** order. See the [runbook](https://example.com/runbook).\n\n- keyed by `orderId`\n\n<script>window.pwned = 1</script>\n');
writeFileSync(CONFIG, `listen = "127.0.0.1:${PORT}"
dynamic_config = true

[[clusters]]
name = "${CLUSTER}"
bootstrap = "${process.env.E2E_BOOTSTRAP ?? 'localhost:9092'}"

[[clusters.catalog]]
topics = "e2e-doc-*"
owner = "payments"
description = "Paid orders"
labels = ["pii"]
docs = "${dirname(CONFIG)}/docs"

[stats]
interval_secs = 1

[auth]
type = "form"
[[auth.users]]
name = "${USER}"
password_hash = '${hash}'

[[auth.users]]
name = "viewer"
password_hash = '${hash}'

[[roles]]
name = "viewer"
subjects = ["user:viewer"]
clusters = ["*"]
[[roles.permissions]]
resource = "topic"
actions = ["view"]

[[roles]]
name = "admin"
subjects = ["user:${USER}"]
clusters = ["*"]
${resources.map((r) => `[[roles.permissions]]\nresource = "${r}"\nactions = ["*"]\n`).join('')}`);

const server = spawn(bin, { stdio: 'inherit', env: { ...process.env, OTTLA_CONFIG: CONFIG } });
server.on('exit', (code) => process.exit(code ?? 1));
for (const s of ['SIGINT', 'SIGTERM']) process.on(s, () => server.kill(s));
