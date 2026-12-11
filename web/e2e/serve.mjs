// Starts the server the tests drive, on a throwaway configuration with sign-in and editing on.
// Needs a built binary ($OTTLA_BIN, default target/debug/ottla) and a broker ($E2E_BOOTSTRAP, default localhost:9092).
import { execFileSync, spawn } from 'node:child_process';
import { createServer } from 'node:http';
import { mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { CLUSTER, CONFIG, CRUISE_PORT, PASSWORD, PORT, USER } from './env.mjs';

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
cruise_control = { url = "http://127.0.0.1:${CRUISE_PORT}" }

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

// A stand-in for Cruise Control: a rebalance answers 202 first, as a real computation does.
let moving = false;
createServer((req, res) => {
  const [path, query = ''] = req.url.split('?');
  const send = (code, body) => res.writeHead(code, { 'content-type': 'application/json', 'User-Task-ID': 't-1' }).end(JSON.stringify(body));
  if (path.endsWith('/state')) send(200, { MonitorState: { state: 'RUNNING', numValidPartitions: 40, numTotalPartitions: 42 }, ExecutorState: { state: moving ? 'INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS' : 'NO_TASK_IN_PROGRESS' }, AnalyzerState: { isProposalReady: true } });
  else if (path.endsWith('/user_tasks')) send(200, { userTasks: [{ UserTaskId: 't-1', RequestURL: 'POST /kafkacruisecontrol/rebalance?dryrun=true', StartMs: '1796480000000', Status: 'Completed' }] });
  else if (path.endsWith('/stop_proposal_execution')) send(200, { message: (moving = false) || 'stopped' });
  else if (!path.endsWith('/rebalance')) send(404, { errorMessage: 'no such endpoint' });
  else if (!req.headers['user-task-id']) send(202, { progress: [] });
  else {
    moving ||= query.includes('dryrun=false');
    send(200, { summary: { numReplicaMovements: 12, numLeaderMovements: 3, dataToMoveMB: 2048, onDemandBalancednessScoreBefore: 71.2, onDemandBalancednessScoreAfter: 93.5 }, goalSummary: [{ goal: 'RackAwareGoal', status: 'NO-ACTION' }, { goal: 'DiskUsageDistributionGoal', status: 'FIXED' }] });
  }
}).listen(CRUISE_PORT, '127.0.0.1');


const server = spawn(bin, { stdio: 'inherit', env: { ...process.env, OTTLA_CONFIG: CONFIG } });
server.on('exit', (code) => process.exit(code ?? 1));
for (const s of ['SIGINT', 'SIGTERM']) process.on(s, () => server.kill(s));
