'use strict';
// R1 (Hub eacf5a9b): the pinned Viewer's ordinary ingest-to-ready route and durable ACK
// against the actual coordinator facade. Synthetic data, temporary storage only.
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const crypto = require('node:crypto');
const readline = require('node:readline');
const assert = require('node:assert/strict');
const viewer = process.env.PINNED_VIEWER_ROOT;
const origin = process.env.ACK_TEST_ORIGIN, archiveSha = process.env.ACK_TEST_ARCHIVE_SHA;
if (!viewer || !origin || !archiveSha) throw new Error('missing isolated test inputs');
const server = name => require(path.join(viewer, 'apps/viewer/server', name));
const {openDatabase} = server('database');
const {ProcessingRepository} = server('processingRepository');
const {ViewerRepository} = server('repository');
const {StorageManager} = server('storageManager');
const {processOne} = server('processingWorker');
const {deliverOneViewerAcceptanceAck} = server('viewerAcceptanceAckDelivery');
const sha = v => crypto.createHash('sha256').update(v).digest('hex');
const credentials = {resolve: () => 'synthetic-staging-token'};
const root = fs.mkdtempSync(path.join(os.tmpdir(), 'r1-ingest-ack-'));
const database = path.join(root, 'viewer.sqlite');
const config = {datasetsMount: path.join(root, 'datasets'), modelsMount: path.join(root, 'models'), cacheMount: path.join(root, 'cache'),
  trashMount: path.join(root, 'trash'), storageReserveBytes: 0, storageReservePercent: 0, meshDerivativesEnabled: true,
  processingProviderTransferTimeoutMs: 20000, opsBaseUrl: 'http://operations.test'};
let db, processing, repository;
const open = () => { db = openDatabase(database); processing = new ProcessingRepository(db); repository = new ViewerRepository(db); };
const emit = value => process.stdout.write(JSON.stringify(value) + '\n');
const count = (sql, ...args) => db.prepare(sql).get(...args).n;
function cleanup() { if (db) { db.close(); db = null; } fs.rmSync(root, {recursive: true, force: true}); }

open();
const storage = new StorageManager(config); storage.initialize();
const project = processing.createProject({displayName: 'Synthetic R1'});
const dataset = processing.createDataset({projectId: project.id, displayName: 'Synthetic photos', rootKey: 'datasets', relativePath: 'source'});
const files = [{relativePath: 'photo.jpg', byteSize: 4, sha256: sha('jpeg'), processingRole: 'image'}];
processing.finalizeDataset(dataset.id, files, sha(JSON.stringify(files.map(({relativePath, byteSize, sha256}) => ({relativePath, byteSize, sha256})))));
const marker = {version: 1, transport: 'https', pathTemplate: '/task/{taskId}/viewer-acceptance'};
const provider = processing.upsertProvider({type: 'nodeodm', displayName: 'Synthetic TLS coordinator', endpoint: origin, enabled: true, capabilities: {viewerAcceptanceAck: marker}});
const task = processing.createTask({projectId: project.id, datasetId: dataset.id, displayName: 'Synthetic R1 task'});
// 2D-only: no required derivative jobs, so ingest goes straight to ready_for_review.
const attempt = processing.createAttempt({taskId: task.id, providerId: provider.id, options: {'skip-3dmodel': true, dsm: true}});
// Seeded submit state (repository transitions, not processSubmit): R1 covers ingest and the ACK only.
// The coordinator task itself is created by the Python side.
const submit = processing.claimJob('r1-submit'), init = processing.beginAttemptInitialization(submit.id, 'r1-submit', {freshTaskMissing: true});
assert.equal(processing.acknowledgeAttemptInitialization(submit.id, 'r1-submit', init.generation, attempt.providerTaskId), true);
assert.equal(processing.setSubmissionStateForJob(submit.id, 'r1-submit', 'committed', 1), true);
assert.equal(processing.recordAttemptProviderResult(submit.id, 'r1-submit', {uuid: attempt.providerTaskId, status: 'completed'}), true);
processing.transitionAttemptForJob(submit.id, 'r1-submit', 'ingesting'); processing.completeJob(submit.id, 'r1-submit'); processing.enqueueJob(attempt.id, 'ingest');
emit({state: 'submitted', providerTaskId: attempt.providerTaskId});

let ready = null;
const commands = readline.createInterface({input: process.stdin, crlfDelay: Infinity});
commands.on('line', async line => {
  try {
    if (line === 'ingest' && !ready) {
      // Ordinary worker path: real adapter (adapterFor) downloads all.zip from the coordinator over TLS.
      assert.equal(await processOne({processing, repository, storage, config, providerCredentials: credentials}, 'r1-ingest'), true);
      const job = db.prepare("SELECT status FROM processing_jobs WHERE attempt_id=? AND job_type='ingest'").get(attempt.id);
      const current = processing.getAttempt(attempt.id);
      assert.equal(job.status, 'complete', JSON.stringify(db.prepare("SELECT error_code,error_message FROM processing_jobs WHERE attempt_id=? AND job_type='ingest'").get(attempt.id)));
      assert.equal(current.status, 'ready_for_review');
      const receipt = processing.getAttemptTransferProvenance(attempt.id).archive;
      assert.equal(receipt.archiveSha256, archiveSha);
      const outbox = db.prepare('SELECT event_id,payload_json,status FROM viewer_acceptance_ack_outbox WHERE attempt_id=?').all(attempt.id);
      assert.equal(outbox.length, 1); assert.equal(outbox[0].status, 'pending');
      assert.equal(JSON.parse(outbox[0].payload_json).archiveSha256, archiveSha);
      ready = {eventId: outbox[0].event_id, payload: outbox[0].payload_json, receipt: JSON.stringify(receipt),
        modelId: current.resultModelId, versionId: current.resultModelVersionId};
      emit({state: 'ready', attemptId: attempt.id, eventId: ready.eventId, archiveSha256: receipt.archiveSha256, modelId: ready.modelId, versionId: ready.versionId});
    } else if (line === 'ack' && ready && !ready.sent) {
      assert.equal(await deliverOneViewerAcceptanceAck(processing, credentials, 'r1-ack-before'), true);
      const row = db.prepare('SELECT event_id,status,attempt_count FROM viewer_acceptance_ack_outbox').get();
      assert.deepEqual([row.event_id, row.status, row.attempt_count], [ready.eventId, 'pending', 1]);
      ready.sent = true;
      emit({state: 'pending', eventId: row.event_id, attemptCount: row.attempt_count});
    } else if (line === 'retry' && ready?.sent) {
      // Restarted Viewer worker: a fresh connection retries only the existing outbox row.
      db.prepare("UPDATE viewer_acceptance_ack_outbox SET available_at='2000-01-01T00:00:00.000Z'").run();
      db.close(); open();
      assert.equal(await deliverOneViewerAcceptanceAck(processing, credentials, 'r1-ack-after'), true);
      const row = db.prepare('SELECT event_id,payload_json,status,attempt_count FROM viewer_acceptance_ack_outbox').get();
      assert.equal(count('SELECT COUNT(*) AS n FROM viewer_acceptance_ack_outbox'), 1);
      assert.deepEqual([row.event_id, row.payload_json, row.status, row.attempt_count], [ready.eventId, ready.payload, 'delivered', 2]);
      // No reprocessing: one submit and one ingest job, one attempt, same result and receipt.
      assert.equal(count("SELECT COUNT(*) AS n FROM processing_jobs WHERE attempt_id=? AND job_type='submit'", attempt.id), 1);
      assert.equal(count("SELECT COUNT(*) AS n FROM processing_jobs WHERE attempt_id=? AND job_type='ingest'", attempt.id), 1);
      assert.deepEqual(db.prepare('SELECT DISTINCT status FROM processing_jobs').all().map(r => r.status), ['complete']);
      assert.equal(count('SELECT COUNT(*) AS n FROM processing_attempts WHERE task_id=?', task.id), 1);
      const current = processing.getAttempt(attempt.id);
      assert.deepEqual([current.status, current.resultModelId, current.resultModelVersionId], ['ready_for_review', ready.modelId, ready.versionId]);
      assert.equal(JSON.stringify(processing.getAttemptTransferProvenance(attempt.id).archive), ready.receipt);
      // The same synthetic result opens through the Viewer's model read path with its stored bytes intact.
      const version = repository.getModelVersion(ready.modelId, ready.versionId).activeVersion;
      const dsm = version.assets.find(asset => asset.kind === 'dsm');
      assert.ok(dsm, 'DSM asset registered');
      assert.equal(sha(fs.readFileSync(storage.resolve(dsm.rootKey, dsm.relativePath))), dsm.sha256);
      emit({state: 'delivered', eventId: row.event_id, attemptCount: row.attempt_count, modelId: ready.modelId, versionId: ready.versionId, assets: version.assets.map(a => a.kind).sort()});
      commands.close(); cleanup();
    } else {
      throw new Error('invalid synthetic test command');
    }
  } catch (error) { console.error(error.stack); commands.close(); cleanup(); process.exitCode = 1; }
});
