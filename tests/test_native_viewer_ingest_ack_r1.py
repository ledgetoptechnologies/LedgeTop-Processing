"""R1 (Hub eacf5a9b): coordinator + pinned Viewer ingest-to-ready with one lost ACK reply.

The Viewer attempt starts from seeded submit state (repository transitions, not
processSubmit); submit is not covered. The actual coordinator service and TLS
facade serve a prebuilt synthetic 2D result. The pinned Viewer's ordinary worker ingests it to ready_for_review,
which enqueues the durable ACK. The coordinator commits the first receipt and
its reply is dropped; a restarted Viewer worker retries the same outbox row.
Temporary databases, loopback TLS and synthetic bytes only.
"""
import datetime
import hashlib
import io
import ipaddress
import json
import os
import queue
import socket
import ssl
import subprocess
import tempfile
import threading
import unittest
import zipfile
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from types import SimpleNamespace

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from processing.app import create_viewer_tls_server
from processing.viewer_http import ViewerFacade
from tests import test_viewer_service as viewer_service  # module import: don't re-collect its tests
from tests.support.native_viewer_source_pin import PIN_4F28, verify_viewer_source


def synthetic_2d_result():
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, 'w') as archive:
        archive.writestr('odm_dem/dsm.tif', b'synthetic dsm bytes\n')
        archive.writestr('odm_orthophoto/odm_orthophoto.tif', b'synthetic orthophoto bytes\n')
    return stream.getvalue()


def loopback_tls(root):
    key = ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'synthetic-loopback')])
    now = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    cert = (x509.CertificateBuilder().subject_name(subject).issuer_name(subject).public_key(key.public_key())
            .serial_number(x509.random_serial_number()).not_valid_before(now - datetime.timedelta(minutes=1))
            .not_valid_after(now + datetime.timedelta(hours=1))
            .add_extension(x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address('127.0.0.1'))]), critical=False)
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True).sign(key, hashes.SHA256()))
    (root / 'cert.pem').write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    (root / 'key.pem').write_bytes(key.private_bytes(serialization.Encoding.PEM,
                                                     serialization.PrivateFormat.TraditionalOpenSSL, serialization.NoEncryption()))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(root / 'cert.pem', root / 'key.pem')
    return context


@unittest.skipUnless(os.name == 'posix' and os.environ.get('PINNED_VIEWER_ROOT') and os.environ.get('LINUX_NODE'),
                     'requires explicit pinned Viewer source (Ops 4f28e3ed) and Linux Node')
class NativeViewerIngestAckR1(unittest.TestCase):
    def test_ingest_to_ready_then_lost_ack_reply_retries_without_reprocessing(self):
        verify_viewer_source(os.environ['PINNED_VIEWER_ROOT'], PIN_4F28)
        fixture = viewer_service.ViewerServiceTests('runTest')
        fixture.setUp()
        server = thread = child = reader = None
        with tempfile.TemporaryDirectory() as temp:
            try:
                root = Path(temp)
                context = loopback_tls(root)
                replies, downloads = [], []

                class DropFirstCommittedReply(ViewerFacade):
                    def _reply(self, handler, status, value, headers=None):
                        if (handler.path.startswith('/task/') and '/viewer-acceptance?' in handler.path
                                and isinstance(value, dict) and value.get('accepted') is True):
                            replies.append((status, dict(value)))
                            if len(replies) == 1:
                                # The TaskStore transaction has committed; lose only its reply.
                                handler.close_connection = True
                                try:
                                    handler.connection.shutdown(socket.SHUT_RDWR)
                                except OSError:
                                    pass
                                return
                        return super()._reply(handler, status, value, headers)

                facade = DropFirstCommittedReply(fixture.service, 'synthetic-production-token', 'synthetic-staging-token')

                class Handler(BaseHTTPRequestHandler):
                    def do_GET(self):
                        if '/download/' in self.path:
                            downloads.append(self.path.split('?')[0])
                        if not facade.handle(self):
                            self.send_error(404)

                    def do_POST(self):
                        if not facade.handle(self):
                            self.send_error(404)

                    def log_message(self, *_args):
                        pass

                Handler.reference_listener = SimpleNamespace(_server_context=context)
                server = create_viewer_tls_server(Handler, '127.0.0.1', 0)
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                archive = synthetic_2d_result()
                fixture.engines['cluster'].archive = archive
                digest = hashlib.sha256(archive).hexdigest()
                env = dict(os.environ, ACK_TEST_ORIGIN=f'https://127.0.0.1:{server.server_port}',
                           ACK_TEST_ARCHIVE_SHA=digest, NODE_EXTRA_CA_CERTS=str(root / 'cert.pem'))
                script = Path(__file__).parent / 'support/native_viewer_ingest_ack_pair.cjs'
                child = subprocess.Popen([os.environ['LINUX_NODE'], str(script)], env=env, stdin=subprocess.PIPE,
                                         stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                lines = queue.Queue()

                def read_lines():
                    for line in child.stdout:
                        lines.put(line)
                reader = threading.Thread(target=read_lines, daemon=True)
                reader.start()

                def step(command=None, timeout=60):
                    if command:
                        child.stdin.write(command + '\n')
                        child.stdin.flush()
                    try:
                        return json.loads(lines.get(timeout=timeout))
                    except queue.Empty:
                        child.terminate()
                        self.fail('Viewer harness stalled: ' + child.stderr.read())

                submitted = step()
                self.assertEqual(submitted['state'], 'submitted')
                identifier = submitted['providerTaskId']
                # Coordinator side of the run, with its fake engine producing the synthetic result.
                fixture.service.initialize(identifier, 'Synthetic survey', viewer_service.REQUEST_OPTIONS, None, 'staging')
                fixture.upload(identifier)
                fixture.service.commit(identifier)
                fixture.service.tick()
                fixture.finish(identifier)
                fixture.service.tick()

                # The Viewer's own download through the facade retains the archive.
                ready = step('ingest')
                self.assertEqual(ready['state'], 'ready')
                self.assertEqual(ready['archiveSha256'], digest)
                self.assertEqual(downloads, [f'/task/{identifier}/download/all.zip'])
                retained = Path(fixture.task(identifier)['archive_path'])
                self.assertEqual(hashlib.sha256(retained.read_bytes()).hexdigest(), digest)
                with fixture.queue._db() as db:
                    self.assertEqual(db.execute('SELECT COUNT(*) FROM viewer_delivery_acceptances').fetchone()[0], 0)

                pending = step('ack')
                self.assertEqual((pending['state'], pending['eventId'], pending['attemptCount']),
                                 ('pending', ready['eventId'], 1))
                with fixture.queue._db() as db:
                    rows = db.execute('SELECT event_id,receipt_json FROM viewer_delivery_acceptances WHERE uuid=?',
                                      (identifier,)).fetchall()
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]['event_id'], ready['eventId'])
                original = rows[0]['receipt_json']
                self.assertEqual(replies[0][0], 202)
                self.assertFalse(replies[0][1]['replayed'])

                delivered = step('retry')
                self.assertEqual((delivered['state'], delivered['eventId'], delivered['attemptCount']),
                                 ('delivered', ready['eventId'], 2))
                self.assertEqual((delivered['modelId'], delivered['versionId']), (ready['modelId'], ready['versionId']))
                self.assertIn('dsm', delivered['assets'])
                self.assertEqual(child.wait(timeout=15), 0, child.stderr.read())
                with fixture.queue._db() as db:
                    rows = db.execute('SELECT event_id,receipt_json FROM viewer_delivery_acceptances WHERE uuid=?',
                                      (identifier,)).fetchall()
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]['receipt_json'], original)
                self.assertEqual(len(replies), 2)
                self.assertEqual(replies[1][0], 200)
                self.assertTrue(replies[1][1]['replayed'])
                # No reprocessing: one engine submission, one archive download, unchanged retained bytes.
                self.assertEqual(len(fixture.fleet.commits), 1)
                self.assertEqual(len(downloads), 1)
                self.assertEqual(hashlib.sha256(retained.read_bytes()).hexdigest(), digest)
            finally:
                if child is not None and child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait(timeout=5)
                if reader is not None:
                    reader.join(timeout=5)
                if child is not None:
                    for stream in (child.stdin, child.stdout, child.stderr):
                        if stream is not None:
                            stream.close()
                if server is not None:
                    server.shutdown()
                    if thread is not None:
                        thread.join(timeout=5)
                    server.server_close()
                fixture.tearDown()


if __name__ == '__main__':
    unittest.main()
