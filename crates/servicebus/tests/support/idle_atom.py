"""Run the ignored Rust test executable against a scripted loopback HTTPS peer."""

import os
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from xml.etree import ElementTree as ET

ATOM = "http://www.w3.org/2005/Atom"
CONNECT = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"
ORDINARY = {"orders", "scope.retries"}
STEPS = {
    "scope.response": [404, 201, 200, 200],
    "scope.control": [404, 201, 200, 200],
    "scope.retries": [404, 201, 200],
    "orders": [404, 201, 200],
    "existing": [200],
    "missing-field": [200],
    "changed-after-create": [404, 201, 200],
    "race": [404, 409, 200],
    "denied": [403],
    "unsupported": [404, 400],
    "unavailable": [404, 501],
}
for kind in ("queue", "topic"):
    for case, steps in {
        "plain": [404, 201, 200], "plain-conflict": [404, 409, 200, 200],
        "plain-invalid": [404, 201], "plain-denied": [403],
        "enabled": [404, 201, 200, 200], "conflict": [404, 409, 200, 200],
        "drift": [404, 201, 200], "raced": [404, 409, 200],
        "reused": [200], "missing": [404, 201, 200], "malformed": [200],
        "unsupported": [404, 400], "denied": [404, 201, 403],
    }.items():
        STEPS[f"{kind}-{case}"] = steps


def partition_fields(name, status=None):
    kind, case = name.split("-", 1)
    plain = case.startswith("plain")
    fields = {}
    if kind == "queue":
        fields["LockDuration"] = "PT1M"
        if plain:
            fields.update(RequiresSession="false", MaxDeliveryCount="10",
                          DeadLetteringOnMessageExpiration="false")
    fields["RequiresDuplicateDetection"] = "true"
    if kind == "queue" and not plain:
        fields.update(RequiresSession="false", DeadLetteringOnMessageExpiration="false")
    fields["DuplicateDetectionHistoryTimeWindow"] = (
        "PT61S" if status == 201 and case == "plain-invalid" else "PT60S"
    )
    if kind == "queue" and not plain:
        fields["MaxDeliveryCount"] = "10"
    if status == 200:
        stored = {"drift": "false", "raced": "false", "reused": "false", "malformed": "invalid"}
        if case != "missing":
            fields["EnablePartitioning"] = stored.get(case, "true")
    elif not plain:
        fields["EnablePartitioning"] = "true"
    return kind.title() + "Description", fields


def check_create(name, body):
    entry = ET.fromstring(body)
    assert entry.tag == f"{{{ATOM}}}entry"
    content, = entry
    assert content.tag == f"{{{ATOM}}}content" and content.attrib == {"type": "application/xml"}
    queue, = content
    if name.startswith(("queue-", "topic-")):
        kind, fields = partition_fields(name)
        assert queue.tag == f"{{{CONNECT}}}{kind}"
        assert [(f.tag, f.text) for f in queue] == [(f"{{{CONNECT}}}{k}", v) for k, v in fields.items()]
        return
    assert queue.tag == f"{{{CONNECT}}}QueueDescription"
    expected = {"LockDuration": "PT1M", "RequiresSession": "false",
                "MaxDeliveryCount": "10", "DeadLetteringOnMessageExpiration": "false",
                "RequiresDuplicateDetection": "false"}
    order = tuple(expected)
    if name not in ORDINARY:
        expected["AutoDeleteOnIdle"] = "PT5M"
        order = ("LockDuration", "RequiresDuplicateDetection", "RequiresSession",
                 "DeadLetteringOnMessageExpiration", "MaxDeliveryCount", "AutoDeleteOnIdle")
    assert [(f.tag, f.text) for f in queue] == [(f"{{{CONNECT}}}{k}", expected[k]) for k in order]


def definition(name, status):
    if name.startswith(("queue-", "topic-")):
        kind, fields = partition_fields(name, status)
        xml = "".join(f"<{k}>{v}</{k}>" for k, v in fields.items())
        return (f'<entry xmlns="{ATOM}"><title>{name}</title><content type="application/xml">'
                f'<{kind} xmlns="{CONNECT}">{xml}</{kind}></content></entry>').encode()
    # A successful create can echo the request even if a later read disagrees.
    lifetime = "PT300S"
    if status == 200 and name in {"existing", "changed-after-create", "race"}:
        lifetime = "PT6M"
    idle = "" if name in ORDINARY or name == "missing-field" else (
        f"<AutoDeleteOnIdle>{lifetime}</AutoDeleteOnIdle>"
    )
    partition = "<EnablePartitioning>true</EnablePartitioning>" if status == 200 else ""
    return (f'<entry xmlns="{ATOM}"><title>{name}</title><content type="application/xml">'
            f'<QueueDescription xmlns="{CONNECT}"><RequiresSession>false</RequiresSession>'
            f'<RequiresDuplicateDetection>false</RequiresDuplicateDetection>{idle}{partition}'
            '</QueueDescription></content></entry>').encode()


class Peer(BaseHTTPRequestHandler):
    def parse_request(self):
        if not super().parse_request():
            return False
        self.server.requests.append(self.command)
        return True

    def handle_request(self):
        name = self.path.partition("?")[0].removeprefix("/")
        status = STEPS[name].pop(0)
        create = status in {201, 400, 409, 501}
        assert self.command == ("PUT" if create else "GET")
        assert self.path == f"/{name}?api-version=2024-05" + ("" if create else "&enrich=False")
        assert self.headers["Authorization"] == "Bearer local-fixture"
        assert "If-Match" not in self.headers
        if create:
            assert self.headers.get_content_type() == "application/atom+xml"
            check_create(name, self.rfile.read(int(self.headers["Content-Length"])))
        body = definition(name, status) if status in {200, 201} else b""
        self.send_response(status)
        self.send_header("Content-Type", "application/atom+xml")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_PUT = handle_request


def main(executable):
    if not __debug__:
        raise RuntimeError("fixture assertions must be enabled")
    with tempfile.TemporaryDirectory() as tmp, HTTPServer(("127.0.0.1", 0), Peer) as server:
        ca, ca_key = Path(tmp) / "ca.pem", Path(tmp) / "ca.key"
        cert, key = Path(tmp) / "cert.pem", Path(tmp) / "key.pem"
        csr, extensions = Path(tmp) / "server.csr", Path(tmp) / "server.ext"
        extensions.write_text("subjectAltName=IP:127.0.0.1\nbasicConstraints=critical,CA:FALSE\n")
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                        "-subj", "/CN=Idle test CA", "-days", "1", "-addext",
                        "basicConstraints=critical,CA:TRUE", "-keyout", ca_key, "-out", ca],
                       check=True, stderr=subprocess.PIPE)
        subprocess.run(["openssl", "req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
                        "-keyout", key, "-out", csr], check=True, stderr=subprocess.PIPE)
        subprocess.run(["openssl", "x509", "-req", "-in", csr, "-CA", ca, "-CAkey", ca_key,
                        "-set_serial", "2", "-days", "1", "-extfile", extensions, "-out", cert],
                       check=True, stderr=subprocess.PIPE)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(cert, key)
        server.socket = ctx.wrap_socket(server.socket, server_side=True)
        server.requests = []
        expected_count = sum(map(len, STEPS.values()))
        worker = threading.Thread(target=server.serve_forever)
        worker.start()
        try:
            env = dict(os.environ, RADDLE_IDLE_ATOM_PORT=str(server.server_port),
                       RADDLE_IDLE_ATOM_CA=str(ca))
            subprocess.run([executable, "--ignored", "--exact", "scoped_idle_queue_wire_contract"],
                           env=env, timeout=60, check=True)
        finally:
            server.shutdown()
            worker.join()
        assert not any(STEPS.values()), STEPS
        assert len(server.requests) == expected_count, server.requests


if __name__ == "__main__":
    main(sys.argv[1])
