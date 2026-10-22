#!/usr/bin/env python3
"""Count managed-identity token requests per query, against a fake IMDS and a fake blob endpoint.

Usage: check_token_requests.py <duckdb shell> <azure.duckdb_extension>

Needs only the standard library and openssl (for a throwaway TLS certificate). The storage side
is a minimal Blob service over HTTPS; the token side is an IMDS stand-in that the Azure SDK finds
through AZURE_POD_IDENTITY_AUTHORITY_HOST.
"""

import email.utils
import http.server
import json
import os
import ssl
import subprocess
import sys
import tempfile
import threading
import time

SETUP = """
.output /dev/null
LOAD '{extension}';
SET azure_transport_option_type = 'curl';
CREATE SECRET mi (TYPE azure, PROVIDER managed_identity, ACCOUNT_NAME 'acct', ENDPOINT 'localhost:{port}');
.output
"""

# Each case runs in a fresh duckdb process after SETUP.
#   sql      -- statements under test
#   expected -- the output duckdb must print (csv mode, no header)
#   tokens   -- number of token requests IMDS may see
#   throttle -- IMDS answers this many requests with 429 before it serves a token
CASES = [
    dict(
        name="one query over three files fetches one token",
        sql="SELECT count(*), sum(x) FROM read_csv('az://c/*.csv');",
        expected="3,6",
        tokens=1,
    ),
    dict(
        name="two queries share the token",
        sql="SELECT sum(x) FROM read_csv('az://c/*.csv');\nSELECT sum(x) FROM read_csv('az://c/f1.csv');",
        expected="6\n1",
        tokens=1,
    ),
    dict(
        name="a replaced secret gets a new token",
        sql="""SELECT sum(x) FROM read_csv('az://c/*.csv');
CREATE OR REPLACE SECRET mi (TYPE azure, PROVIDER managed_identity, CLIENT_ID 'other', ACCOUNT_NAME 'acct', ENDPOINT 'localhost:{port}');
SELECT sum(x) FROM read_csv('az://c/f1.csv');""",
        expected="6\ntrue\n1",
        tokens=2,
    ),
    dict(
        name="CACHE_TOKEN_CREDENTIAL false gets a token per query",
        sql="""CREATE OR REPLACE SECRET mi (TYPE azure, PROVIDER managed_identity, CACHE_TOKEN_CREDENTIAL false, ACCOUNT_NAME 'acct', ENDPOINT 'localhost:{port}');
SELECT sum(x) FROM read_csv('az://c/*.csv');
SELECT sum(x) FROM read_csv('az://c/f1.csv');""",
        expected="true\n6\n1",
        tokens=2,
    ),
    dict(
        name="IMDS throttles once, the request is retried",
        sql="SELECT sum(x) FROM read_csv('az://c/*.csv');",
        expected="6",
        tokens=2,
        throttle=1,
    ),
]

FILES = {"f1.csv": b"x\n1\n", "f2.csv": b"x\n2\n", "f3.csv": b"x\n3\n"}
LAST_MODIFIED = email.utils.formatdate(usegmt=True)


class Imds(http.server.BaseHTTPRequestHandler):
    requests = 0
    throttle = 0
    lock = threading.Lock()

    def log_message(self, *args):
        pass

    def do_GET(self):
        with Imds.lock:
            Imds.requests += 1
            throttled = Imds.requests <= Imds.throttle
        if throttled:
            body = b'{"error":"throttled","error_description":"Temporarily throttled, too many requests"}'
            self.send_response(429)
            self.send_header("Retry-After", "1")
        else:
            body = json.dumps(
                {
                    "access_token": "fake-token",
                    "expires_in": "3600",
                    "expires_on": str(int(time.time()) + 3600),
                    "token_type": "Bearer",
                    "resource": "https://storage.azure.com",
                }
            ).encode()
            self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class Blob(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _headers(self, name, length):
        self.send_header("Content-Length", str(length))
        self.send_header("Last-Modified", LAST_MODIFIED)
        self.send_header("ETag", '"0x1"')
        self.send_header("x-ms-blob-type", "BlockBlob")
        for header in ("x-ms-creation-time", "Date"):
            self.send_header(header, LAST_MODIFIED)
        for header, value in [
            ("x-ms-request-id", "r"),
            ("x-ms-version", "2023-11-03"),
            ("x-ms-server-encrypted", "true"),
            ("x-ms-lease-state", "available"),
            ("x-ms-lease-status", "unlocked"),
            ("x-ms-access-tier", "Hot"),
            ("x-ms-access-tier-inferred", "true"),
            ("Content-Type", "application/octet-stream"),
            ("Accept-Ranges", "bytes"),
        ]:
            self.send_header(header, value)

    def _not_found(self):
        self.send_response(404)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_HEAD(self):
        name = self.path.split("?")[0].rsplit("/", 1)[-1]
        if name not in FILES:
            return self._not_found()
        self.send_response(200)
        self._headers(name, len(FILES[name]))
        self.end_headers()

    def do_GET(self):
        if "comp=list" in self.path:
            blobs = "".join(
                f"<Blob><Name>{n}</Name><Properties><Last-Modified>{LAST_MODIFIED}</Last-Modified>"
                f"<Etag>0x1</Etag><Content-Length>{len(b)}</Content-Length><BlobType>BlockBlob</BlobType>"
                "</Properties></Blob>"
                for n, b in FILES.items()
            )
            body = (
                '<?xml version="1.0" encoding="utf-8"?><EnumerationResults ContainerName="c">'
                f"<Blobs>{blobs}</Blobs><NextMarker /></EnumerationResults>"
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/xml")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        name = self.path.split("?")[0].rsplit("/", 1)[-1]
        data = FILES.get(name)
        if data is None:
            return self._not_found()
        start, end = 0, len(data) - 1
        byte_range = self.headers.get("x-ms-range") or self.headers.get("Range")
        if byte_range:
            first, last = byte_range.split("=")[1].split("-")
            start, end = int(first), min(int(last), end) if last else end
        chunk = data[start : end + 1]
        self.send_response(206 if byte_range else 200)
        self._headers(name, len(chunk))
        self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
        self.end_headers()
        self.wfile.write(chunk)


def serve(handler, tls=None):
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    if tls:
        server.socket = tls.wrap_socket(server.socket, server_side=True)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server.server_address[1]


def main(shell, extension):
    work = tempfile.mkdtemp(prefix="az-token-")
    cert, key = os.path.join(work, "cert.pem"), os.path.join(work, "key.pem")
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=acct.localhost",
            "-addext",
            "subjectAltName=DNS:acct.localhost",
            "-keyout",
            key,
            "-out",
            cert,
        ],
        check=True,
        capture_output=True,
    )
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)
    blob_port = serve(Blob, tls)
    imds_port = serve(Imds)
    env = dict(os.environ, AZURE_POD_IDENTITY_AUTHORITY_HOST=f"http://127.0.0.1:{imds_port}", CURL_CA_INFO=cert)

    failed = 0
    for case in CASES:
        Imds.requests, Imds.throttle = 0, case.get("throttle", 0)
        sql = (SETUP + case["sql"]).format(extension=extension, port=blob_port)
        run = subprocess.run(
            [shell, "-unsigned", "-csv", "-noheader"], input=sql, env=env, capture_output=True, text=True
        )
        output = (run.stdout + run.stderr).strip()
        ok = output == case["expected"] and Imds.requests == case["tokens"]
        failed += not ok
        print(f"{'✅' if ok else '❌'} {case['name']}: tokens {Imds.requests} (want {case['tokens']})")
        if output != case["expected"]:
            print(f"   output: {output!r}\n   want:   {case['expected']!r}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:3]))
