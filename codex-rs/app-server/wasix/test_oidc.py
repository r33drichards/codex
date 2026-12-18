"""Loopback issuer for the packaged app's real HTTPS discovery and RS256 path."""

import atexit
import json
import ssl
import subprocess
import threading
import time
from base64 import urlsafe_b64encode
from functools import cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory


class Discovery(BaseHTTPRequestHandler):
    def do_GET(self):
        assert "Authorization" not in self.headers
        if self.path == "/realms/test/.well-known/openid-configuration":
            issuer = self.server.issuer
            data = {"issuer": issuer, "jwks_uri": issuer + "/certs"}
        elif self.path == "/realms/test/certs":
            data = self.server.jwks
        else:
            return self.send_error(404)
        body = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


def b64(value):
    return urlsafe_b64encode(value).decode().rstrip("=")


def openssl(*args, data=None):
    return subprocess.run(
        ["openssl", *args], input=data, check=True, capture_output=True, timeout=30
    ).stdout


@cache
def issuer():
    # Share the issuer (and client JWT) across concurrent hosts and restarts.
    server = ThreadingHTTPServer(("127.0.0.1", 0), Discovery)
    server.issuer = f"https://127.0.0.1:{server.server_port}/realms/test"
    with TemporaryDirectory() as directory:
        root = Path(directory)
        cert, key = root / "test.pem", root / "test.key"
        openssl(
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=127.0.0.1",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-addext",
            "basicConstraints=critical,CA:FALSE",
            "-keyout",
            key,
            "-out",
            cert,
        )
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(cert, key)
        server.socket = ctx.wrap_socket(server.socket, server_side=True)
        server.env = {
            "EXTRA_CA_CERT_PEM": cert.read_text(),
            "OIDC_ISSUER": server.issuer,
            "OIDC_AUDIENCE": "codex",
            "OIDC_SUBJECT": "owner",
        }

        signer = root / "signing.key"
        openssl("genrsa", "-out", signer, "2048")
        modulus = (
            openssl("rsa", "-in", signer, "-noout", "-modulus").decode().split("=")[1]
        )
        jwk = {"kty": "RSA", "kid": "test", "alg": "RS256", "use": "sig", "e": "AQAB"}
        server.jwks = {"keys": [{**jwk, "n": b64(bytes.fromhex(modulus))}]}
        now = int(time.time())

        def sign(**overrides):
            header = b64(b'{"alg":"RS256","kid":"test"}')
            claims = {
                "iss": server.issuer,
                "aud": ["other", "codex"],
                "sub": "owner",
                "exp": now + 900,
            }
            payload = b64(json.dumps({**claims, **overrides}).encode())
            data = f"{header}.{payload}"
            signature = openssl("dgst", "-sha256", "-sign", signer, data=data.encode())
            return f"{data}.{b64(signature)}"

        server.token = sign()
        server.rejected = {
            "wrong issuer": sign(iss=server.issuer + "/other"),
            "wrong audience": sign(aud="other"),
            "wrong subject": sign(sub="other"),
            "expired": sign(exp=now - 300),
            "not yet valid": sign(nbf=now + 300),
            "invalid signature": server.token.rsplit(".", 1)[0] + "." + b64(bytes(256)),
        }

    threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True).start()
    atexit.register(server.server_close)
    atexit.register(server.shutdown)
    return server
