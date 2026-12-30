"""In-cluster TLS and connector receiver fixture for the key scenario."""

import http.client
import json
import logging
import os
import ssl
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

TLS = Path("/tls")
ORIGIN = "https://localhost:8443"
PROFILES = ("workload", "approval")
PATHS = {profile: f"/.well-known/curie/{profile}/jwks.json" for profile in PROFILES}


class PublicKeys(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path not in PATHS.values():
            self.send_error(404)
            return
        api = http.client.HTTPConnection(os.environ["API_SERVICE"], 8000, timeout=5)
        try:
            api.request("GET", self.path)
            with api.getresponse() as response:
                body = response.read()
                self.send_response(response.status)
                for header in ("Content-Type", "Cache-Control"):
                    if value := response.getheader(header):
                        self.send_header(header, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
        finally:
            api.close()


def serve():
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.minimum_version = ssl.TLSVersion.TLSv1_2
    tls.load_cert_chain(TLS / "leaf.pem", TLS / "leaf-key.pem")
    with ThreadingHTTPServer(("0.0.0.0", 8443), PublicKeys) as server:
        server.socket = tls.wrap_socket(server.socket, server_side=True)
        server.serve_forever()


def jwks():
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    tls.minimum_version = ssl.TLSVersion.TLSv1_2
    tls.load_verify_locations(TLS / "ca.pem")
    result = {}
    for profile, path in PATHS.items():
        connection = http.client.HTTPSConnection("localhost", 8443, context=tls, timeout=5)
        try:
            connection.request("GET", path)
            with connection.getresponse() as response:
                assert response.status == 200
                assert response.getheader("Cache-Control") == "no-store"
                result[profile] = json.load(response)
        finally:
            connection.close()
    print(json.dumps(result))


def verify():
    from curie_connector_auth import OnlineKeys, Policy, ProofRefused, Verifier
    from curie_connector_auth.replay import InMemoryReplayStore, RedisReplayStore
    from redis import Redis

    data = json.load(sys.stdin)
    ca = TLS / ("wrong-ca.pem" if data.get("wrong_ca") else "ca.pem")
    origin = "https://127.0.0.1:8443" if data.get("wrong_host") else ORIGIN
    verifier = Verifier(data["issuer"], data["audience"], OnlineKeys(origin, ca.read_bytes()))
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        workload = verifier.verify_workload([("X-Curie-Workload", data["workload"])], "mcp")
        assert workload.sub == data["subject"]
        replay = (
            RedisReplayStore(
                Redis.from_url(data["redis_dsn"], socket_timeout=3, socket_connect_timeout=2)
            )
            if "redis_dsn" in data
            else InMemoryReplayStore()
        )
        approval = verifier.consume_approval(
            [("X-Curie-Approval", data["approval"])],
            workload,
            "write",
            data["digest"],
            Policy(frozenset({"oidc"}), distinct_people=True, required_source_revision=None),
            replay,
        )
        assert approval.approver.subject == "fixture-approver"
        print(json.dumps({"outcome": "verified"}))
    except ProofRefused as exc:
        print(json.dumps({"outcome": exc.code}))


if __name__ == "__main__":
    {"serve": serve, "jwks": jwks, "verify": verify}[sys.argv[1]]()
