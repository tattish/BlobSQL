"""Server-side SCRAM-SHA-256 authentication (RFC 5802, RFC 7677).

Used by the pgwire frontend's ``scram`` auth mode. Verifiers are computed
from the configured plaintext password on the fly (a fresh salt per
handshake), or parsed from a PostgreSQL-format verifier string
(``SCRAM-SHA-256$<iterations>:<salt>$<stored-key>:<server-key>``, the
pg_authid format) so a credential store can hold verifiers instead of
plaintext. No channel binding: the frontend refuses SSL, so only the
``n,,`` / ``y,,`` GS2 headers are accepted.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
from dataclasses import dataclass

ITERATIONS = 4096
MECHANISM = "SCRAM-SHA-256"


class ScramError(Exception):
    """A SCRAM exchange failed (malformed message or bad proof)."""


@dataclass
class ScramVerifier:
    salt: bytes
    iterations: int
    stored_key: bytes
    server_key: bytes


def verifier_from_password(password: str, salt: bytes | None = None,
                           iterations: int = ITERATIONS) -> ScramVerifier:
    """Compute a SCRAM verifier from a plaintext password (RFC 7677)."""
    salt = salt if salt is not None else os.urandom(16)
    salted = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt,
                                 iterations)
    client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    return ScramVerifier(
        salt=salt,
        iterations=iterations,
        stored_key=hashlib.sha256(client_key).digest(),
        server_key=hmac.new(salted, b"Server Key", hashlib.sha256).digest())


def format_verifier(verifier: ScramVerifier) -> str:
    """PostgreSQL pg_authid format: SCRAM-SHA-256$i:<salt>$<stored>:<server>."""
    def b64(b: bytes) -> str:
        return base64.b64encode(b).decode("ascii")
    return (f"{MECHANISM}${verifier.iterations}:{b64(verifier.salt)}$"
            f"{b64(verifier.stored_key)}:{b64(verifier.server_key)}")


def parse_verifier(text: str) -> ScramVerifier:
    """Parse a PostgreSQL-format SCRAM verifier string."""
    scheme, _, rest = text.partition("$")
    if scheme != MECHANISM:
        raise ScramError(f"unsupported SCRAM verifier scheme: {scheme!r}")
    iterations_s, _, rest = rest.partition(":")
    salt_s, _, keys = rest.partition("$")
    stored_s, _, server_s = keys.partition(":")
    try:
        return ScramVerifier(
            salt=base64.b64decode(salt_s),
            iterations=int(iterations_s),
            stored_key=base64.b64decode(stored_s),
            server_key=base64.b64decode(server_s))
    except Exception as exc:
        raise ScramError(f"malformed SCRAM verifier: {exc}") from exc


def _attrs(message: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for part in message.split(","):
        key, _, value = part.partition("=")
        out[key] = value
    return out


class ScramServerSession:
    """One server-side SCRAM-SHA-256 exchange (no channel binding).

    verifier=None builds a mock verifier with random keys, so unknown users
    still get a full exchange that fails at the proof check (no user
    enumeration, like PostgreSQL's mock authentication). nonce_fn supplies
    the server nonce (default: random base64); tests inject a fixed nonce
    to replay the RFC 7677 example exchange.
    """

    def __init__(self, verifier: ScramVerifier | None, nonce_fn=None):
        self.verifier = verifier or verifier_from_password(
            base64.b64encode(os.urandom(32)).decode("ascii"))
        self._nonce_fn = nonce_fn or (
            lambda: base64.b64encode(os.urandom(18)).decode("ascii"))
        self._client_first_bare = ""
        self._server_first = ""
        self._full_nonce = ""

    def start(self, client_first: str) -> str:
        """Process the client-first-message; returns server-first-message."""
        if client_first.startswith("p="):
            raise ScramError("SCRAM channel binding is not supported")
        # gs2-header = flag "," [authzid] ",": "n,," / "y,," without an
        # authzid; the "n,a=...,," form carries one (not supported).
        if client_first.startswith(("n,,", "y,,")):
            bare = client_first[3:]
        elif client_first.startswith(("n,", "y,")):
            raise ScramError("SCRAM authorization identity is not supported")
        else:
            raise ScramError("malformed SCRAM client-first-message")
        client_nonce = _attrs(bare).get("r")
        if not client_nonce:
            raise ScramError("malformed SCRAM client-first-message: no nonce")
        self._client_first_bare = bare
        self._full_nonce = client_nonce + self._nonce_fn()
        v = self.verifier
        self._server_first = (
            f"r={self._full_nonce},"
            f"s={base64.b64encode(v.salt).decode('ascii')},"
            f"i={v.iterations}")
        return self._server_first

    def finish(self, client_final: str) -> str:
        """Verify the client-final-message; returns server-final-message."""
        without_proof, sep, proof_s = client_final.rpartition(",p=")
        if not sep:
            raise ScramError("malformed SCRAM client-final-message")
        attrs = _attrs(without_proof)
        if attrs.get("r") != self._full_nonce:
            raise ScramError("SCRAM nonce mismatch")
        if attrs.get("c") != "biws":  # base64("n,,")
            raise ScramError("SCRAM channel binding is not supported")
        auth_message = (f"{self._client_first_bare},{self._server_first},"
                        f"{without_proof}")
        try:
            proof = base64.b64decode(proof_s)
        except Exception as exc:
            raise ScramError(f"malformed SCRAM proof: {exc}") from exc
        v = self.verifier
        client_signature = hmac.new(v.stored_key, auth_message.encode("utf-8"),
                                    hashlib.sha256).digest()
        if len(proof) != len(client_signature):
            raise ScramError("SCRAM proof verification failed")
        client_key = bytes(a ^ b for a, b in zip(proof, client_signature))
        if not hmac.compare_digest(hashlib.sha256(client_key).digest(),
                                   v.stored_key):
            raise ScramError("SCRAM proof verification failed")
        server_signature = hmac.new(v.server_key, auth_message.encode("utf-8"),
                                    hashlib.sha256).digest()
        return "v=" + base64.b64encode(server_signature).decode("ascii")
