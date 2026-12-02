#!/usr/bin/env python3
"""credgen.py — ONE-TIME credential handoff for the Mini App → igrunner path.

Security model (no plaintext credential at rest in the bot DB or the repo):

  Browser (Mini App, WebCrypto)                        igrunner (FadeHost)
  ────────────────────────                              ───────────────────
  1. GET /api/igconnect {action:'get_pubkey'}           1. owns the private key
     → P = P-256 public point (65 bytes,                (PKCS#8 at
     uncompressed, urlsafe-b64)                          /data/igwatch/ig_cred_key.pem)
  2. ephPriv = ECDH P-256 ephemeral
     shared  = ECDH(ephPriv, P)                        4. unwrap:
     wrapKey = HKDF-SHA256(shared, info=…)                shared = ECDH(priv, ephPub)
     dataKey = random 32B                                 wrapKey = HKDF(shared, info=…)
     dataCt  = AES-GCM(dataKey, {u,p,c})                  dataKey = AES-GCM-open(keyCt)
     keyCt   = AES-GCM(wrapKey, dataKey)                  → {u,p,c}
  3. POST /api/igconnect {action:'submit', …}           5. login(u,p,c)
     → bot stores ONLY opaque fields;                   6. write encrypted
       the bot (not the browser) adds the HMAC tag        session jar
       using its own IG_TOKEN
  ─────────────────────────────────────────────────────────────────────────

Why P-256 and not X25519: WebCrypto's X25519 only landed in Chrome 133; the
Telegram Android/iOS WebView can be far older. ECDH on `P-256` has been in
WebCrypto since 2014, so this works everywhere. Both sides are verified here
(`test_credgen.py`).

Why the bot adds the tag: the browser must NEVER hold `IG_TOKEN`. The tag is a
replay guard over the job row, and the bot owns it. The browser sends no tag.

The single-use guarantee is twofold and does not depend on the tag: `jobId` is
UNIQUE in `ig_cred_jobs`, and `consume_credential` flips pending → consumed
exactly once.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import time
import uuid

_INFO = b"igwatch-credwrap-v2"
_AAD_DATA = b"igwatch-credv1"
_AAD_WRAP = b"igwatch-keywrap"
CURVE = "P-256"
PUB_POINT_BYTES = 65   # uncompressed SEC1 point: 0x04 || X(32) || Y(32)


def _b64e(x: bytes) -> str:
    return base64.urlsafe_b64encode(x).decode()


def _b64d(s: str) -> bytes:
    # Browsers (and Node's base64url) emit UNPADDED base64url. Python's decoder
    # requires '=' padding, so restore it here. This is the one wire-format
    # difference between the JS and Python halves — proven by test_cross_lang.py.
    s = s + "=" * ((4 - len(s) % 4) % 4)
    return base64.urlsafe_b64decode(s.encode())


# ---- keypair (igrunner first-boot) ------------------------------------

def generate_keypair() -> tuple[str, str]:
    """Return (private_key_pkcs8_b64, public_point_b64).

    The igrunner persists the PRIVATE half at /data/igwatch/ig_cred_key.pem
    (0600) on first boot and publishes the PUBLIC half to the bot's settings
    key `igCredPubKey`. Neither half is ever written to source or a log.
    """
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.hazmat.primitives.serialization import (
        Encoding, PrivateFormat, PublicFormat, NoEncryption)
    sk = ec.generate_private_key(ec.SECP256R1())
    priv = sk.private_bytes(Encoding.DER, PrivateFormat.PKCS8, NoEncryption())
    pub = sk.public_key().public_bytes(Encoding.X962, PublicFormat.UncompressedPoint)
    return _b64e(priv), _b64e(pub)


def load_private(priv_pkcs8: bytes):
    from cryptography.hazmat.primitives.serialization import load_der_private_key
    return load_der_private_key(priv_pkcs8, None)


# ---- browser side (mirrored by WebCrypto in app.js) -------------------

def wrap_credential(username: str, password: str, two_factor_code: str,
                    pub_point_raw: bytes, resume: bool = False) -> dict:
    """Reference implementation of what the Mini App does in WebCrypto.

    Used by tests and as the authoritative spec for app.js. Returns the
    opaque field set the browser POSTs; contains NO plaintext, NO tag (the
    bot adds the tag server-side), NO jobId/expiry (the bot supplies those).
    """
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.hazmat.primitives.kdf.hkdf import HKDF
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

    if len(pub_point_raw) != PUB_POINT_BYTES or pub_point_raw[0] != 0x04:
        raise ValueError(f"public key must be a 65-byte uncompressed P-256 point, "
                         f"got {len(pub_point_raw)} bytes")
    peer = ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), pub_point_raw)

    eph = ec.generate_private_key(ec.SECP256R1())
    eph_pub = eph.public_key().public_bytes(Encoding.X962, PublicFormat.UncompressedPoint)
    shared = eph.exchange(ec.ECDH(), peer)
    wrap_key = HKDF(algorithm=hashes.SHA256(), length=32, salt=None,
                    info=_INFO).derive(shared)

    data_key = os.urandom(32)
    body = {
        "username": username,
        "password": password,
        "twoFactorCode": two_factor_code or "",
    }
    if resume:
        # Same envelope, same crypto: only the meaning changes — the igrunner
        # feeds this code to the login it already parked, so the owner never
        # re-submits the password after an Instagram security checkpoint.
        body["resume"] = True
    plaintext = json.dumps(body).encode()
    data_nonce = os.urandom(12)
    data_ct = AESGCM(data_key).encrypt(data_nonce, plaintext, associated_data=_AAD_DATA)
    key_nonce = os.urandom(12)
    key_ct = AESGCM(wrap_key).encrypt(key_nonce, data_key, associated_data=_AAD_WRAP)

    return {
        "ephPub": _b64e(eph_pub),
        "dataNonce": _b64e(data_nonce),
        "dataCiphertext": _b64e(data_ct),
        "keyNonce": _b64e(key_nonce),
        "keyCiphertext": _b64e(key_ct),
    }


def make_tag(job_id: str, issued_at: int, expiry: int, ig_token: str) -> str:
    """BOT side only. Binds one job row to one IG_TOKEN — the replay guard."""
    return hmac.new(ig_token.encode(),
                    f"{job_id}|{issued_at}|{expiry}".encode(),
                    hashlib.sha256).hexdigest()


def verify_tag(job: dict, ig_token: str) -> bool:
    expected = make_tag(str(job["jobId"]), int(job["issuedAt"]),
                        int(job["expiry"]), ig_token)
    return hmac.compare_digest(expected, str(job.get("tag") or ""))


# ---- igrunner side ----------------------------------------------------

def unwrap_and_decrypt(job: dict, priv_pkcs8: bytes, ig_token: str,
                       now: int | None = None) -> dict:
    """Verify expiry + tag, then ECDH-unwrap and AES-GCM-open the credential.

    Raises CredentialError on any failure. The caller MUST have already flipped
    the job row to `consumed` (single-use is enforced by the bot, not here).
    """
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.hazmat.primitives.kdf.hkdf import HKDF
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    from cryptography.hazmat.primitives import hashes

    now = int(time.time()) if now is None else now
    if now > int(job["expiry"]):
        raise CredentialError("handoff expired — owner must reconnect")
    if not verify_tag(job, ig_token):
        raise CredentialError("handoff tag mismatch (replay or tamper)")

    sk = load_private(priv_pkcs8)
    eph_raw = _b64d(job["ephPub"])
    if len(eph_raw) != PUB_POINT_BYTES or eph_raw[0] != 0x04:
        raise CredentialError("malformed ephemeral public key")
    shared = sk.exchange(ec.ECDH(),
                         ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), eph_raw))
    wrap_key = HKDF(algorithm=hashes.SHA256(), length=32, salt=None,
                    info=_INFO).derive(shared)
    try:
        data_key = AESGCM(wrap_key).decrypt(_b64d(job["keyNonce"]),
                                            _b64d(job["keyCiphertext"]),
                                            associated_data=_AAD_WRAP)
    except Exception:
        raise CredentialError("credential key unwrap failed (wrong private key or tampered blob)")
    plaintext = AESGCM(data_key).decrypt(_b64d(job["dataNonce"]),
                                         _b64d(job["dataCiphertext"]),
                                         associated_data=_AAD_DATA)
    cred = json.loads(plaintext)
    cred["_jobId"] = job["jobId"]
    return cred


class CredentialError(RuntimeError):
    pass


if __name__ == "__main__":
    import sys
    if len(sys.argv) == 3 and sys.argv[1] == "genkey":
        priv, pub = generate_keypair()
        print(pub)
        print(priv, file=sys.stderr)
        sys.exit(0)
    if len(sys.argv) < 4:
        print("usage: credgen.py genkey | credgen.py wrap <pub_b64> <user> <pass> [2fa]")
        sys.exit(2)
    _cmd, pub_b64 = sys.argv[1], sys.argv[2]
    user = sys.argv[3]
    pwd = sys.argv[4] if len(sys.argv) > 4 else ""
    code = sys.argv[5] if len(sys.argv) > 5 else ""
    print(json.dumps(wrap_credential(user, pwd, code, _b64d(pub_b64)), indent=2))