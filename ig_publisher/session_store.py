"""session_store.py — encrypted Instagram session persistence.

Stores an instagrapi cookie jar (sessionid / ds_user_id / igdt) encrypted
with AES-256-GCM at rest. The encrypted jar is the ONLY artifact that
crosses machines (owner's laptop → FadeHost). The raw cookies never appear
in plaintext on disk in the repo, in a log line, or in a report.

Key resolution order (documented in the design doc §D):
  1. $IG_SESSION_KEY        — 32-byte hex or base64, from env
  2. ~/.igwatch/ig_session.key — 0600 file, created by `generate-key`

No key = immediate error. We never fall back to an insecure default.
"""
from __future__ import annotations

import base64
import os
import re
from pathlib import Path

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

_DEFAULT_DIR = Path.home() / ".igwatch"
_KEY_FILE = _DEFAULT_DIR / "ig_session.key"


class SessionStoreError(RuntimeError):
    """Raised when the encrypted jar cannot be read or no key is available."""


# ---- key management ---------------------------------------------------

def _key_dir() -> Path:
    d = Path(os.environ.get("IG_WATCH_HOME", str(_DEFAULT_DIR)))
    d.mkdir(parents=True, exist_ok=True)
    os.chmod(d, 0o700)
    return d


def generate_key() -> str:
    """Create (or return) the 0600 key file. Returns the hex key.

    Call this ONCE on the owner's machine. On FadeHost the key is supplied
    via the $IG_SESSION_KEY env var instead — never commit the key file.
    """
    if _KEY_FILE.exists():
        return _KEY_FILE.read_text().strip()
    key_hex = AESGCM.generate_key(bit_length=256).hex()
    _key_dir()
    _KEY_FILE.write_text(key_hex)
    os.chmod(_KEY_FILE, 0o600)
    return key_hex


def _resolve_key() -> bytes:
    env = os.environ.get("IG_SESSION_KEY", "").strip()
    if env:
        m = re.fullmatch(r"[0-9a-fA-F]{64}", env)
        if m:
            return bytes.fromhex(env)
        try:
            b = base64.b64decode(env.encode())
            if len(b) == 32:
                return b
        except Exception:
            pass
        raise SessionStoreError(
            "$IG_SESSION_KEY must be 32 hex bytes or 32-byte base64")
    if _KEY_FILE.exists():
        return bytes.fromhex(_KEY_FILE.read_text().strip())
    raise SessionStoreError(
        "no key: run `generate-key` locally or set $IG_SESSION_KEY on FadeHost")


# ---- encrypt / decrypt ------------------------------------------------

def encrypt_jar(cookies: dict, jar_path: str) -> str:
    """Encrypt a cookie dict and write it to `jar_path`. Returns the path.

    `cookies` is the instagrapi session dict: sessionid, ds_user_id, igdt,
    csrftoken, etc. Only the values named in `_JAR_FIELDS` are stored.
    """
    key = _resolve_key()
    jar = {k: cookies.get(k) for k in _JAR_FIELDS if cookies.get(k)}
    auth = cookies.get(_AUTH_FIELD)
    if isinstance(auth, dict) and auth:
        jar[_AUTH_FIELD] = _clean_auth(auth)   # structured, never the raw header
        if not jar[_AUTH_FIELD]:
            jar.pop(_AUTH_FIELD, None)
    # A session is usable with EITHER a sessionid cookie OR authorization data.
    if not jar.get("sessionid") and not jar.get(_AUTH_FIELD):
        raise SessionStoreError("cookies dict has no 'sessionid' and no usable authorization_data — nothing to encrypt")
    payload = _serialize(jar)
    nonce = os.urandom(12)
    blob = AESGCM(key).encrypt(nonce, payload, associated_data=b"igwatch_v1")
    out = nonce + blob  # 12-byte nonce ‖ ciphertext+tag
    p = Path(jar_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(out)
    os.chmod(p, 0o600)
    return str(p)


def decrypt_jar(jar_path: str) -> dict:
    """Read + decrypt an encrypted jar. Returns the cookie dict.

    Raises SessionStoreError on: missing key, wrong key, truncated file.
    Never prints the decrypted cookies.
    """
    key = _resolve_key()
    p = Path(jar_path)
    if not p.exists():
        raise SessionStoreError(f"jar not found: {jar_path}")
    data = p.read_bytes()
    if len(data) < 44:  # 12 nonce + 16 tag minimum
        raise SessionStoreError("jar too small — corrupted or not a v1 file")
    nonce, blob = data[:12], data[12:]
    try:
        payload = AESGCM(key).decrypt(nonce, blob, associated_data=b"igwatch_v1")
    except Exception as exc:
        raise SessionStoreError(
            f"cannot decrypt jar (wrong key or tampered): {exc}") from exc
    return _deserialize(payload)


_JAR_FIELDS = (
    "sessionid", "ds_user_id", "csrftoken", "mid", "ig_did",
    "igdt", "sessionid_legacy", "ig-shb", "shb_id", "maphash",
)
# instagrapi 3.2.x CAA logins can hand back ONLY a structured authorization
# (ig-set-authorization header) with no sessionid cookie. It is kept inside
# the same encrypted container, as a dict — never as a raw Bearer string and
# never as a pretend cookie. `load_session` restores it through the library's
# supported `settings["authorization_data"]` mechanism (auth.py init()).
_AUTH_FIELD = "authorization_data"


def _clean_auth(auth: dict) -> dict:
    """Structural validation against instagrapi 3.2.24's authorization_data.

    The library's `authorization` property base64-encodes a JSON dump of this
    dict and prefixes `Bearer IGT:2:`; `user_id`/`sessionid` read `ds_user_id`
    / `sessionid` from it (auth.py:1052,1072). Anything that cannot produce a
    usable session is rejected instead of being persisted:
      * must be a non-empty dict of scalars (no nested objects/lists);
      * must carry at least one of ds_user_id / sessionid;
      * ds_user_id must be numeric; sessionid must be a plausible long string.
    """
    if not isinstance(auth, dict) or not auth:
        return {}
    clean = {k: v for k, v in auth.items()
             if isinstance(k, str) and isinstance(v, (str, int, bool))}
    if not clean:
        return {}
    uid = clean.get("ds_user_id")
    if uid is not None and not str(uid).isdigit():
        return {}
    sid = clean.get("sessionid")
    if sid is not None and (not isinstance(sid, str) or len(sid) < 30):
        return {}
    if not clean.get("ds_user_id") and not clean.get("sessionid"):
        return {}
    return clean


def _serialize(d: dict) -> bytes:
    import json
    return json.dumps(d, separators=(",", ":")).encode()


def _deserialize(b: bytes) -> dict:
    import json
    return json.loads(b.decode())


# ---- build an instagrapi client from a jar ---------------------------

def load_session(jar_path: str | None = None,
                 username: str | None = None):
    """Return a logged-in `instagrapi.Client`.

    `jar_path` defaults to $IG_SESSION_JAR (required on FadeHost).
    The client is built with the decrypted cookies; the decrypted dict is
    NOT returned to the caller (only the client) so it cannot be printed
    by accident.
    """
    try:
        from instagrapi import Client
    except ImportError as exc:
        raise SessionStoreError(
            "instagrapi is not installed: pip install instagrapi") from exc

    jar_path = jar_path or os.environ.get("IG_SESSION_JAR", "")
    if not jar_path:
        raise SessionStoreError(
            "no jar: pass jar_path or set $IG_SESSION_JAR")
    cookies = decrypt_jar(jar_path)

    cl = Client()
    # The publish path never lets the SDK auto-resolve a challenge and never
    # lets it silently re-POST: see publisher.harden_client (called by the
    # igrunner right after load_session, before the one authorized upload).
    if hasattr(cl, "delay_manager"):
        # Removed in instagrapi 3.2.x — its absence must not kill the probe.
        cl.delay_manager.max_delay = 30
    # Reuse the device identity the login used, when it was persisted next to
    # the jar (igrunner writes ig_settings.json there). Instagram binds a
    # session to its device: a fresh uuid set makes even a plain self-read
    # answer HTTP 200 + status:fail ("We're sorry, but something went wrong").
    settings_path = Path(jar_path).parent / "ig_settings.json"
    if settings_path.exists():
        try:
            import json
            s = json.loads(settings_path.read_text())
            s.pop("cookies", None)          # the jar is the only cookie source
            cl.set_settings(s)
        except Exception as exc:
            import logging
            logging.getLogger("ig_publisher").warning(
                "could not reuse device settings: %s", str(exc)[:120])
    # instagrapi 3.0.4: `login_from_data` was removed. The supported way is to
    # seed the client's `settings["cookies"]` then `init()` — which is exactly
    # what `login_by_sessionid` does internally, but that one also needs the
    # sessionid to start with the numeric user id. Prefer the explicit
    # cookie-dict path so a jar carrying ds_user_id/csrftoken is honoured.
    cookies_dict = {k: v for k, v in cookies.items() if v and k != _AUTH_FIELD}
    cl.settings["cookies"] = cookies_dict
    # CAA sessions: restore the structured authorization through the library's
    # OWN setting — init() reads settings["authorization_data"] (auth.py:631)
    # and `authorization` builds the Bearer header from it. No raw header, no
    # invented cookie field.
    auth = cookies.get(_AUTH_FIELD)
    if isinstance(auth, dict) and auth:
        clean_auth = _clean_auth(auth)
        if clean_auth:
            cl.settings["authorization_data"] = clean_auth
    cl.init()
    if not getattr(cl, "user_id", None) and cookies.get("ds_user_id"):
        cl.user_id = str(cookies["ds_user_id"])
    if username:
        expected = username.lstrip("@").lower()
        import logging
        log = logging.getLogger("ig_publisher")
        actual = (getattr(cl, "username", None) or "").lower()
        if actual and actual != expected:
            log.warning("jar user differs from $IG_USERNAME (got %s)", actual)
    return cl


# ---- CLI entry --------------------------------------------------------

def _main() -> int:
    import sys
    args = sys.argv[1:]
    if not args:
        print("usage: session_store {generate-key|login|refresh|encrypt|decrypt}")
        return 2
    cmd = args[0]
    if cmd == "generate-key":
        k = generate_key()
        print(f"key written to {_KEY_FILE} ({len(k)} hex chars)")
        print("on FadeHost, set $IG_SESSION_KEY to this value instead of shipping the file")
        return 0
    if cmd in ("login", "refresh"):
        return _login_cli(cmd)
    if cmd == "encrypt":
        import json, pathlib
        src = pathlib.Path(args[1]); dst = args[2]
        jar = json.loads(src.read_text())
        print(encrypt_jar(jar, dst))
        return 0
    if cmd == "decrypt":
        # SAFE METADATA ONLY. The old dump printed `v[:6] + "..."` — a real
        # secret fragment — and dumped nested authorization_data verbatim.
        # Field names, value types and counts only; never a byte of a value.
        jar = decrypt_jar(args[1])
        import json as _j

        def _meta(v):
            if isinstance(v, str):
                return {"type": "str", "len_class": ">0" if v else "empty"}
            if isinstance(v, dict):
                return {"type": "dict", "keys": sorted(k for k in v if isinstance(k, str))}
            if isinstance(v, bool):
                return {"type": "bool"}
            return {"type": type(v).__name__}
        print(_j.dumps({k: _meta(v) for k, v in jar.items()}, indent=2))
        return 0
    print(f"unknown command: {cmd}")
    return 2


def _login_cli(cmd: str) -> int:
    """Interactive first-time login on the owner's machine.

    Prompts for username + password (getpass, not echoed), performs the
    Web login via instagrapi, writes the encrypted jar. The owner then
    transfers ONLY the .enc file to FadeHost.
    """
    import getpass
    try:
        from instagrapi import Client
    except ImportError:
        print("pip install instagrapi first")
        return 1

    username = input("Instagram username: ").strip()
    password = getpass.getpass("Instagram password (not echoed): ")
    code = getpass.getpass("2FA code (leave blank if none): ").strip()
    cl = Client()
    kwargs = {"username": username, "password": password, "relogin": False}
    if code:
        kwargs["verification_code"] = code
    cl.login(**kwargs)   # instagrapi 3.0.4: 2FA is handled by this one call

    jar = {k: v for k, v in (cl.cookie_dict or {}).items()
           if k in _JAR_FIELDS and v}
    generate_key()
    out = encrypt_jar(jar, str(_key_dir() / "ig_session.enc"))
    print(f"encrypted jar written to {out}")
    print("transfer this file (not the key) to FadeHost; set $IG_SESSION_JAR + $IG_SESSION_KEY there")
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
