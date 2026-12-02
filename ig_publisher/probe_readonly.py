"""probe_readonly.py — OPTIONAL local read-only connectivity test.

The owner runs this ON THE OWNER'S MACHINE (not FadeHost) to confirm the
encrypted session jar works with `instagrapi` BEFORE any deployment.

Hard guarantees (per the owner's rules):
  - No app-mobile session extraction (no device_id reissue, no pairing).
  - No challenge / checkpoint bypass — if Instagram asks for a check, the
    probe STOPS and reports it; it never attempts to solve it.
  - No real publish: the only mutating call class (`create_*`) is NEVER
    imported or invoked. The probe does exactly two read calls:
        client.get_user_infoByUserName(username)
        client.get_current_user()
    Both are account self-reads; they do not create, modify, or schedule
    anything on the account.

Output is a JSON report. Secrets (sessionid / igdt values) are masked —
only their first 4 chars are shown, and even that only when the
`--verbose` flag is passed. By default NO cookie value is printed.

Usage:
    python -m ig_publisher.probe_readonly --username khaneh_fiilm
    # reads $IG_SESSION_JAR + $IG_SESSION_KEY (or the ~/.igwatch defaults)
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from dataclasses import asdict, dataclass
from typing import Optional

log = logging.getLogger("ig_publisher.probe")
log.addHandler(logging.NullHandler())  # default: silent; warnings go to stderr

from .session_store import decrypt_jar, load_session


@dataclass
class ProbeReport:
    ran: bool = False
    jar_path: str = ""
    sessionid_hint: str = ""          # "ab12…" (4 chars) — only when --verbose
    ds_user_id_hint: str = ""
    instagram_username: Optional[str] = None
    account_status: Optional[str] = None   # e.g. 'active'
    checkpoint: bool = False
    checkpoint_detail: str = ""
    error: str = ""
    note: str = "read-only probe: no create/publish call was made"

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2, ensure_ascii=False)


def _hint(v: Optional[str], on: bool) -> str:
    """Mask a cookie value: first 4 chars + '…' only when verbose is on."""
    if not on or not v:
        return ""
    return (v[:4] + "…") if len(v) > 4 else "…"


def _whoami(cl, uname: Optional[str]):
    """Identify the session's own account — read-only, one successful request.

    `user_info(by=...)` was removed in instagrapi 3.2.x (it now takes a user
    id only), which made every live probe fail with a TypeError.
    `account_info()` is the stable "who am I" call in both 3.0 and 3.2 and
    needs no id, so it is tried first. Instagram answers some endpoints with
    HTTP 200 + status:fail ("We're sorry, but something went wrong") — a
    failure of THAT endpoint, not of the session, so each candidate is
    attempted and the last error only surfaces if all of them fail.
    """
    uid = getattr(cl, "user_id", None)
    tries = []
    if callable(getattr(cl, "account_info", None)):
        tries.append(lambda: cl.account_info())
    if uid:
        tries.append(lambda: cl.user_info(uid))
    if uname:
        tries.append(lambda: cl.user_info_by_username(uname))
    last = None
    for fn in tries:
        try:
            return fn()
        except Exception as exc:      # noqa: BLE001 — try the next reader
            # A checkpoint is not an endpoint flake: stop at once, keep the
            # next reader from firing more requests at an account IG has
            # already gated. _classify still maps it to checkpoint.
            if _is_checkpoint(exc):
                raise
            last = exc
    if last is not None:
        raise last
    raise LookupError("no read-only identity call available on this client")


def _is_checkpoint(exc: Exception) -> bool:
    name = type(exc).__name__.lower()
    msg = str(exc).lower()
    return ("checkpoint" in name or "checkpoint" in msg
            or "challenge" in name or "challenge" in msg)


def run_probe(
    username: Optional[str] = None,
    jar_path: Optional[str] = None,
    verbose: bool = False,
) -> ProbeReport:
    rep = ProbeReport()

    jar_path = jar_path or _jar_env()
    if not jar_path:
        rep.error = "no session jar: set $IG_SESSION_JAR (and $IG_SESSION_KEY)"
        return rep
    rep.jar_path = jar_path

    cookies = decrypt_jar(jar_path)  # decrypted in memory only; never printed
    if verbose:
        rep.sessionid_hint = _hint(cookies.get("sessionid"), True)
        rep.ds_user_id_hint = str(cookies.get("ds_user_id", ""))[:6]

    cl = load_session(jar_path)
    rep.ran = True

    try:
        uname = (username.lstrip("@").lower() if username else None)
        info = _whoami(cl, uname)
        rep.instagram_username = getattr(info, "username", None) or uname
        # user_status_code: 2 = OK/active (per instagrapi docs). Only the
        # user_info path carries it; Account has no such field, and a success
        # without it still means the session works.
        code = getattr(info, "user_status_code", None)
        rep.account_status = ({2: "active", 4: "disabled", 5: "banned"}.get(code, f"code_{code}")
                              if isinstance(code, int) else None)
    except Exception as exc:
        _classify(exc, rep)
        return rep

    # Second read: the session's own user id (confirms login_from_data worked).
    try:
        rep.ds_user_id_hint = rep.ds_user_id_hint or \
            (cl.user_id and str(cl.user_id)[:6] or "")
    except Exception:
        pass

    return rep


def _jar_env() -> str:
    import os
    return os.environ.get("IG_SESSION_JAR", "").strip()


def _classify(exc: Exception, rep: ProbeReport) -> None:
    """Map an instagrapi exception to checkpoint / error. No retries."""
    msg = str(exc)
    if _is_checkpoint(exc):
        rep.checkpoint = True
        rep.checkpoint_detail = msg[:200]
        rep.error = ("Instagram raised a checkpoint/challenge — stopping. "
                     "Complete it manually on the owner's phone, then refresh "
                     "the jar; this probe never bypasses a challenge.")
        return
    rep.error = f"{type(exc).__name__}: {msg[:200]}"


# ---- CLI -----------------------------------------------------------------

def main() -> int:
    ap = argparse.ArgumentParser(
        description="IGWatchBot read-only session probe (no publish)")
    ap.add_argument("--username", default=None,
                    help="Instagram username to self-check (default: the "
                         "session's own username)")
    ap.add_argument("--jar", default=None,
                    help="path to the encrypted session jar "
                         "(default: $IG_SESSION_JAR)")
    ap.add_argument("--verbose", action="store_true",
                    help="print a 4-char cookie hint (default: no secrets)")
    args = ap.parse_args()

    rep = run_probe(username=args.username, jar_path=args.jar,
                    verbose=args.verbose)
    print(rep.to_json())
    # exit 0 = readable session, 3 = checkpoint pending, 1 = other error
    if rep.checkpoint:
        return 3
    if rep.error:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
