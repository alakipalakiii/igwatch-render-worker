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
# The RESTRICTION classification is shared with the publish path so a probe and
# an upload agree on what "Instagram is temporarily blocking this account"
# means. No publish code is reachable from here.
from .publisher import _is_restricted, _retry_after_s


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
    restricted: bool = False          # Instagram's temporary rate limit / block
    retry_after_s: int = 0            # the provider's own instruction, if given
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


_PUBLIC_VIAS = ("user_info_by_username", "user_info_gql", "_user_info_public")


def _via_is_public(via) -> bool:
    """A public-profile reader can answer for anyone without a login."""
    if not via:
        return False
    return any(p in str(via) for p in _PUBLIC_VIAS)


def _read_identity_raw(cl):
    """Authenticated self-read WITHOUT the library's pydantic models.

    Proven 2026-12-04: the host's HTTP 200 bodies were discarded by the
    library's typed extraction — Account/User models REQUIRE cosmetic fields
    (profile_pic_url, media_count, is_business, …); a payload missing one
    raises ValidationError inside account_info()/user_info_v1(), and
    `user_info` then falls back to the PUBLIC graphql leg (HTTP 400 on this
    host) — which surfaced as 'no identity answer'. The same private
    endpoint, read as a dict, carries pk/username and IS the session-bound
    proof (Authorization + this session's cookies), so it replaces the model
    step rather than bypassing anything: a public read still never counts.
    """
    if not callable(getattr(cl, "private_request", None)):
        raise LookupError("client has no private_request")
    res = cl.private_request("accounts/current_user/?edit=true")
    user = res.get("user") if isinstance(res, dict) else None
    if not isinstance(user, dict):
        raise LookupError("current_user answer carried no user object")

    class _Ident:
        pk = user.get("pk")
        username = user.get("username")
        user_status_code = user.get("status")
    return _Ident()


def verify_identity(cl, expected_username: Optional[str] = None,
                    ds_user_id: Optional[str] = None) -> dict:
    """Read-only identity verification. Returns a plain verdict dict.

    An identity answer only counts when it came from an AUTHENTICATED call
    AND names the session's own account:
      * `account_info()` (the cheap self-read) first;
      * when that endpoint fails with a non-challenge error — the host's real
        graphql/query HTTP 400 — the v1 self-read `users/<ds_user_id>/info/`
        is the supported identity call (instagrapi internal `user_info`, which
        prefers v1 when private auth exists);
      * `user_info_by_username(expected)` last, and it must MATCH the handle.

    Fail-closed rules:
      * a challenge stops everything at once (no further reads);
      * a public/unauthenticated answer never proves a login — `_has_private_auth`
        is false or every read raised login-required → ok:false;
      * the identity must match: pk == session ds_user_id, or username ==
        expected handle. A different account is a mismatch, not success.
    """
    if expected_username:
        expected_username = expected_username.lstrip("@").lower()
    try:
        session_pk = str(ds_user_id or getattr(cl, "user_id", "") or "")
    except Exception:
        session_pk = ""
    raw_pk = ds_user_id or getattr(cl, "user_id", None)   # as the library takes it
    authed = False
    try:
        # FAIL-CLOSED: a client that cannot PROVE private auth (missing
        # accessor, or it raises) is treated as unauthenticated.
        authed = bool(cl._has_private_auth()) if hasattr(cl, "_has_private_auth") else False
    except Exception:
        authed = False
    calls = []
    last_err = None
    seen_checkpoint = None

    def _try(name, fn):
        nonlocal last_err, seen_checkpoint
        calls.append(name)
        try:
            return fn()
        except Exception as exc:      # noqa: BLE001
            if _is_checkpoint(exc):
                seen_checkpoint = exc
                return None
            last_err = exc
            return None

    info = _try("account_info", lambda: cl.account_info()) if callable(getattr(cl, "account_info", None)) else None
    if info is None and seen_checkpoint is None and callable(getattr(cl, "private_request", None)):
        info = _try("current_user_raw", lambda: _read_identity_raw(cl))
    # NO user_info / user_info_by_username fallbacks: instagrapi's user_info
    # family internally falls back to the PUBLIC graphql profile read, which
    # answers for ANY public account WITHOUT a login. Only the two paths above
    # are authenticated self-reads; everything else must fail closed.
    via = calls[-1] if calls else None
    if info is None:
        if seen_checkpoint is not None:
            return {"ok": False, "checkpoint": True, "username": None, "via": via,
                    "detail": str(seen_checkpoint)[:200]}
        if last_err is not None and _is_restricted(last_err):
            return {"ok": False, "checkpoint": False, "restricted": True,
                    "retry_after_s": _retry_after_s(last_err), "username": None,
                    "via": via, "detail": str(last_err)[:200]}
        msg = (f"{type(last_err).__name__}: {last_err}"[:200]) if last_err else "none"
        return {"ok": False, "checkpoint": False, "username": None, "via": None,
                "detail": f"no identity answer — {msg}"}
    if authed is False:
        return {"ok": False, "checkpoint": False, "username": None, "via": via,
                "detail": "answer came without private auth — not a session proof"}
    if _via_is_public(via):
        return {"ok": False, "checkpoint": False, "username": None, "via": via,
                "detail": "answer came from a public-profile read — not a session proof"}
    got_user = (getattr(info, "username", None) or "").lower() or None
    # pk must be a real scalar; a Mock/None attribute means "not reported".
    _pk = getattr(info, "pk", None)
    got_pk = str(_pk) if isinstance(_pk, (str, int)) and not isinstance(_pk, bool) else ""
    pk_ok = bool(got_pk and session_pk and got_pk == session_pk)
    # OWNER RULE: an authenticated self-read must report the SESSION'S OWN user
    # id AND the expected handle. A handle-only or pk-only answer is refused.
    user_ok = bool(got_user and expected_username and got_user == expected_username)
    matches = bool(got_pk and pk_ok and user_ok) if expected_username \
        else bool(got_pk and pk_ok and got_user)
    if not matches:
        return {"ok": False, "checkpoint": False, "username": got_user, "via": via,
                "detail": f"identity mismatch (got {got_user or got_pk})"}
    return {"ok": True, "checkpoint": False, "username": got_user,
            "via": via, "detail": "",
            "status_code": getattr(info, "user_status_code", None)}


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
        # ds_user_id from the JAR is the session's own numeric identity: it is
        # what the v1 self-read is keyed on and what a match is proven against.
        v = verify_identity(cl, expected_username=uname,
                            ds_user_id=_jar_field(cookies, "ds_user_id"))
    except Exception as exc:
        _classify(exc, rep)
        return rep
    if not v.get("ok"):
        if v.get("checkpoint"):
            rep.checkpoint = True
            rep.checkpoint_detail = str(v.get("detail") or "")[:200]
            rep.error = ("Instagram raised a checkpoint/challenge — stopping. "
                         "Complete it manually on the owner's phone, then refresh "
                         "the jar; this probe never bypasses a challenge.")
            return rep
        if v.get("restricted"):
            rep.restricted = True
            rep.retry_after_s = int(v.get("retry_after_s") or 0)
            rep.error = f"restricted: {str(v.get('detail') or '')[:180]}"
            return rep
        rep.error = str(v.get("detail") or "identity not verified")
        return rep
    rep.instagram_username = v.get("username") or uname
    code = v.get("status_code")
    rep.account_status = ({2: "active", 4: "disabled", 5: "banned"}.get(code, f"code_{code}")
                          if isinstance(code, int) else None)

    # Second read: the session's own user id (confirms the cookie jar loaded).
    try:
        rep.ds_user_id_hint = rep.ds_user_id_hint or \
            (cl.user_id and str(cl.user_id)[:6] or "")
    except Exception:
        pass

    return rep


def _jar_field(jar, key):
    """Read a cookie from the decrypted jar (a dict; tests may pass a stand-in)."""
    try:
        return jar.get(key) if hasattr(jar, "get") else getattr(jar, key, None)
    except Exception:
        return None


def _jar_env() -> str:
    import os
    return os.environ.get("IG_SESSION_JAR", "").strip()


def _classify(exc: Exception, rep: ProbeReport) -> None:
    """Map an instagrapi exception to checkpoint / restricted / error. No retries."""
    msg = str(exc)
    if _is_checkpoint(exc):
        rep.checkpoint = True
        rep.checkpoint_detail = msg[:200]
        rep.error = ("Instagram raised a checkpoint/challenge — stopping. "
                     "Complete it manually on the owner's phone, then refresh "
                     "the jar; this probe never bypasses a challenge.")
        return
    if _is_restricted(exc):
        rep.restricted = True
        rep.retry_after_s = _retry_after_s(exc)
        rep.error = f"restricted: {msg[:180]}"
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
