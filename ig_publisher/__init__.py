"""IGWatchBot — Direct Instagram Publisher.

Publishes photos, videos, and Reels directly to an Instagram account
(`khaneh_fiilm`) via `instagrapi` — no Buffer, no Meta developer app,
no intermediary publishing service.

Modules:
    publisher.py     DirectInstagramPublisher (core, gated)
    session_store.py encrypted session persistence (AES-256-GCM)
    media_pre.py     media pre-checks (size / codec / duration / aspect)
    dryrun.py        preview-only publish (no create call)

Security invariants:
    - No secret, cookie, or token is ever printed to stdout or logs.
    - The encrypted session jar is the only artifact that crosses machines.
    - Master switch (IG_MASTER_SWITCH) defaults to OFF; no real post fires
      without an explicit owner action.
    - Checkpoint / challenge responses are surfaced as errors, never auto-solved.
"""

__all__ = [
    "DirectInstagramPublisher",
    "PublishOutcome",
    "CheckpointRequired",
    "load_session",
    "encrypt_jar",
    "decrypt_jar",
    "pre_check",
]

from .publisher import DirectInstagramPublisher, PublishOutcome, CheckpointRequired
from .session_store import load_session, encrypt_jar, decrypt_jar
from .media_pre import pre_check
