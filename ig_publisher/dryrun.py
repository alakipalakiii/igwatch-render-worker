"""dryrun.py — preview-only publish check (no create call, no network).

Re-exported from publisher.dry_run; this module is the CLI entry point so
the owner can run a preview before flipping the master switch:

    python -m ig_publisher.dryrun /path/to/file.mp4 --as-reel
"""
from __future__ import annotations

import argparse
import json
import sys

from .publisher import dry_run as _dry_run


def main() -> int:
    ap = argparse.ArgumentParser(description="IGWatchBot dry-run pre-check")
    ap.add_argument("file", help="path to a local media file")
    ap.add_argument("--as-reel", action="store_true",
                    help="validate against Reel caps (90 s / 512 MB)")
    args = ap.parse_args()
    # dry_run does NOT need a client — it only runs media_pre + switch read.
    report = _dry_run(client=None, image_or_video_path=args.file,
                      as_reel=args.as_reel)
    print(json.dumps(report, indent=2))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
