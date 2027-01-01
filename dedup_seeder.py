#!/usr/bin/env python3
"""paperless-dedup-seeder — merge document piles without feeding your archive duplicates.

Scans any number of source directories ("piles"), hashes every file with
SHA-256, and writes a CSV ledger recording each file's disposition:

    kept        first file seen with this content hash
    duplicate   same content already seen (ledger names the file it duplicates)
    skipped     excluded by a pattern, or not a regular file
    error       could not be read (ledger records why)

The ledger is the product: it makes an ingest auditable (every file accounted
for) and resumable (re-running `scan` against an existing ledger keeps prior
decisions; `stage` only copies what is not already staged).

Typical flow:

    python3 dedup_seeder.py scan  ./pile-a ./pile-b --ledger ledger.csv
    python3 dedup_seeder.py stage --ledger ledger.csv --output ./unique
    python3 dedup_seeder.py summary --ledger ledger.csv

`stage` copies each kept file once into <output>/<pile>/, resolving basename
collisions between *different* documents by prefixing the short hash — the
same trick the original production run used. Nothing is ever deleted, and
source files are never modified.

No third-party dependencies. Python 3.9+.
"""

from __future__ import annotations

import argparse
import csv
import fnmatch
import hashlib
import os
import shutil
import sys
from pathlib import Path

CHUNK = 1 << 20  # 1 MiB streaming reads — large PDFs never load into memory
LEDGER_FIELDS = [
    "source_path",
    "sha256",
    "size_bytes",
    "pile",
    "status",
    "duplicate_of",
    "staged_path",
]


def sha256_of(path: Path) -> str:
    """Stream a file's SHA-256 in 1 MiB chunks."""
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(CHUNK), b""):
            h.update(chunk)
    return h.hexdigest()


def pile_name(path: Path) -> str:
    """A pile is named after its root directory (last component)."""
    name = path.resolve().name or "pile"
    return name.replace(os.sep, "_")


def iter_files(root: Path):
    """Yield regular files under root in deterministic (sorted) order."""
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames.sort()
        for name in sorted(filenames):
            yield Path(dirpath) / name


def load_ledger(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_ledger(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=LEDGER_FIELDS)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in LEDGER_FIELDS})


def cmd_scan(args: argparse.Namespace) -> int:
    ledger_path = Path(args.ledger)
    rows = load_ledger(ledger_path)
    # Resume support: files already in the ledger keep their rows and their
    # hashes still count as "seen", so a re-run never un-dedups anything.
    seen: dict[str, str] = {}
    known_paths: set[str] = set()
    for r in rows:
        known_paths.add(r["source_path"])
        if r["status"] in ("kept", "staged") and r["sha256"]:
            seen.setdefault(r["sha256"], r["source_path"])

    excludes = args.exclude or []
    new_rows = 0
    for source in args.sources:
        root = Path(source)
        if not root.is_dir():
            print(f"warning: {root} is not a directory, skipping", file=sys.stderr)
            continue
        pile = pile_name(root)
        for file_path in iter_files(root):
            rel = str(file_path)
            if rel in known_paths:
                continue
            row = {
                "source_path": rel,
                "sha256": "",
                "size_bytes": "",
                "pile": pile,
                "status": "",
                "duplicate_of": "",
                "staged_path": "",
            }
            if any(fnmatch.fnmatch(file_path.name, pat) for pat in excludes):
                row["status"] = "skipped"
                row["duplicate_of"] = "excluded by pattern"
            elif not file_path.is_file() or file_path.is_symlink():
                row["status"] = "skipped"
                row["duplicate_of"] = "not a regular file"
            else:
                try:
                    row["size_bytes"] = str(file_path.stat().st_size)
                    digest = sha256_of(file_path)
                    row["sha256"] = digest
                    if digest in seen:
                        row["status"] = "duplicate"
                        row["duplicate_of"] = seen[digest]
                    else:
                        seen[digest] = rel
                        row["status"] = "kept"
                except OSError as exc:
                    row["status"] = "error"
                    row["duplicate_of"] = str(exc)[:120]
            rows.append(row)
            new_rows += 1

    write_ledger(ledger_path, rows)
    counts = summarize(rows)
    print(
        f"scanned {new_rows} new file(s); ledger now holds {len(rows)} row(s): "
        + ", ".join(f"{k}={v}" for k, v in sorted(counts.items()))
    )
    print(f"ledger: {ledger_path}")
    return 0


def cmd_stage(args: argparse.Namespace) -> int:
    ledger_path = Path(args.ledger)
    rows = load_ledger(ledger_path)
    if not rows:
        print(f"error: no ledger at {ledger_path} — run `scan` first", file=sys.stderr)
        return 1
    out_root = Path(args.output)
    used_names: dict[tuple[str, str], str] = {}
    copied = already = failed = 0
    for r in rows:
        if r["status"] == "staged" and r.get("staged_path") and Path(r["staged_path"]).exists():
            already += 1
            continue
        if r["status"] != "kept":
            continue
        src = Path(r["source_path"])
        dest_dir = out_root / r["pile"]
        dest_dir.mkdir(parents=True, exist_ok=True)
        name = src.name
        key = (r["pile"], name)
        # Different documents, same basename: prefix the short hash so both
        # survive. Same document reaching here twice keeps its first name.
        if key in used_names and used_names[key] != r["sha256"]:
            name = f"{r['sha256'][:8]}__{name}"
        used_names[(r["pile"], name)] = r["sha256"]
        dst = dest_dir / name
        try:
            if dst.exists() and sha256_of(dst) == r["sha256"]:
                pass  # a previous interrupted run already staged this file
            else:
                shutil.copy2(src, dst)
            r["status"] = "staged"
            r["staged_path"] = str(dst)
            copied += 1
        except OSError as exc:
            r["status"] = "error"
            r["duplicate_of"] = f"stage failed: {exc}"[:120]
            failed += 1
    write_ledger(ledger_path, rows)
    print(f"staged={copied} already-staged={already} failed={failed}")
    print(f"unique files in: {out_root}")
    return 0 if failed == 0 else 1


def summarize(rows: list[dict]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for r in rows:
        key = r["status"].split(":")[0] or "unknown"
        counts[key] = counts.get(key, 0) + 1
    return counts


def cmd_summary(args: argparse.Namespace) -> int:
    rows = load_ledger(Path(args.ledger))
    if not rows:
        print(f"error: no ledger at {args.ledger}", file=sys.stderr)
        return 1
    counts = summarize(rows)
    total_bytes = sum(int(r["size_bytes"]) for r in rows if r["size_bytes"].isdigit())
    kept_bytes = sum(
        int(r["size_bytes"])
        for r in rows
        if r["status"] in ("kept", "staged") and r["size_bytes"].isdigit()
    )
    print(f"files accounted for : {len(rows)}")
    for k in sorted(counts):
        print(f"  {k:<10} {counts[k]}")
    print(f"bytes scanned        : {total_bytes:,}")
    print(f"bytes kept (unique)  : {kept_bytes:,}")
    print(f"bytes saved by dedup : {total_bytes - kept_bytes:,}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="dedup_seeder",
        description="Deduplicate document piles by SHA-256 content hash, "
        "with a CSV ledger that makes the ingest auditable and resumable.",
    )
    sub = p.add_subparsers(dest="command", required=True)

    s = sub.add_parser("scan", help="hash source piles and build/extend the ledger")
    s.add_argument("sources", nargs="+", help="source directories (piles), first pile wins on duplicates")
    s.add_argument("--ledger", default="./ledger.csv", help="ledger CSV path (default: ./ledger.csv)")
    s.add_argument(
        "--exclude",
        action="append",
        metavar="GLOB",
        help="filename glob to skip, e.g. --exclude '*.tmp' (repeatable)",
    )
    s.set_defaults(func=cmd_scan)

    t = sub.add_parser("stage", help="copy each kept file once into the output tree")
    t.add_argument("--ledger", default="./ledger.csv", help="ledger CSV path (default: ./ledger.csv)")
    t.add_argument("--output", default="./unique", help="output directory (default: ./unique)")
    t.set_defaults(func=cmd_stage)

    m = sub.add_parser("summary", help="print ledger totals")
    m.add_argument("--ledger", default="./ledger.csv", help="ledger CSV path (default: ./ledger.csv)")
    m.set_defaults(func=cmd_summary)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
