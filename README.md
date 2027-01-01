# paperless-dedup-seeder

**Merge document piles without drowning your archive in duplicates.**

Sooner or later every document archive — Paperless-ngx or otherwise — faces
the same moment: you have documents in three, four, five places at once.
A downloads folder. An old drive export. Email attachments. A shared folder
somebody kept "just in case." The same tax return lives in all of them,
under three different filenames.

Feed those piles straight into an archive and you import every duplicate
with them — wasted storage, doubled OCR work, and search results full of
identical documents. Deduplicating *after* import means fighting the
archive's own tooling. This tool deduplicates *before* anything is ingested,
and proves its work.

## How it works

1. **Scan** — walk any number of source directories ("piles") and hash every
   file with SHA-256, streaming in 1 MiB chunks so multi-hundred-megabyte
   scans never load a file into memory. Content decides identity, not
   filenames: the same document under two names is one document.
2. **Ledger** — every file gets a row in a CSV ledger: its path, hash, size,
   pile, and disposition — `kept`, `duplicate` (with a pointer to the file it
   duplicates), `skipped`, or `error`. First pile wins, in the order you list
   them. The ledger is the audit trail: after a run you can answer "what
   happened to *that* file?" for every single file.
3. **Stage** — copy each kept file exactly once into an output tree grouped
   by pile. Two *different* documents that happen to share a filename both
   survive: the second gets a short-hash prefix. Nothing is deleted, and
   source files are never modified.

Both steps are **resumable**. Re-running `scan` against an existing ledger
keeps prior decisions and only processes new files. Re-running `stage`
skips anything already staged and verifies staged copies by hash, so an
interrupted run picks up where it left off instead of starting over.

## Field result

In its first production run, seeding a personal Paperless-ngx archive from
several overlapping piles, this approach accounted for every file across the
sources and produced:

- **1,951 unique documents** staged for ingest
- **1,106 duplicates caught** by content hash before they reached the archive

That's roughly one duplicate stopped for every two documents kept — the
difference between an archive and a junk drawer.

## Usage

```bash
# 1. Scan two piles into a ledger (order matters: first pile wins)
python3 dedup_seeder.py scan ./downloads-pile ./old-export --ledger ledger.csv

# 2. Stage the unique files, grouped by pile
python3 dedup_seeder.py stage --ledger ledger.csv --output ./unique

# 3. Check the totals any time
python3 dedup_seeder.py summary --ledger ledger.csv
```

Skip junk while scanning (repeatable glob):

```bash
python3 dedup_seeder.py scan ./pile-a ./pile-b \
    --ledger ledger.csv --exclude '*.tmp' --exclude '.DS_Store'
```

Then point your archive's consume folder at `./unique/`, or copy the staged
tree wherever your ingest expects it. The ledger stays behind as the record
of what was ingested, what was dropped as a duplicate, and why.

## Ledger format

| column        | meaning                                                        |
|---------------|----------------------------------------------------------------|
| `source_path` | path of the file as scanned                                    |
| `sha256`      | SHA-256 content hash (empty for skipped files)                 |
| `size_bytes`  | file size in bytes                                             |
| `pile`        | source directory the file came from                            |
| `status`      | `kept`, `duplicate`, `skipped`, `error`, or `staged` after staging |
| `duplicate_of`| for duplicates: the kept file with identical content           |
| `staged_path` | where the unique copy landed (after `stage`)                   |

## Requirements

Python 3.9+, standard library only. No accounts, no API keys, no network.

## License

MIT — see [LICENSE](LICENSE).
