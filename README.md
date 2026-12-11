# seedbox — persistent BEP-3 seeding & cross-file piece repair

A mirror-side service for BitTorrent v1 (BEP-3) multi-file packages. Instead
of re-fetching a whole package when one block rots, it keeps every registered
torrent on a persistent volume, verifies per-piece SHA-1, and repairs single
pieces across the files they span — over a plain HTTP API. Standard library
only (Python 3.11), one process, stays resident on any bad input.

## Run

```sh
docker compose up --build          # serves on :8080, volume seedbox-data
# or without docker:
python3 app/main.py --data ./data --port 8080
```

## API

| Method & path | Meaning |
| --- | --- |
| `POST /torrents` | Register a `.torrent` (request body). `201` created, `200` idempotent re-import (original state kept). `400 {"error","offset"}` on invalid metainfo. |
| `GET /torrents` | List registered torrents. |
| `GET /torrents/<ih>/status` | Per-piece and per-file state (chunked JSON stream; `?pieces=0` to omit the piece list). |
| `GET /torrents/<ih>/torrent` | Stream the canonical `.torrent`; byte-identical, hence same `info_hash`; re-importing it passes all checks and is a no-op. |
| `PUT /torrents/<ih>/files/<path...>` | Upload one declared file. Must be exactly the declared length; may contain bad blocks. All overlapping pieces are recomputed (boundary pieces read across neighbour files). |
| `GET /torrents/<ih>/files/<path...>` | Stream the file, but only if every overlapping piece is verified (`409` otherwise). |
| `PUT /torrents/<ih>/pieces/<n>` | Repair 0-based piece `n`. Body must be exactly the piece and match its SHA-1; only the spanned file slices are written. Length/hash mismatch or a broken stream → rejected, nothing changes. |
| `GET /torrents/<ih>/pieces/<n>` | Stream piece `n` if verified (`409` otherwise). |
| `GET /volume` | `allocated_bytes` (du-style), `apparent_bytes`, `total_length`, `budget_bytes` = 1.2×total + 4 MiB, `within_budget`. |
| `GET /health` | Liveness. |

File paths are torrent-relative, including the root name:
`/torrents/<ih>/files/demo-pack/data/blob.bin` for multi-file torrents,
`/torrents/<ih>/files/single.bin` for single-file ones.

## Metainfo validation (all rejected with reason + byte offset)

* bad header (top level is not a dictionary / invalid first token)
* non-canonical bencode: unsorted or duplicate dict keys, integer leading
  zeros / `-0`, string-length leading zeros
* out-of-bounds truncation (offset = where the input ran out)
* trailing bytes after the top-level value
* nesting deeper than 100 levels
* illegal paths: empty / `.` / `..` components, `/` `\` NUL inside a
  component, absolute paths; conflicting paths (duplicates, or a path used
  as both file and directory)
* `pieces` mismatch: length must be 20 × ⌈total ÷ piece_length⌉
* structural errors: missing `info`/`name`/`piece length`/`pieces`,
  both `length` and `files` present, negative lengths, …

Offsets point at the offending token (or, for truncation, at the end of
input; for semantic errors, at the offending value). Rejection never
touches existing state and never stops the daemon.

## Consistency, concurrency, and resource bounds

* **Only acknowledged changes survive restarts.** Uploads stream to
  `tmp/`, then commit under a per-torrent lock: rename to
  `data/<file>.<generation>`, fsync, atomic `state.json` replace
  (tmp+fsync+rename), and only then is the success response sent. Startup
  wipes `tmp/`, removes stray `.tmp-*` entries and deletes generations the
  committed state does not name, so `kill -9` mid-write plus any number of
  restarts leaves exactly the acknowledged state.
* **Queries never queue behind writes.** Each commit publishes an
  immutable snapshot `(piece flags, generations, verified count)`;
  `GET /torrents` and `status` (including `?pieces=0`) read the snapshot
  without taking the commit lock and stream batched chunked JSON. File /
  piece exports take the lock only for the short verify-and-open critical
  section, then stream lock-free from held fds.
* **Fast, lean metainfo path.** `torrentmeta.py` fuses strict canonical
  bencode validation with BEP-3 extraction: a tight marker-driven fast
  path handles the regular schema (tens of thousands of files in ~0.2 s)
  and any exotic or malformed input falls back to the full offset-accurate
  scanner. A compact `meta.json` sidecar (written inside the same atomic
  registration staging rename) lets restarts rebuild metadata without
  re-parsing the `.torrent`. State is a compact v2 document (raw piece
  flags + a flat generation array) instead of 30k record objects.
* **Slow pulls don't block and see start-of-pull bytes.** Exports open the
  current generation's fds under a short lock, then stream lock-free; a
  concurrent upload swaps in a new inode (the reader keeps the old one),
  and repairs to verified pieces write hash-identical bytes. Uploads and
  repairs only hold the lock for the commit critical section.
* **Bounded memory.** Fixed 256 KiB streaming buffers everywhere; forged
  Content-Lengths are rejected before the body is read; metainfo is capped
  at 32 MiB; piece hashes are kept as one flat bytes object; per-file
  ranges use compact integer arrays; `/status` is streamed as batched
  chunked JSON. A glibc arena cap (`MALLOC_ARENA_MAX=2`, set in
  `main.py` and the image) plus periodic `malloc_trim` keep RSS flat under
  thread churn. Nothing scales with declared total length beyond the
  number of pieces/files the metadata itself declares.
* **Idle volume ≤ 1.2 × total length + 4 MiB.** Payload files are sparse
  (`ftruncate`), only written blocks allocate, old generations are unlinked
  at commit, and `tmp/` is empty at idle. Check with `GET /volume`.

## Samples & tests

* `samples/valid/` — a single-file and a multi-file torrent plus payloads.
* `samples/bad_torrents/` — one `.torrent` per rejection class above.
* `samples/bad_pieces/` — corrupt / short / over-long pieces and a
  bad-block variant of `demo-pack/data/blob.bin`.
* `tools/make_samples.py` — regenerates everything deterministically.
* `tools/e2e_test.py` — spawns the real server and checks registration,
  rejection offsets, bad-block upload + piece repair, exports and
  re-import, `kill -9` recovery, slow-pull concurrency, and the volume
  budget:

```sh
python3 tools/make_samples.py
python3 tools/e2e_test.py
```

### Large-scale benchmark

`tools/scale_bench.py` reproduces the 6 × 30 000-file scenario (first/last
file 8 KiB, the rest 16 KiB, 16 KiB pieces — the half-piece shift makes
every middle file straddle two pieces and every piece span two files):

```sh
python3 tools/scale_bench.py prepare --corpus /tmp/scale-corpus
python3 tools/scale_bench.py run --corpus /tmp/scale-corpus \
    --data /tmp/scale-data --port 18101 --label run
# against a server left running on the same --data volume:
python3 tools/scale_bench.py sla --corpus /tmp/scale-corpus \
    --port 18101 --ih <info-hash> --storm-s 6
```

`run` registers six torrents, re-imports one, fetches full status four
times, runs a 12-lane staggered upload of 180 good late-segment files and
180 piece repairs, then `kill -9` + restart and reports phase timings and
RSS (sampled VmRSS plus VmHWM). `sla` overlaps a slow verified-file pull
with a sustained write/repair storm while densely probing
`/torrents`, `status?pieces=0` and `/volume` (each must return within
0.5 s with zero failures), and exercises the bad-block → 409 → repair →
byte-exact recovery cycle. The bench can drive the pristine baseline via
`--app-dir /tmp/oldapp` for an A/B comparison.

## Layout

```
app/bencode.py      strict canonical bencode encoder + generic parser
app/torrentmeta.py  BEP-3 validation with fused fast/slow scanner
app/storage.py      volume layout, compact state/meta cache, crash commits
app/server.py       HTTP API (ThreadingHTTPServer, lock-free status)
app/main.py         entry point (arena cap, heap-trim loop)
tools/              sample generator, e2e test, scale benchmark
samples/            generated sample corpus
```
