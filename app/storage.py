"""Persistent, crash-safe storage for registered torrents.

On-disk layout under the data directory:

    <data>/torrents/<info_hash_hex>/
        torrent          raw .torrent bytes (the authoritative metainfo),
                         written tmp+rename at registration
        meta.json        compact derived-metainfo cache (same atomic
                         staging rename); lets restarts avoid re-parsing
                         tens of thousands of file entries.  A missing or
                         invalid cache transparently falls back to parsing
                         `torrent`.
        state.json       committed piece/generation state, compact JSON v2,
                         tmp+fsync+rename (legacy v1 is read and upgraded)
        data/<i>.<gen>   payload of declared file <i>, generation <gen>
        tmp/             in-progress upload/repair buffers (wiped on boot)

Crash rules (only acknowledged changes survive restarts):
  * a file upload is streamed to tmp/, hashed, then committed under the
    per-torrent lock: rename to data/<i>.<gen+1>, fsync, state commit,
    and only then is the success response sent;
  * a piece repair is hash-checked first, then pwritten into the current
    generation files and committed to state;
  * state.json is replaced atomically, so restarts see either the old or
    the new committed state;
  * startup wipes tmp/, removes stray .tmp-* entries and deletes
    generations the committed state does not name.

Read paths (/status, GET /torrents) use an immutable snapshot published
after every commit and never take the per-torrent commit lock, so a
storm of writes cannot block queries.
"""

import base64
import bisect
import hashlib
import json
import os
import shutil
import sys
import threading
import time
import uuid
from array import array

from torrentmeta import FileMeta, TorrentMeta, parse_torrent

CHUNK = 1 << 18  # 256 KiB streaming buffer


def log(msg):
    sys.stderr.write("[%s] %s\n" % (time.strftime("%Y-%m-%dT%H:%M:%S"), msg))
    sys.stderr.flush()


def _fsync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write(path, data):
    """Write *data* to *path* atomically (tmp file + fsync + rename)."""
    tmp = os.path.join(os.path.dirname(path), ".tmp-" + uuid.uuid4().hex)
    try:
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.rename(tmp, path)
        _fsync_dir(os.path.dirname(path))
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _remove_tmp_entry(path):
    """Remove a .tmp-* entry whether it is a file or a directory."""
    if os.path.isdir(path) and not os.path.islink(path):
        shutil.rmtree(path, ignore_errors=True)
    else:
        try:
            os.unlink(path)
        except OSError:
            pass


def malloc_trim():
    """Best-effort return of freed glibc heap pages to the OS."""
    if sys.platform != "linux":
        return
    try:
        import ctypes
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass


# ------------------------------------------------------- metainfo cache
def meta_cache_bytes(meta):
    """Compact JSON cache of everything needed to serve a torrent."""
    return json.dumps({
        "v": 1,
        "ih": meta.info_hash_hex,
        "name": meta.name,
        "pl": meta.piece_length,
        "single": meta.single,
        "pieces": base64.b64encode(meta.pieces).decode("ascii"),
        "files": [[f.path_str, f.length, f.offset] for f in meta.files],
    }, separators=(",", ":")).encode("ascii")


def meta_from_cache(raw):
    """Rebuild a TorrentMeta from :func:`meta_cache_bytes` output."""
    c = json.loads(raw.decode("utf-8"))
    if c.get("v") != 1:
        raise ValueError("unsupported meta cache version")
    pieces = base64.b64decode(c["pieces"])
    if len(pieces) % 20 != 0:
        raise ValueError("bad cached pieces")
    flist = c["files"]
    files = [FileMeta(i, ps, int(ln), int(off))
             for i, (ps, ln, off) in enumerate(flist)]
    meta = TorrentMeta()
    meta.info_hash_hex = c["ih"]
    meta.info_hash = bytes.fromhex(c["ih"])
    meta.name = c["name"]
    meta.piece_length = int(c["pl"])
    meta.pieces = pieces
    meta.files = files
    meta.path_index = {f.path_str: f.index for f in files}
    meta.single = bool(c["single"])
    meta.total_length = sum(f.length for f in files)
    meta.num_pieces = len(pieces) // 20
    return meta


class TorrentStore:
    """State and disk operations for one registered torrent."""

    def __init__(self, tdir, meta, pieces_ok, gens):
        self.dir = tdir
        self.meta = meta
        self.lock = threading.Lock()
        self.pieces_ok = pieces_ok      # bytearray of 0/1, len == num_pieces
        self.gens = gens               # list[int] per file; 0 == no generation
        self.verified = sum(pieces_ok)
        pl = meta.piece_length
        # Compact per-file piece ranges as raw 64-bit arrays (one Python int
        # pair per file would retain ~100+ bytes/file of objects).
        self.fr_first = array("q")
        self.fr_last = array("q")
        for f in meta.files:
            if f.length == 0 or meta.num_pieces == 0:
                self.fr_first.append(0)
                self.fr_last.append(-1)
            else:
                self.fr_first.append(f.offset // pl)
                self.fr_last.append((f.offset + f.length - 1) // pl)
        self.file_starts = [f.offset for f in meta.files]
        # Immutable read snapshot: (pieces bytes, generation tuple, count).
        self.snap = (bytes(self.pieces_ok), tuple(self.gens), self.verified)

    def _publish_locked(self):
        self.verified = sum(1 for v in self.pieces_ok if v)
        self.snap = (bytes(self.pieces_ok), tuple(self.gens), self.verified)

    # ------------------------------------------------------------------ paths
    def data_dir(self):
        return os.path.join(self.dir, "data")

    def tmp_dir(self):
        return os.path.join(self.dir, "tmp")

    def data_path(self, idx, gen=None):
        g = self.gens[idx] if gen is None else gen
        return os.path.join(self.data_dir(), "%d.%d" % (idx, g))

    def new_tmp(self, prefix):
        return os.path.join(self.tmp_dir(), "%s-%s" % (prefix, uuid.uuid4().hex))

    # ------------------------------------------------------------------ state
    def state_bytes(self):
        # Compact v2: raw piece flags as base64 plus a flat generation
        # array (0 == never uploaded).  Serializes in a couple of ms even
        # at 30k files.
        return json.dumps({
            "v": 2,
            "p": base64.b64encode(bytes(self.pieces_ok)).decode("ascii"),
            "g": self.gens,
        }, separators=(",", ":")).encode("ascii")

    def commit_state_locked(self):
        _atomic_write(os.path.join(self.dir, "state.json"), self.state_bytes())

    # ------------------------------------------------------------- geometry
    def piece_span(self, p):
        """Return [(file_index, file_offset, length)] covering piece *p*."""
        meta = self.meta
        pl = meta.piece_length
        s = p * pl
        e = min(s + pl, meta.total_length)
        out = []
        i = bisect.bisect_right(self.file_starts, s) - 1
        if i < 0:
            i = 0
        files = meta.files
        while i < len(files):
            f = files[i]
            fs = max(s, f.offset)
            fe = min(e, f.offset + f.length)
            if fs < fe:
                out.append((f.index, fs - f.offset, fe - fs))
            if f.offset + f.length >= e:
                break
            i += 1
        return out

    def file_verified(self, idx):
        a, b = self.fr_first[idx], self.fr_last[idx]
        if a > b:
            return True  # zero-length file: vacuously verified
        ok = self.pieces_ok
        for p in range(a, b + 1):
            if not ok[p]:
                return False
        return True

    def verified_count(self):
        return self.verified

    # --------------------------------------------------------------- hashing
    def _hash_span_locked(self, p):
        """Hash piece *p* from current generation files. None if unreadable."""
        h = hashlib.sha1()
        for fi, foff, ln in self.piece_span(p):
            if self.gens[fi] == 0:
                return None
            try:
                fd = os.open(self.data_path(fi), os.O_RDONLY)
            except OSError:
                return None
            try:
                off = foff
                rem = ln
                while rem > 0:
                    d = os.pread(fd, min(CHUNK, rem), off)
                    if not d:
                        return None
                    h.update(d)
                    off += len(d)
                    rem -= len(d)
            finally:
                os.close(fd)
        return h.digest()

    # --------------------------------------------------------------- upload
    def commit_upload(self, idx, tmp_path):
        """Replace declared file *idx* with the fully received *tmp_path*.

        Recomputes every overlapping piece. Returns a result dict.
        Caller has streamed exactly the declared length into tmp_path.
        """
        meta = self.meta
        f = meta.files[idx]
        pl = meta.piece_length
        a, b = self.fr_first[idx], self.fr_last[idx]

        # Pieces fully inside the file's global range are hashed from the
        # tmp file (its bytes are exclusively ours) before taking the lock.
        inside_ok = {}
        if a <= b:
            fo, fl = f.offset, f.length
            p0 = (fo + pl - 1) // pl
            p1 = (fo + fl) // pl - 1
            if p0 <= p1:
                with open(tmp_path, "rb") as tf:
                    tf.seek(p0 * pl - fo)
                    for p in range(p0, p1 + 1):
                        h = hashlib.sha1()
                        rem = pl
                        while rem > 0:
                            d = tf.read(min(CHUNK, rem))
                            if not d:
                                break
                            h.update(d)
                            rem -= len(d)
                        inside_ok[p] = (rem == 0 and
                                        h.digest() == meta.piece_hash(p))

        with self.lock:
            old_gen = self.gens[idx]
            new_gen = old_gen + 1
            final = self.data_path(idx, new_gen)
            os.rename(tmp_path, final)
            _fsync_dir(self.data_dir())
            self.gens[idx] = new_gen
            # Boundary pieces (at most two) may span neighbour files; hash
            # them from the now-current on-disk state for consistency with
            # any repairs committed while we were streaming.
            for p in (a, b):
                if a <= p <= b and p not in inside_ok:
                    dig = self._hash_span_locked(p)
                    inside_ok[p] = (dig is not None and
                                    dig == meta.piece_hash(p))
            for p, ok in inside_ok.items():
                self.pieces_ok[p] = 1 if ok else 0
            self.commit_state_locked()
            self._publish_locked()
            if old_gen:
                try:
                    os.unlink(self.data_path(idx, old_gen))
                except OSError:
                    pass
            file_ok = self.file_verified(idx)

        return {
            "path": f.path_str,
            "length": f.length,
            "uploaded": True,
            "file_verified": file_ok,
            "pieces": [
                {"index": p, "verified": bool(inside_ok.get(p, False)),
                 "sha1": meta.piece_hash(p).hex()}
                for p in range(a, b + 1)
            ] if a <= b else [],
        }

    # --------------------------------------------------------------- repair
    def commit_repair(self, p, tmp_path):
        """Splice the hash-verified piece *p* (in tmp_path) into its files.

        Only the file slices spanned by the piece are modified. Caller must
        have verified the piece length and SHA-1 already.
        """
        meta = self.meta
        with self.lock:
            if self.pieces_ok[p]:
                # already verified: correct bytes are immutable, nothing to do
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
                return False
            created = False
            with open(tmp_path, "rb") as tf:
                poff = 0
                for fi, foff, ln in self.piece_span(p):
                    if self.gens[fi] == 0:
                        self.gens[fi] = 1
                        path = self.data_path(fi, 1)
                        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                                     0o644)
                        os.ftruncate(fd, meta.files[fi].length)  # sparse
                        created = True
                    else:
                        path = self.data_path(fi)
                        fd = os.open(path, os.O_WRONLY)
                    try:
                        rem = ln
                        toff = poff
                        woff = foff
                        while rem > 0:
                            d = os.pread(tf.fileno(), min(CHUNK, rem), toff)
                            if not d:
                                raise IOError("short read on repair buffer")
                            os.pwrite(fd, d, woff)
                            toff += len(d)
                            woff += len(d)
                            rem -= len(d)
                        os.fsync(fd)
                    finally:
                        os.close(fd)
                    poff += ln
            if created:
                _fsync_dir(self.data_dir())
            self.pieces_ok[p] = 1
            self.commit_state_locked()
            self._publish_locked()
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        return True

    # --------------------------------------------------------------- export
    def open_piece_locked(self, p):
        """Open fds for the current generation of piece *p*.

        Returns [(fd, file_offset, length)]. Caller closes the fds and may
        stream without holding the lock: a rename swaps in a new inode while
        these fds keep the acknowledged bytes alive.
        """
        out = []
        try:
            for fi, foff, ln in self.piece_span(p):
                if self.gens[fi] == 0:
                    raise IOError("file %d has no data" % fi)
                fd = os.open(self.data_path(fi), os.O_RDONLY)
                out.append((fd, foff, ln))
        except (IOError, OSError):
            for fd, _, _ in out:
                os.close(fd)
            raise
        return out

    def open_file_locked(self, idx):
        """Open the current generation of file *idx*; None if zero-length."""
        if self.gens[idx] == 0:
            if self.meta.files[idx].length == 0:
                return None
            raise IOError("file %d has no data" % idx)
        return os.open(self.data_path(idx), os.O_RDONLY)


class Store:
    """The whole volume: every registered torrent."""

    def __init__(self, data_dir):
        self.dir = data_dir
        self.tdir = os.path.join(data_dir, "torrents")
        os.makedirs(self.tdir, exist_ok=True)
        self.lock = threading.Lock()
        self.torrents = {}  # info_hash_hex -> TorrentStore
        self._raw_fp = {}   # sha1(raw torrent bytes) -> TorrentStore
        self._load_all()
        malloc_trim()

    # -------------------------------------------------------------- startup
    def _load_all(self):
        for name in sorted(os.listdir(self.tdir)):
            path = os.path.join(self.tdir, name)
            if name.startswith(".tmp-") or name.endswith(".tmp"):
                _remove_tmp_entry(path)
                continue
            if not os.path.isdir(path):
                continue
            try:
                self._load_one(name, path)
            except Exception as e:  # keep the daemon resident on corruption
                log("WARNING: not loading %s: %s" % (name, e))

    def _load_meta(self, path, name):
        """Load meta from meta.json cache; fall back to parsing torrent."""
        mcache = os.path.join(path, "meta.json")
        if os.path.isfile(mcache):
            try:
                with open(mcache, "rb") as f:
                    meta = meta_from_cache(f.read())
                if meta.info_hash_hex == name:
                    return meta
                log("WARNING: meta cache hash mismatch for %s; reparsing"
                    % name)
            except Exception as e:
                log("WARNING: meta cache unusable for %s: %s; reparsing"
                    % (name, e))
        tfile = os.path.join(path, "torrent")
        with open(tfile, "rb") as f:
            raw = f.read()
        meta = parse_torrent(raw)
        if meta.info_hash_hex != name:
            raise ValueError("directory name does not match info_hash")
        return meta

    def _load_one(self, name, path):
        tfile = os.path.join(path, "torrent")
        sfile = os.path.join(path, "state.json")
        if not (os.path.isfile(tfile) and os.path.isfile(sfile)):
            # registration was never acknowledged -> drop it
            shutil.rmtree(path, ignore_errors=True)
            return
        meta = self._load_meta(path, name)
        with open(sfile, "rb") as f:
            st = json.loads(f.read().decode("ascii"))
        if st.get("v") == 2:
            pieces_ok = bytearray(base64.b64decode(st["p"]))
            gens = [int(g) for g in st.get("g", [])]
            if len(pieces_ok) != meta.num_pieces or len(gens) != len(meta.files):
                raise ValueError("state v2 geometry does not match torrent")
        else:
            pieces_ok = bytearray(base64.b64decode(st["pieces_ok"]))
            gens = [int(rec.get("gen") or 0) for rec in st["files"]]
        if len(pieces_ok) != meta.num_pieces:
            raise ValueError("state piece count does not match torrent")
        if len(gens) != len(meta.files):
            raise ValueError("state file count does not match torrent")
        store = TorrentStore(path, meta, pieces_ok, gens)

        # remove any atomic-write temp files left in the torrent directory
        for fn in os.listdir(path):
            if fn.startswith(".tmp-"):
                _remove_tmp_entry(os.path.join(path, fn))

        # wipe half-written upload/repair buffers
        shutil.rmtree(store.tmp_dir(), ignore_errors=True)
        os.makedirs(store.tmp_dir(), exist_ok=True)
        os.makedirs(store.data_dir(), exist_ok=True)

        # keep exactly the generations acknowledged by state.json
        keep = set()
        for i, g in enumerate(gens):
            if g:
                keep.add("%d.%d" % (i, g))
        for fn in os.listdir(store.data_dir()):
            if fn not in keep:
                os.unlink(os.path.join(store.data_dir(), fn))

        # if acknowledged data vanished from disk, drop the dangling state
        changed = False
        for i, g in enumerate(gens):
            if g and not os.path.exists(store.data_path(i, g)):
                gens[i] = 0
                a, b = store.fr_first[i], store.fr_last[i]
                for p in range(a, b + 1):
                    store.pieces_ok[p] = 0
                changed = True
        if changed:
            store.commit_state_locked()
            store._publish_locked()

        self.torrents[name] = store
        log("loaded torrent %s (%d pieces, %d verified)"
            % (name, meta.num_pieces, store.verified))

    # ----------------------------------------------------------- operations
    def register(self, raw):
        """Register a .torrent. Returns (meta, created). Idempotent."""
        fp = hashlib.sha1(raw).digest()
        with self.lock:
            cached = self._raw_fp.get(fp)
            if cached is not None and cached.meta.info_hash_hex \
                    in self.torrents:
                return cached.meta, False

        # Validate before any disk write (raises TorrentError -> 400).
        meta = parse_torrent(raw)
        ih = meta.info_hash_hex

        with self.lock:
            existing = self.torrents.get(ih)
            if existing is not None:
                self._raw_fp[fp] = existing
                return existing.meta, False

        tdir = os.path.join(self.tdir, ih)
        staging = os.path.join(self.tdir, ".tmp-" + uuid.uuid4().hex)
        try:
            os.makedirs(os.path.join(staging, "data"))
            os.makedirs(os.path.join(staging, "tmp"))
            _atomic_write(os.path.join(staging, "torrent"), raw)
            _atomic_write(os.path.join(staging, "meta.json"),
                          meta_cache_bytes(meta))
            store = TorrentStore(
                staging, meta, bytearray(meta.num_pieces),
                [0] * len(meta.files))
            _atomic_write(os.path.join(staging, "state.json"),
                          store.state_bytes())

            with self.lock:
                # re-check under the lock: a concurrent registration may
                # have committed the same info_hash while we staged.
                existing = self.torrents.get(ih)
                if existing is not None:
                    shutil.rmtree(staging, ignore_errors=True)
                    self._raw_fp[fp] = existing
                    return existing.meta, False
                if os.path.exists(tdir):
                    # was skipped as corrupt at startup; replace it
                    shutil.rmtree(tdir, ignore_errors=True)
                os.rename(staging, tdir)
                _fsync_dir(self.tdir)
                store.dir = tdir
                self.torrents[ih] = store
                self._raw_fp[fp] = store
        except BaseException:
            shutil.rmtree(staging, ignore_errors=True)
            raise
        log("registered torrent %s (%s, %d bytes, %d pieces)"
            % (ih, meta.name, meta.total_length, meta.num_pieces))
        # Return parser/JSON churn pages to the OS so registering several
        # large torrents does not leave the process RSS at the spike.
        malloc_trim()
        return meta, True

    def get(self, info_hash_hex):
        return self.torrents.get(info_hash_hex)

    def list(self):
        with self.lock:
            ihs = sorted(self.torrents)
        out = []
        for ih in ihs:
            st = self.torrents[ih]
            verified = st.verified
            out.append({
                "info_hash": ih,
                "name": st.meta.name,
                "total_length": st.meta.total_length,
                "num_pieces": st.meta.num_pieces,
                "verified_pieces": verified,
                "complete": verified == st.meta.num_pieces,
            })
        return out

    def volume_stats(self):
        with self.lock:
            stores = list(self.torrents.values())
        allocated = 0
        apparent = 0
        for root, dirs, files in os.walk(self.dir):
            for name in dirs:
                try:
                    allocated += os.lstat(os.path.join(root, name)).st_blocks * 512
                except OSError:
                    pass
            for name in files:
                try:
                    s = os.lstat(os.path.join(root, name))
                except OSError:
                    continue
                allocated += s.st_blocks * 512
                apparent += s.st_size
        total = sum(st.meta.total_length for st in stores)
        budget = int(total * 1.2) + 4 * 1024 * 1024
        return {
            "allocated_bytes": allocated,
            "apparent_bytes": apparent,
            "total_length": total,
            "budget_bytes": budget,
            "within_budget": allocated <= budget,
            "torrents": len(stores),
        }
