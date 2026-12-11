"""Persistent, crash-safe storage for registered torrents.

On-disk layout under the data directory:

    <data>/torrents/<info_hash_hex>/
        torrent          raw (canonical) .torrent bytes, written tmp+rename
        state.json       committed state, written tmp+fsync+rename
        data/<i>.<gen>   payload of declared file <i>, generation <gen>
        tmp/             in-progress upload/repair buffers (wiped on boot)

Crash rules (only acknowledged changes survive restarts):
  * a file upload is streamed to tmp/, hashed, then committed under the
    torrent lock by rename to data/<i>.<gen+1>, fsync, state commit, and
    only then is the success response sent; a crash before the state commit
    leaves an orphan generation that startup cleanup deletes;
  * a piece repair is hash-checked first, then pwritten into the current
    generation files and committed to state; a crash mid-write leaves the
    piece marked unverified, which is consistent;
  * state.json is replaced atomically, so restarts always see either the
    old or the new committed state.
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

from torrentmeta import parse_torrent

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
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.rename(tmp, path)
    _fsync_dir(os.path.dirname(path))


class FileRec:
    __slots__ = ("gen", "uploaded")

    def __init__(self, gen=None, uploaded=False):
        self.gen = gen          # int generation of data/<i>.<gen>, or None
        self.uploaded = uploaded  # a full-length upload was committed


class TorrentStore:
    """State and disk operations for one registered torrent."""

    def __init__(self, tdir, meta, pieces_ok, frecs):
        self.dir = tdir
        self.meta = meta
        self.lock = threading.Lock()
        self.pieces_ok = pieces_ok      # bytearray of 0/1, len == num_pieces
        self.frecs = frecs              # list[FileRec], len == len(meta.files)
        pl = meta.piece_length
        self.franges = []               # per-file (first_piece, last_piece)
        for f in meta.files:
            if f.length == 0 or meta.num_pieces == 0:
                self.franges.append((0, -1))
            else:
                self.franges.append((f.offset // pl,
                                     (f.offset + f.length - 1) // pl))
        self.file_starts = [f.offset for f in meta.files]

    # ------------------------------------------------------------------ paths
    def data_dir(self):
        return os.path.join(self.dir, "data")

    def tmp_dir(self):
        return os.path.join(self.dir, "tmp")

    def data_path(self, idx, gen=None):
        g = self.frecs[idx].gen if gen is None else gen
        return os.path.join(self.data_dir(), "%d.%d" % (idx, g))

    def new_tmp(self, prefix):
        return os.path.join(self.tmp_dir(), "%s-%s" % (prefix, uuid.uuid4().hex))

    # ------------------------------------------------------------------ state
    def state_bytes(self):
        st = {
            "version": 1,
            "pieces_ok": base64.b64encode(bytes(self.pieces_ok)).decode("ascii"),
            "files": [{"gen": r.gen, "uploaded": r.uploaded}
                      for r in self.frecs],
        }
        return json.dumps(st, separators=(",", ":")).encode("ascii")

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
        a, b = self.franges[idx]
        if a > b:
            return True  # zero-length file: vacuously verified
        ok = self.pieces_ok
        for p in range(a, b + 1):
            if not ok[p]:
                return False
        return True

    def verified_count(self):
        return sum(1 for v in self.pieces_ok if v)

    # --------------------------------------------------------------- hashing
    def _hash_span_locked(self, p):
        """Hash piece *p* from current generation files. None if unreadable."""
        h = hashlib.sha1()
        for fi, foff, ln in self.piece_span(p):
            rec = self.frecs[fi]
            if rec.gen is None:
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
        Caller must have streamed exactly the declared length into tmp_path.
        """
        meta = self.meta
        f = meta.files[idx]
        pl = meta.piece_length
        a, b = self.franges[idx]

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
            old_gen = self.frecs[idx].gen
            new_gen = (old_gen or 0) + 1
            final = self.data_path(idx, new_gen)
            os.rename(tmp_path, final)
            _fsync_dir(self.data_dir())
            self.frecs[idx].gen = new_gen
            self.frecs[idx].uploaded = True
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
            if old_gen is not None:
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
                    rec = self.frecs[fi]
                    if rec.gen is None:
                        rec.gen = 1
                        path = self.data_path(fi)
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
                rec = self.frecs[fi]
                if rec.gen is None:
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
        rec = self.frecs[idx]
        if rec.gen is None:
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
        self._load_all()

    # -------------------------------------------------------------- startup
    def _load_all(self):
        for name in sorted(os.listdir(self.tdir)):
            path = os.path.join(self.tdir, name)
            if name.startswith(".tmp-") or name.endswith(".tmp"):
                shutil.rmtree(path, ignore_errors=True)
                continue
            if not os.path.isdir(path):
                continue
            try:
                self._load_one(name, path)
            except Exception as e:  # keep the daemon resident on corruption
                log("WARNING: not loading %s: %s" % (name, e))

    def _load_one(self, name, path):
        tfile = os.path.join(path, "torrent")
        sfile = os.path.join(path, "state.json")
        if not (os.path.isfile(tfile) and os.path.isfile(sfile)):
            # registration was never acknowledged -> drop it
            shutil.rmtree(path, ignore_errors=True)
            return
        with open(tfile, "rb") as f:
            raw = f.read()
        meta = parse_torrent(raw)
        if meta.info_hash_hex != name:
            raise ValueError("directory name does not match info_hash")
        with open(sfile, "rb") as f:
            st = json.loads(f.read().decode("ascii"))
        pieces_ok = bytearray(base64.b64decode(st["pieces_ok"]))
        if len(pieces_ok) != meta.num_pieces:
            raise ValueError("state piece count does not match torrent")
        frecs = [FileRec(rec.get("gen"), bool(rec.get("uploaded")))
                 for rec in st["files"]]
        if len(frecs) != len(meta.files):
            raise ValueError("state file count does not match torrent")
        store = TorrentStore(path, meta, pieces_ok, frecs)

        # wipe half-written upload/repair buffers
        shutil.rmtree(store.tmp_dir(), ignore_errors=True)
        os.makedirs(store.tmp_dir(), exist_ok=True)
        os.makedirs(store.data_dir(), exist_ok=True)

        # keep exactly the generations acknowledged by state.json
        keep = set()
        for i, r in enumerate(frecs):
            if r.gen is not None:
                keep.add("%d.%d" % (i, r.gen))
        for fn in os.listdir(store.data_dir()):
            if fn not in keep:
                os.unlink(os.path.join(store.data_dir(), fn))

        # if acknowledged data vanished from disk, drop the dangling state
        changed = False
        for i, r in enumerate(frecs):
            if r.gen is not None and not os.path.exists(store.data_path(i)):
                r.gen = None
                r.uploaded = False
                a, b = store.franges[i]
                for p in range(a, b + 1):
                    store.pieces_ok[p] = 0
                changed = True
        if changed:
            store.commit_state_locked()

        self.torrents[name] = store
        log("loaded torrent %s (%d pieces, %d verified)"
            % (name, meta.num_pieces, store.verified_count()))

    # ----------------------------------------------------------- operations
    def register(self, raw):
        """Register a .torrent. Returns (meta, created). Idempotent."""
        meta = parse_torrent(raw)  # raises TorrentError before any disk write
        ih = meta.info_hash_hex
        with self.lock:
            existing = self.torrents.get(ih)
            if existing is not None:
                return existing.meta, False
            tdir = os.path.join(self.tdir, ih)
            if os.path.exists(tdir):
                # was skipped as corrupt at startup; replace it
                shutil.rmtree(tdir, ignore_errors=True)
            staging = os.path.join(self.tdir, ".tmp-" + uuid.uuid4().hex)
            os.makedirs(os.path.join(staging, "data"))
            os.makedirs(os.path.join(staging, "tmp"))
            _atomic_write(os.path.join(staging, "torrent"), raw)
            store = TorrentStore(
                staging, meta, bytearray(meta.num_pieces),
                [FileRec() for _ in meta.files])
            _atomic_write(os.path.join(staging, "state.json"),
                          store.state_bytes())
            os.rename(staging, tdir)
            _fsync_dir(self.tdir)
            store.dir = tdir
            self.torrents[ih] = store
            log("registered torrent %s (%s, %d bytes, %d pieces)"
                % (ih, meta.name, meta.total_length, meta.num_pieces))
            return meta, True

    def get(self, info_hash_hex):
        return self.torrents.get(info_hash_hex)

    def list(self):
        out = []
        for ih in sorted(self.torrents):
            st = self.torrents[ih]
            with st.lock:
                out.append({
                    "info_hash": ih,
                    "name": st.meta.name,
                    "total_length": st.meta.total_length,
                    "num_pieces": st.meta.num_pieces,
                    "verified_pieces": st.verified_count(),
                    "complete": st.verified_count() == st.meta.num_pieces,
                })
        return out

    def volume_stats(self):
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
        total = sum(st.meta.total_length for st in self.torrents.values())
        budget = int(total * 1.2) + 4 * 1024 * 1024
        return {
            "allocated_bytes": allocated,
            "apparent_bytes": apparent,
            "total_length": total,
            "budget_bytes": budget,
            "within_budget": allocated <= budget,
            "torrents": len(self.torrents),
        }
