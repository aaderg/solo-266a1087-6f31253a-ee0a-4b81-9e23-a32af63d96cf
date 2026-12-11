"""HTTP API for the persistent seeding / cross-file piece-repair service.

Endpoints (all JSON unless noted):

  POST /torrents                       register a .torrent body
  GET  /torrents                       list registered torrents
  GET  /torrents/<ih>                  alias of .../status
  GET  /torrents/<ih>/status           per-piece and per-file state (streamed)
  GET  /torrents/<ih>/torrent          canonical .torrent, same info_hash
  PUT  /torrents/<ih>/files/<path...>  upload an equal-length file (may
                                       contain bad blocks; overlapping
                                       pieces are recomputed)
  GET  /torrents/<ih>/files/<path...>  stream a fully verified file
  PUT  /torrents/<ih>/pieces/<n>       repair 0-based piece <n> (length and
                                       SHA-1 verified; only spanned file
                                       slices are modified)
  GET  /torrents/<ih>/pieces/<n>       stream a verified piece
  GET  /volume                         volume byte accounting
  GET  /health                         liveness
"""

import hashlib
import json
import os
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit, unquote, parse_qs

from storage import CHUNK, Store, log
from torrentmeta import TorrentError

MAX_TORRENT_BYTES = 32 * 1024 * 1024  # 32 MiB metainfo cap


class HttpError(Exception):
    def __init__(self, code, reason, close=False, **extra):
        self.code = code
        self.close = close
        self.payload = {"error": reason}
        self.payload.update(extra)
        super().__init__(reason)


def _json_bytes(obj):
    # ensure_ascii keeps the response pure ASCII even when metainfo names
    # contain bytes that decoded via surrogateescape (invalid UTF-8): the
    # JSON stays valid and no response encoding error can turn a registered
    # torrent or a 400 reason into a 500.
    return json.dumps(obj, ensure_ascii=True,
                      separators=(",", ":")).encode("ascii")


def _json_compact(obj):
    return _json_bytes(obj)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "Seedbox/1.0"
    timeout = None

    # ------------------------------------------------------------ plumbing
    def log_message(self, fmt, *args):
        log("%s %s" % (self.address_string(), fmt % args))

    @property
    def store(self):
        return self.server.store

    def _send_json(self, code, obj, close=False):
        body = _json_bytes(obj)
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            if close:
                self.send_header("Connection", "close")
                self.close_connection = True
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _error(self, code, reason, close=False, **extra):
        payload = {"error": reason}
        payload.update(extra)
        self._send_json(code, payload, close=close)

    # ------------------------------------------------------------ dispatch
    def do_GET(self):
        self._dispatch("GET")

    def do_PUT(self):
        self._dispatch("PUT")

    def do_POST(self):
        self._dispatch("POST")

    def do_DELETE(self):
        self._dispatch("DELETE")

    def _dispatch(self, method):
        try:
            self._route(method)
        except TorrentError as e:
            self._error(400, e.reason, offset=e.offset)
        except HttpError as e:
            self._send_json(e.code, e.payload, close=e.close)
        except (BrokenPipeError, ConnectionResetError):
            pass  # client went away mid-stream; stay resident
        except Exception:
            log("unhandled error:\n" + traceback.format_exc())
            try:
                self._error(500, "internal error", close=True)
            except Exception:
                pass

    def _route(self, method):
        parts = urlsplit(self.path)
        segs = [unquote(s) for s in parts.path.split("/") if s != ""]
        query = parse_qs(parts.query)

        if segs == ["health"] and method == "GET":
            return self._send_json(200, {"ok": True})
        if segs == ["volume"] and method == "GET":
            return self._send_json(200, self.store.volume_stats())
        if segs == [] and method == "GET":
            return self._send_json(200, {
                "service": "seedbox", "api": 1,
                "endpoints": ["/torrents", "/volume", "/health"]})
        if segs == ["torrents"]:
            if method == "POST":
                return self._post_torrent()
            if method == "GET":
                return self._send_json(200, {"torrents": self.store.list()})
            raise HttpError(405, "method not allowed")

        if len(segs) >= 2 and segs[0] == "torrents":
            ih = segs[1].lower()
            st = self.store.get(ih)
            if st is None:
                raise HttpError(404, "unknown info_hash '%s'" % ih)
            rest = segs[2:]
            if not rest and method == "GET":
                return self._status(st, query)
            if rest == ["status"] and method == "GET":
                return self._status(st, query)
            if rest == ["torrent"] and method == "GET":
                return self._get_torrent(st)
            if len(rest) == 2 and rest[0] == "pieces":
                try:
                    n = int(rest[1])
                except ValueError:
                    raise HttpError(404, "bad piece index '%s'" % rest[1])
                if not (0 <= n < st.meta.num_pieces):
                    raise HttpError(404, "piece index %d out of range [0,%d)"
                                    % (n, st.meta.num_pieces))
                if method == "GET":
                    return self._get_piece(st, n)
                if method == "PUT":
                    return self._put_piece(st, n)
                raise HttpError(405, "method not allowed")
            if len(rest) >= 2 and rest[0] == "files":
                want = tuple(rest[1:])
                want_str = "/".join(want)
                fi = None
                path_index = getattr(st.meta, "path_index", None)
                if path_index is not None:
                    fi = path_index.get(want_str)
                if fi is None:
                    # linear fallback for meta objects without an index
                    for f in st.meta.files:
                        if f.path_str == want_str or f.path == want:
                            fi = f.index
                            break
                if fi is None:
                    raise HttpError(404, "unknown file path '%s'"
                                    % want_str)
                if method == "GET":
                    return self._get_file(st, fi)
                if method == "PUT":
                    return self._put_file(st, fi)
                raise HttpError(405, "method not allowed")
            raise HttpError(404, "not found")

        raise HttpError(404, "not found")

    # ------------------------------------------------------------- helpers
    def _content_length(self):
        te = self.headers.get("Transfer-Encoding")
        if te and te.strip().lower() not in ("identity",):
            raise HttpError(400, "Transfer-Encoding '%s' not supported; "
                            "use Content-Length" % te, close=True)
        cl = self.headers.get("Content-Length")
        if cl is None:
            raise HttpError(411, "Content-Length required", close=True)
        try:
            v = int(cl)
        except ValueError:
            raise HttpError(400, "invalid Content-Length", close=True)
        if v < 0:
            raise HttpError(400, "invalid Content-Length", close=True)
        return v

    def _read_exact(self, n):
        buf = bytearray()
        while len(buf) < n:
            chunk = self.rfile.read(n - len(buf))
            if not chunk:
                break
            buf += chunk
        return bytes(buf)

    def _stream_body_to_tmp(self, st, prefix, expected, hasher=None):
        """Stream exactly *expected* body bytes into a tmp file.

        Returns (tmp_path, got). Constant memory regardless of *expected*.
        """
        tmp = st.new_tmp(prefix)
        got = 0
        try:
            with open(tmp, "wb") as f:
                while got < expected:
                    chunk = self.rfile.read(min(CHUNK, expected - got))
                    if not chunk:
                        break
                    f.write(chunk)
                    if hasher is not None:
                        hasher.update(chunk)
                    got += len(chunk)
                if got == expected:
                    f.flush()
                    os.fsync(f.fileno())
        except Exception:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        return tmp, got

    # ------------------------------------------------------------- torrents
    def _post_torrent(self):
        cl = self._content_length()
        if cl == 0:
            raise HttpError(400, "empty body: expected a .torrent payload",
                            offset=0)
        if cl > MAX_TORRENT_BYTES:
            raise HttpError(413, "torrent too large: %d bytes (max %d)"
                            % (cl, MAX_TORRENT_BYTES), close=True)
        raw = self.rfile.read(cl)
        if len(raw) < cl:
            raise HttpError(400, "request body truncated: got %d of %d bytes"
                            % (len(raw), cl), close=True)
        meta, created = self.store.register(raw)  # TorrentError -> 400+offset
        body = meta.summary()
        body["created"] = created
        body["reimported"] = not created
        return self._send_json(201 if created else 200, body)

    def _get_torrent(self, st):
        path = os.path.join(st.dir, "torrent")
        size = os.path.getsize(path)
        self.send_response(200)
        self.send_header("Content-Type", "application/x-bittorrent")
        self.send_header("Content-Length", str(size))
        self.send_header("Content-Disposition",
                         'attachment; filename="%s.torrent"' % st.meta.info_hash_hex)
        self.end_headers()
        with open(path, "rb") as f:
            while True:
                d = f.read(CHUNK)
                if not d:
                    break
                self.wfile.write(d)

    # --------------------------------------------------------------- status
    def _status(self, st, query):
        meta = st.meta
        # Immutable snapshot published by commits: no lock taken here, so a
        # write storm can never stall status queries.
        ok, gens, verified = st.snap
        want_pieces = query.get("pieces", ["1"])[0] != "0"

        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()

        buf = bytearray()
        FLUSH_AT = 1 << 16  # batch JSON fragments into ~64 KiB chunks

        def flush_buf():
            if buf:
                b = bytes(buf)
                self.wfile.write(b"%x\r\n" % len(b) + b + b"\r\n")
                buf.clear()

        def emit(frag):
            buf.extend(frag)
            if len(buf) >= FLUSH_AT:
                flush_buf()

        head = {
            "info_hash": meta.info_hash_hex,
            "name": meta.name,
            "piece_length": meta.piece_length,
            "num_pieces": meta.num_pieces,
            "total_length": meta.total_length,
            "verified_pieces": verified,
            "complete": verified == meta.num_pieces,
        }
        emit(_json_compact(head)[:-1])  # strip trailing '}', keep object open
        emit(b',"files":[')
        # Manual fragment formatting avoids allocating a dict + running the
        # JSON encoder per file/piece (60k objects per full status).
        for i, f in enumerate(meta.files):
            gen = gens[i]
            a, b = st.fr_first[i], st.fr_last[i]
            if a > b:
                file_ok = True
            else:
                file_ok = True
                for p in range(a, b + 1):
                    if not ok[p]:
                        file_ok = False
                        break
            path_json = json.dumps(f.path_str, ensure_ascii=True)
            gen_json = str(gen) if gen else "null"
            frag = (
                '{"index":%d,"path":%s,"length":%d,"offset":%d,'
                '"uploaded":%s,"generation":%s,"verified":%s,'
                '"first_piece":%d,"last_piece":%d}'
                % (f.index, path_json, f.length, f.offset,
                   "true" if gen else "false", gen_json,
                   "true" if file_ok else "false", a, b)
            ).encode("ascii")
            emit((b"," if i else b"") + frag)
        emit(b']')
        if want_pieces:
            emit(b',"pieces":[')
            pl = meta.piece_length
            total = meta.total_length
            sha_hex = meta.pieces.hex()  # one C-level hex conversion
            for p in range(meta.num_pieces):
                poff = p * pl
                psize = pl if poff + pl <= total else total - poff
                frag = (
                    '{"index":%d,"offset":%d,"length":%d,"sha1":"%s",'
                    '"verified":%s}'
                    % (p, poff, psize,
                       sha_hex[p * 40:(p + 1) * 40],
                       "true" if ok[p] else "false")
                ).encode("ascii")
                emit((b"," if p else b"") + frag)
            emit(b']')
        emit(b'}')
        flush_buf()
        self.wfile.write(b"0\r\n\r\n")

    # ---------------------------------------------------------------- files
    def _put_file(self, st, fi):
        f = st.meta.files[fi]
        cl = self._content_length()
        if cl != f.length:
            raise HttpError(
                400, "length mismatch: declared file length is %d bytes but "
                "Content-Length is %d" % (f.length, cl),
                expected=f.length, got=cl, close=True)
        tmp, got = self._stream_body_to_tmp(st, "upload", cl)
        if got != cl:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise HttpError(400, "request body truncated: got %d of %d bytes"
                            % (got, cl), expected=cl, got=got, close=True)
        result = st.commit_upload(fi, tmp)
        return self._send_json(200, result)

    def _get_file(self, st, fi):
        f = st.meta.files[fi]
        with st.lock:
            if not st.file_verified(fi):
                a, b = st.fr_first[fi], st.fr_last[fi]
                bad = [p for p in range(a, b + 1) if not st.pieces_ok[p]]
                raise HttpError(409, "file is not fully verified",
                                unverified_pieces=bad)
            try:
                fd = st.open_file_locked(fi)
            except (IOError, OSError):
                raise HttpError(409, "file data unavailable")
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(f.length))
        self.send_header("Content-Disposition",
                         'attachment; filename="%s"'
                         % f.name.encode("ascii", "replace").decode())
        self.end_headers()
        if fd is None:
            return  # zero-length file
        try:
            off = 0
            rem = f.length
            while rem > 0:
                d = os.pread(fd, min(CHUNK, rem), off)
                if not d:
                    break
                self.wfile.write(d)
                off += len(d)
                rem -= len(d)
        finally:
            os.close(fd)

    # ---------------------------------------------------------------- pieces
    def _put_piece(self, st, n):
        meta = st.meta
        expected = meta.piece_size(n)
        cl = self._content_length()
        if cl != expected:
            raise HttpError(
                400, "length mismatch: piece %d is %d bytes but "
                "Content-Length is %d" % (n, expected, cl),
                expected=expected, got=cl, close=True)
        h = hashlib.sha1()
        tmp, got = self._stream_body_to_tmp(st, "piece", cl, hasher=h)
        if got != cl:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise HttpError(400, "request body truncated: got %d of %d bytes"
                            % (got, cl), expected=cl, got=got, close=True)
        want = meta.piece_hash(n)
        if h.digest() != want:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise HttpError(409, "sha1 mismatch for piece %d" % n,
                            expected=want.hex(), got=h.hexdigest())
        changed = st.commit_repair(n, tmp)
        return self._send_json(200, {
            "index": n, "length": expected, "sha1": want.hex(),
            "verified": True, "written": changed})

    def _get_piece(self, st, n):
        meta = st.meta
        with st.lock:
            if not st.pieces_ok[n]:
                raise HttpError(409, "piece %d is not verified" % n)
            try:
                fds = st.open_piece_locked(n)
            except (IOError, OSError):
                raise HttpError(409, "piece %d data unavailable" % n)
        size = meta.piece_size(n)
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(size))
        self.send_header("X-Piece-Index", str(n))
        self.send_header("X-Piece-Sha1", meta.piece_hash(n).hex())
        self.end_headers()
        try:
            for fd, foff, ln in fds:
                off = foff
                rem = ln
                while rem > 0:
                    d = os.pread(fd, min(CHUNK, rem), off)
                    if not d:
                        break
                    self.wfile.write(d)
                    off += len(d)
                    rem -= len(d)
        finally:
            for fd, _, _ in fds:
                os.close(fd)


class Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128

    def __init__(self, addr, store):
        self.store = store
        super().__init__(addr, Handler)


def make_server(host, port, store):
    return Server((host, port), store)
