"""BEP-3 torrent (metainfo) validation on top of the strict bencode parser.

Produces a TorrentMeta describing a single- or multi-file torrent, or raises
TorrentError with a human-readable reason and a byte offset into the
.torrent payload.
"""

import hashlib

from bencode import bparse, BDict, BList, BencodeError

MAX_PIECE_LENGTH = 1 << 30          # 1 GiB piece length upper bound
MAX_PATH_COMPONENTS = 64            # per file
MAX_PATH_BYTES = 4096               # joined path length sanity bound
MAX_COMPONENT_BYTES = 255


class TorrentError(Exception):
    def __init__(self, reason, offset):
        self.reason = reason
        self.offset = offset
        super().__init__("%s (at byte offset %d)" % (reason, offset))


def _err(reason, offset):
    raise TorrentError(reason, offset)


def _decode(bs):
    return bs.decode("utf-8", "surrogateescape")


def _check_component(comp, what, offset):
    if not isinstance(comp, bytes):
        _err("%s must be a byte string" % what, offset)
    if comp == b"":
        _err("illegal path: empty %s" % what, offset)
    if comp in (b".", b".."):
        _err("illegal path: %s %r is not allowed" % (what, comp.decode()), offset)
    if b"/" in comp:
        _err("illegal path: %s contains '/'" % what, offset)
    if b"\\" in comp:
        _err("illegal path: %s contains '\\'" % what, offset)
    if b"\x00" in comp:
        _err("illegal path: %s contains NUL" % what, offset)
    if len(comp) > MAX_COMPONENT_BYTES:
        _err("illegal path: %s longer than %d bytes"
             % (what, MAX_COMPONENT_BYTES), offset)


class FileMeta:
    __slots__ = ("index", "path", "path_str", "length", "offset")

    def __init__(self, index, path, length, offset):
        self.index = index
        self.path = path                    # tuple of str, incl. torrent root name
        self.path_str = "/".join(path)
        self.length = length
        self.offset = offset                # global offset inside the piece stream


class TorrentMeta:
    __slots__ = ("info_hash", "info_hash_hex", "name", "piece_length",
                 "pieces", "files", "total_length", "num_pieces", "single")

    def piece_hash(self, index):
        return self.pieces[index * 20:(index + 1) * 20]

    def piece_size(self, index):
        last = self.total_length - index * self.piece_length
        return min(self.piece_length, last)

    def summary(self):
        return {
            "info_hash": self.info_hash_hex,
            "name": self.name,
            "piece_length": self.piece_length,
            "num_pieces": self.num_pieces,
            "total_length": self.total_length,
            "single_file": self.single,
            "files": [
                {"index": f.index, "path": f.path_str,
                 "length": f.length, "offset": f.offset}
                for f in self.files
            ],
        }


def parse_torrent(data):
    """Validate *data* as a .torrent file. Returns TorrentMeta.

    Raises TorrentError(reason, offset) on any violation.
    """
    try:
        root = bparse(data)
    except BencodeError as e:
        raise TorrentError(e.reason, e.offset)

    if not isinstance(root, BDict):
        _err("bad header: a torrent file must be a bencoded dictionary "
             "starting with 'd'", 0)
    info = root.get(b"info")
    if info is None:
        _err("missing required 'info' dictionary", 0)
    if not isinstance(info, BDict):
        _err("'info' must be a dictionary", root.value_offsets[b"info"])

    def ioff(key):
        return info.value_offsets.get(key, info.offset)

    # --- name -------------------------------------------------------------
    name_b = info.get(b"name")
    if name_b is None:
        _err("missing required 'name' in info dictionary", info.offset)
    _check_component(name_b, "name", ioff(b"name"))
    name = _decode(name_b)

    # --- piece length -----------------------------------------------------
    pl = info.get(b"piece length")
    if pl is None:
        _err("missing required 'piece length' in info dictionary", info.offset)
    if not isinstance(pl, int):
        _err("'piece length' must be an integer", ioff(b"piece length"))
    if pl <= 0:
        _err("'piece length' must be positive", ioff(b"piece length"))
    if pl > MAX_PIECE_LENGTH:
        _err("'piece length' %d exceeds maximum %d"
             % (pl, MAX_PIECE_LENGTH), ioff(b"piece length"))

    # --- pieces -----------------------------------------------------------
    pieces_b = info.get(b"pieces")
    if pieces_b is None:
        _err("missing required 'pieces' in info dictionary", info.offset)
    if not isinstance(pieces_b, bytes):
        _err("'pieces' must be a byte string", ioff(b"pieces"))
    if len(pieces_b) % 20 != 0:
        _err("'pieces' length %d is not a multiple of 20 (SHA-1 size)"
             % len(pieces_b), ioff(b"pieces"))

    # --- files ------------------------------------------------------------
    has_length = b"length" in info
    has_files = b"files" in info
    if has_length and has_files:
        _err("conflicting info: both 'length' (single-file) and 'files' "
             "(multi-file) present", ioff(b"files"))
    if not has_length and not has_files:
        _err("missing file layout: need either 'length' (single-file) or "
             "'files' (multi-file) in info dictionary", info.offset)

    files = []
    single = has_length
    if single:
        length = info[b"length"]
        if not isinstance(length, int) or length < 0:
            _err("'length' must be a non-negative integer", ioff(b"length"))
        files.append(FileMeta(0, (name,), length, 0))
    else:
        flist = info[b"files"]
        if not isinstance(flist, BList):
            _err("'files' must be a list", ioff(b"files"))
        if not flist:
            _err("'files' must be a non-empty list", ioff(b"files"))
        off = 0
        for i, fe in enumerate(flist):
            feoff = flist.elem_offsets[i]
            if not isinstance(fe, BDict):
                _err("file entry #%d must be a dictionary" % i, feoff)
            flen = fe.get(b"length")
            if not isinstance(flen, int) or flen < 0:
                _err("file entry #%d: 'length' must be a non-negative integer"
                     % i, fe.value_offsets.get(b"length", feoff))
            fpath = fe.get(b"path")
            if not isinstance(fpath, BList) or not fpath:
                _err("file entry #%d: 'path' must be a non-empty list" % i,
                     fe.value_offsets.get(b"path", feoff))
            if len(fpath) > MAX_PATH_COMPONENTS:
                _err("file entry #%d: path deeper than %d components"
                     % (i, MAX_PATH_COMPONENTS),
                     fe.value_offsets.get(b"path", feoff))
            comps = []
            for j, cb in enumerate(fpath):
                _check_component(cb, "path component of file entry #%d" % i,
                                 fpath.elem_offsets[j])
                comps.append(_decode(cb))
            full = (name,) + tuple(comps)
            plen = sum(len(c.encode("utf-8", "surrogateescape")) + 1
                       for c in full)
            if plen > MAX_PATH_BYTES:
                _err("file entry #%d: joined path longer than %d bytes"
                     % (i, MAX_PATH_BYTES), feoff)
            files.append(FileMeta(i, full, flen, off))
            off += flen

    # --- path conflicts ---------------------------------------------------
    file_set = set()
    for f in files:
        if f.path in file_set:
            _err("conflicting paths: duplicate file path '%s'" % f.path_str,
                 ioff(b"files") if not single else ioff(b"length"))
        file_set.add(f.path)
    for f in files:
        for k in range(1, len(f.path)):
            if f.path[:k] in file_set:
                _err("conflicting paths: '%s' is used as both file and "
                     "directory" % "/".join(f.path[:k]),
                     ioff(b"files") if not single else ioff(b"length"))

    # --- pieces vs total length -------------------------------------------
    total = sum(f.length for f in files)
    num_pieces = (total + pl - 1) // pl if total > 0 else 0
    want = 20 * num_pieces
    if len(pieces_b) != want:
        _err("pieces mismatch: total length %d with piece length %d needs "
             "%d piece hash(es) (%d bytes), but 'pieces' has %d bytes "
             "(%d hash(es))" % (total, pl, num_pieces, want,
                                len(pieces_b), len(pieces_b) // 20),
             ioff(b"pieces"))

    meta = TorrentMeta()
    meta.info_hash = hashlib.sha1(data[info.offset:info.end]).digest()
    meta.info_hash_hex = meta.info_hash.hex()
    meta.name = name
    meta.piece_length = pl
    meta.pieces = pieces_b
    meta.files = files
    meta.total_length = total
    meta.num_pieces = num_pieces
    meta.single = single
    return meta
