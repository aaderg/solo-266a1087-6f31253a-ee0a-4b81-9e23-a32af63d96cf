"""BEP-3 torrent (metainfo) validation — fused strict scanner/extractor.

One pass over the .torrent bytes does both strict canonical-bencode
validation (sorted/unique dict keys, canonical ints/string lengths,
truncation, trailing bytes, nesting depth ≤ 100) and BEP-3 extraction.
No generic syntax tree is built: dictionary loops dispatch on the known
metainfo keys and every unknown value is skipped by an allocation-free
strict walker.  The only per-file objects retained are the FileMeta
records the API needs, so parsing 30k-file torrents is fast and light.

Every rejection raises TorrentError(reason, offset) with the offset of
the offending token (end of input for truncation, the offending value
for semantic errors).
"""

import hashlib

MAX_PIECE_LENGTH = 1 << 30          # 1 GiB piece length upper bound
MAX_PATH_COMPONENTS = 64            # per file
MAX_PATH_BYTES = 4096               # joined path length sanity bound
MAX_COMPONENT_BYTES = 255
MAX_DEPTH = 100                     # bencode nesting limit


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
        _err("illegal path: %s %r is not allowed" % (what, comp.decode()),
             offset)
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
    """One declared file.

    *path_str* is the full torrent-relative path including the root name,
    with '/' separators (e.g. ``demo-pack/data/blob.bin``).  Keeping just
    the joined string (rather than a tuple of decoded components plus a
    second joined string) cuts retained memory substantially for torrents
    with tens of thousands of files.  The :attr:`path` property preserves
    the original tuple view for callers that want it.
    """

    __slots__ = ("index", "path_str", "length", "offset")

    def __init__(self, index, path_str, length, offset):
        self.index = index
        self.path_str = path_str
        self.length = length
        self.offset = offset                # global offset inside piece stream

    @property
    def path(self):
        return tuple(self.path_str.split("/"))

    @property
    def name(self):
        return self.path_str.rsplit("/", 1)[-1]


class TorrentMeta:
    __slots__ = ("info_hash", "info_hash_hex", "name", "piece_length",
                 "pieces", "files", "total_length", "num_pieces", "single",
                 "path_index")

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


class _FastFallback(Exception):
    """Internal: the tight fast path cannot handle this input; use the
    general strict parser (which produces the authoritative error)."""


class _Parser:
    """Cursor-based strict bencode scanner fused with torrent extraction."""

    __slots__ = ("d", "n", "pos")

    def __init__(self, data):
        self.d = data
        self.n = len(data)
        self.pos = 0

    # ------------------------------------------------------- primitives
    def read_int(self, p):
        """Parse i<digits>e at p. Returns (value, end)."""
        d, n = self.d, self.n
        j = d.find(b"e", p + 1)
        if j == -1:
            _err("unterminated integer (truncated input)", n)
        tok = d[p + 1:j]
        if not tok:
            _err("empty integer", p)
        if tok[:1] == b"-":
            digits = tok[1:]
            if not digits:
                _err("invalid integer '-'", p)
            if digits[:1] == b"0":
                _err("negative zero or leading zero in integer "
                     "(non-canonical)", p)
        else:
            digits = tok
            if len(digits) > 1 and digits[:1] == b"0":
                _err("leading zero in integer (non-canonical)", p)
        if not digits.isdigit():
            _err("invalid integer token", p)
        return int(tok), j + 1

    def read_str(self, p):
        """Parse <len>:<bytes> at p. Returns (bytes, start, end)."""
        d, n = self.d, self.n
        start = p
        k = p
        while k < n and 0x30 <= d[k] <= 0x39:
            k += 1
        if k >= n:
            _err("unterminated string length (truncated input)", n)
        if d[k] != 0x3A:  # ':'
            _err("expected ':' after string length", k)
        digits = d[p:k]
        if len(digits) > 1 and digits[:1] == b"0":
            _err("leading zero in string length (non-canonical)", start)
        length = int(digits)
        dstart = k + 1
        if dstart + length > n:
            _err("string data truncated: declared %d bytes but only %d "
                 "remain" % (length, n - dstart), n)
        return d[dstart:dstart + length], start, dstart + length

    def skip_value(self, depth):
        """Skip one complete bencode value at self.pos, validating strictly.

        *depth* is the number of containers already open around this value.
        Allocates nothing.
        """
        d, n = self.d, self.n
        p = self.pos
        if p >= n:
            _err("unexpected end of input (truncated)", n)
        c = d[p]
        if c == 0x69:  # 'i'
            _v, end = self.read_int(p)
            self.pos = end
            return
        if 0x30 <= c <= 0x39:  # byte string
            _v, _s, end = self.read_str(p)
            self.pos = end
            return
        if c == 0x6C:  # 'l'
            if depth + 1 > MAX_DEPTH:
                _err("nesting deeper than %d levels" % MAX_DEPTH, p)
            self.pos = p + 1
            while True:
                if self.pos >= n:
                    _err("unexpected end of input (truncated)", n)
                if d[self.pos] == 0x65:  # 'e'
                    self.pos += 1
                    return
                self.skip_value(depth + 1)
        if c == 0x64:  # 'd'
            if depth + 1 > MAX_DEPTH:
                _err("nesting deeper than %d levels" % MAX_DEPTH, p)
            self.pos = p + 1
            last_key = None
            while True:
                if self.pos >= n:
                    _err("unexpected end of input (truncated)", n)
                if d[self.pos] == 0x65:  # 'e'
                    self.pos += 1
                    return
                if not (0x30 <= d[self.pos] <= 0x39):
                    _err("dictionary key must be a byte string", self.pos)
                key, kstart, kend = self.read_str(self.pos)
                self.pos = kend
                if last_key is not None and key <= last_key:
                    if key == last_key:
                        _err("duplicate dictionary key", kstart)
                    _err("dictionary keys out of order (non-canonical "
                         "bencode)", kstart)
                last_key = key
                self.skip_value(depth + 1)
        if c == 0x65:  # stray 'e'
            if depth == 0:
                _err("unexpected 'e'", p)
            _err("invalid token byte 0x%02x" % c, p)
        if p == 0:
            _err("invalid token byte 0x%02x (a torrent must start with "
                 "'d')" % c, p)
        _err("invalid token byte 0x%02x" % c, p)

    # ------------------------------------------------------- torrent parse
    def parse(self):
        d, n = self.d, self.n
        if n == 0:
            _err("empty input: a torrent must start with 'd'", 0)
        if d[0] != 0x64:
            # Not a top-level dictionary: run the strict generic scan so
            # structural errors (depth/tokens/trailing) keep their offsets,
            # then report the header problem.
            self.skip_value(0)
            if self.pos < n:
                _err("trailing bytes after top-level value", self.pos)
            _err("bad header: a torrent file must be a bencoded dictionary "
                 "starting with 'd'", 0)

        # ---- top-level dictionary (container level 1) -------------------
        self.pos = 1  # consume root 'd'
        info_fields = None
        last_top = None
        while True:
            if self.pos >= n:
                _err("unexpected end of input (truncated)", n)
            c = d[self.pos]
            if c == 0x65:  # root 'e'
                self.pos += 1
                break
            if not (0x30 <= c <= 0x39):
                _err("dictionary key must be a byte string", self.pos)
            key, koff, kend = self.read_str(self.pos)
            self.pos = kend
            if last_top is not None and key <= last_top:
                if key == last_top:
                    _err("duplicate dictionary key", koff)
                _err("dictionary keys out of order (non-canonical "
                     "bencode)", koff)
            last_top = key
            if key == b"info":
                info_fields = self.parse_info()
            else:
                self.skip_value(1)  # root dict values sit at depth 1

        if self.pos < n:
            _err("trailing bytes after top-level value", self.pos)
        if info_fields is None:
            _err("missing required 'info' dictionary", 0)
        return _build_meta(self.d, info_fields)

    def parse_info(self):
        """Parse the info dictionary (container level 2)."""
        d, n = self.d, self.n
        vpos = self.pos
        if vpos >= n or d[vpos] != 0x64:
            _err("'info' must be a dictionary", vpos)
        info_off = vpos
        self.pos = vpos + 1
        fields = {
            "info_off": info_off, "info_end": -1,
            "name_b": None, "name_off": info_off,
            "pl": None, "pl_off": info_off,
            "pieces_b": None, "pieces_off": info_off,
            "length": None, "length_off": info_off,
            "file_recs": None, "files_off": info_off,
        }
        last_key = None
        while True:
            if self.pos >= n:
                _err("unexpected end of input (truncated)", n)
            c = d[self.pos]
            if c == 0x65:  # info 'e'
                fields["info_end"] = self.pos + 1
                self.pos += 1
                break
            if not (0x30 <= c <= 0x39):
                _err("dictionary key must be a byte string", self.pos)
            key, koff, kend = self.read_str(self.pos)
            self.pos = kend
            if last_key is not None and key <= last_key:
                if key == last_key:
                    _err("duplicate dictionary key", koff)
                _err("dictionary keys out of order (non-canonical "
                     "bencode)", koff)
            last_key = key
            vpos = self.pos

            if key == b"name":
                if vpos >= n or not (0x30 <= d[vpos] <= 0x39):
                    _check_component(None, "name", vpos)
                name_b, _s, end = self.read_str(vpos)
                _check_component(name_b, "name", vpos)
                fields["name_b"] = name_b
                fields["name_off"] = vpos
                self.pos = end
            elif key == b"piece length":
                if vpos >= n or d[vpos] != 0x69:
                    _err("'piece length' must be an integer", vpos)
                pl, end = self.read_int(vpos)
                fields["pl"] = pl
                fields["pl_off"] = vpos
                self.pos = end
            elif key == b"pieces":
                if vpos >= n or not (0x30 <= d[vpos] <= 0x39):
                    _err("'pieces' must be a byte string", vpos)
                pb, _s, end = self.read_str(vpos)
                fields["pieces_b"] = pb
                fields["pieces_off"] = vpos
                self.pos = end
            elif key == b"length":
                if vpos >= n or d[vpos] != 0x69:
                    _err("'length' must be a non-negative integer", vpos)
                lv, end = self.read_int(vpos)
                fields["length"] = lv
                fields["length_off"] = vpos
                self.pos = end
            elif key == b"files":
                fields["files_off"] = vpos
                fields["file_recs"] = self.parse_files(vpos)
            else:
                self.skip_value(2)  # info dict values sit at depth 2
        return fields

    def parse_files(self, vpos):
        """Parse the files list (container level 3) -> raw records."""
        d, n = self.d, self.n
        if vpos >= n or d[vpos] != 0x6C:
            _err("'files' must be a list", vpos)
        self.pos = vpos + 1
        recs = []
        i = 0
        while True:
            if self.pos >= n:
                _err("unexpected end of input (truncated)", n)
            if d[self.pos] == 0x65:  # files list 'e'
                self.pos += 1
                break
            feoff = self.pos
            if d[feoff] != 0x64:
                _err("file entry #%d must be a dictionary" % i, feoff)
            rec = self.parse_file_entry(i, feoff)
            recs.append(rec)
            i += 1
        if not recs:
            _err("'files' must be a non-empty list", vpos)
        return recs

    def parse_file_entry(self, i, feoff):
        """Parse one file entry dict (container level 4)."""
        d, n = self.d, self.n
        self.pos = feoff + 1
        flen = None
        flen_off = feoff
        comps = None
        comp_offsets = None
        path_off = feoff
        last_key = None
        while True:
            if self.pos >= n:
                _err("unexpected end of input (truncated)", n)
            c = d[self.pos]
            if c == 0x65:  # entry 'e'
                self.pos += 1
                break
            if not (0x30 <= c <= 0x39):
                _err("dictionary key must be a byte string", self.pos)
            key, koff, kend = self.read_str(self.pos)
            self.pos = kend
            if last_key is not None and key <= last_key:
                if key == last_key:
                    _err("duplicate dictionary key", koff)
                _err("dictionary keys out of order (non-canonical "
                     "bencode)", koff)
            last_key = key
            vpos = self.pos
            if key == b"length":
                if vpos >= n or d[vpos] != 0x69:
                    _err("file entry #%d: 'length' must be a non-negative "
                         "integer" % i, vpos)
                lv, end = self.read_int(vpos)
                flen, flen_off = lv, vpos
                self.pos = end
            elif key == b"path":
                path_off = vpos
                comps, comp_offsets = self.parse_path_list(i, vpos)
            else:
                self.skip_value(4)  # file entry values sit at depth 4
        if flen is None:
            _err("file entry #%d: 'length' must be a non-negative integer"
                 % i, feoff)
        if not isinstance(flen, int) or isinstance(flen, bool) or flen < 0:
            _err("file entry #%d: 'length' must be a non-negative integer"
                 % i, flen_off)
        if comps is None:
            _err("file entry #%d: 'path' must be a non-empty list" % i,
                 path_off)
        if len(comps) > MAX_PATH_COMPONENTS:
            _err("file entry #%d: path deeper than %d components"
                 % (i, MAX_PATH_COMPONENTS), path_off)
        return {"length": flen, "comps": comps, "comp_offsets": comp_offsets,
                "feoff": feoff, "path_off": path_off}

    def parse_path_list(self, i, vpos):
        """Parse the path list (container level 5) of byte-string comps."""
        d, n = self.d, self.n
        if vpos >= n or d[vpos] != 0x6C:
            _err("file entry #%d: 'path' must be a non-empty list" % i,
                 vpos)
        self.pos = vpos + 1
        comps = []
        offsets = []
        j = 0
        while True:
            if self.pos >= n:
                _err("unexpected end of input (truncated)", n)
            if d[self.pos] == 0x65:  # path list 'e'
                self.pos += 1
                break
            eoff = self.pos
            if not (0x30 <= d[eoff] <= 0x39):
                _check_component(None,
                                 "path component of file entry #%d" % i,
                                 eoff)
            cb, _s, end = self.read_str(eoff)
            what = "path component of file entry #%d" % i
            _check_component(cb, what, eoff)
            comps.append(cb)
            offsets.append(eoff)
            j += 1
            self.pos = end
        if not comps:
            _err("file entry #%d: 'path' must be a non-empty list" % i,
                 vpos)
        return comps, offsets

# ------------------------------------------------------- finalize
def _build_meta(data, f):
    """Run the shared BEP-3 semantic validation and build TorrentMeta."""
    info_off = f["info_off"]
    info_end = f["info_end"]
    name_b = f["name_b"]
    if name_b is None:
        _err("missing required 'name' in info dictionary", info_off)
    name = _decode(name_b)

    pl = f["pl"]
    if pl is None:
        _err("missing required 'piece length' in info dictionary",
             info_off)
    if isinstance(pl, bool) or not isinstance(pl, int):
        _err("'piece length' must be an integer", f["pl_off"])
    if pl <= 0:
        _err("'piece length' must be positive", f["pl_off"])
    if pl > MAX_PIECE_LENGTH:
        _err("'piece length' %d exceeds maximum %d"
             % (pl, MAX_PIECE_LENGTH), f["pl_off"])

    pieces_b = f["pieces_b"]
    if pieces_b is None:
        _err("missing required 'pieces' in info dictionary", info_off)
    if len(pieces_b) % 20 != 0:
        _err("'pieces' length %d is not a multiple of 20 (SHA-1 size)"
             % len(pieces_b), f["pieces_off"])

    has_length = f["length"] is not None
    file_recs = f["file_recs"]
    has_files = file_recs is not None
    if has_length and has_files:
        _err("conflicting info: both 'length' (single-file) and 'files' "
             "(multi-file) present", f["files_off"])
    if not has_length and not has_files:
        _err("missing file layout: need either 'length' (single-file) "
             "or 'files' (multi-file) in info dictionary", info_off)

    files = []
    single = has_length
    if single:
        length = f["length"]
        if isinstance(length, bool) or not isinstance(length, int) \
                or length < 0:
            _err("'length' must be a non-negative integer",
                 f["length_off"])
        # single-file torrent: the file path is just the torrent name
        files.append(FileMeta(0, name, length, 0))
    else:
        # Normalize each file's full torrent-relative path to joined raw
        # bytes (root name + '/' + entry path components).  The tight
        # extractor already joined components; the general parser keeps
        # the component list.
        raw_paths = []
        off = 0
        for i, rec in enumerate(file_recs):
            if "rel" in rec:
                rel_b = rec["rel"]
            else:
                rel_b = b"/".join(rec["comps"])
            full_b = name_b + b"/" + rel_b
            # joined-path sanity bound on raw UTF-8 bytes
            if len(full_b) > MAX_PATH_BYTES:
                _err("file entry #%d: joined path longer than %d bytes"
                     % (i, MAX_PATH_BYTES), rec["feoff"])
            raw_paths.append(full_b)
            path_str = _decode(full_b)
            files.append(FileMeta(i, path_str, rec["length"], off))
            off += rec["length"]
            # Release the raw record promptly: its bytes are now owned by
            # the decoded path_str / full_b, keeping parse-time RSS flat.
            file_recs[i] = None

        # --- path conflicts, memory-light: work on joined raw bytes ---
        conflict_off = f["files_off"]
        path_set = set(raw_paths)
        seen = set()
        for full_b in raw_paths:
            if full_b in seen:
                _err("conflicting paths: duplicate file path '%s'"
                     % _decode(full_b), conflict_off)
            seen.add(full_b)
        for full_b in raw_paths:
            # Every '/' boundary yields an ancestor path; if an ancestor is
            # itself a declared file, one path is used as both file and dir.
            slash = full_b.find(b"/")
            while slash != -1:
                ancestor = full_b[:slash]
                if ancestor in path_set and ancestor != full_b:
                    _err("conflicting paths: '%s' is used as both file and "
                         "directory" % _decode(ancestor), conflict_off)
                slash = full_b.find(b"/", slash + 1)

    # --- pieces vs total length ---
    total = sum(fl.length for fl in files)
    num_pieces = (total + pl - 1) // pl if total > 0 else 0
    want = 20 * num_pieces
    if len(pieces_b) != want:
        _err("pieces mismatch: total length %d with piece length %d "
             "needs %d piece hash(es) (%d bytes), but 'pieces' has %d "
             "bytes (%d hash(es))" % (total, pl, num_pieces, want,
                                       len(pieces_b),
                                       len(pieces_b) // 20),
             f["pieces_off"])

    meta = TorrentMeta()
    meta.info_hash = hashlib.sha1(data[info_off:info_end]).digest()
    meta.info_hash_hex = meta.info_hash.hex()
    meta.name = name
    meta.piece_length = pl
    meta.pieces = pieces_b
    meta.files = files
    meta.path_index = {fl.path_str: fl.index for fl in files}
    meta.total_length = total
    meta.num_pieces = num_pieces
    meta.single = single
    return meta


# ------------------------------------------------------- tight fast path
def _fast_read_str(d, n, p):
    """Inline string token. Returns (bytes, start, end); raises _FastFallback
    on any malformed length so the general parser can report the error."""
    start = p
    k = p
    while k < n and 48 <= d[k] <= 57:
        k += 1
    if k >= n or d[k] != 58:  # ':'
        raise _FastFallback
    digits = d[p:k]
    if len(digits) > 1 and digits[0] == 48:
        # canonical violation: let the strict parser produce the offset
        raise _FastFallback
    length = int(digits)
    ds = k + 1
    end = ds + length
    if end > n:
        raise _FastFallback
    return d[ds:end], start, end


def _fast_read_int(d, n, p):
    j = d.find(b"e", p + 1)
    if j == -1:
        raise _FastFallback
    tok = d[p + 1:j]
    if not tok:
        raise _FastFallback
    if tok[:1] == b"-":
        digits = tok[1:]
        if not digits or digits[:1] == b"0" or not digits.isdigit():
            raise _FastFallback
    else:
        digits = tok
        if (len(digits) > 1 and digits[:1] == b"0") or not digits.isdigit():
            raise _FastFallback
    return int(tok), j + 1


def _fast_skip_scalar(d, n, p):
    """Advance over a scalar bencode value (int/string). Containers bail."""
    c = d[p]
    if c == 105:  # 'i'
        _v, end = _fast_read_int(d, n, p)
        return end
    if 48 <= c <= 57:
        _v, _s, end = _fast_read_str(d, n, p)
        return end
    raise _FastFallback


def _fast_parse(data):
    """Optimistic extractor for the regular canonical metainfo shape.

    Returns TorrentMeta for inputs this handles exactly; raises
    _FastFallback for anything else (malformed, exotic keys/values, deep
    nesting), leaving rejection to the authoritative _Parser.
    """
    d, n = data, len(data)
    if n == 0 or d[0] != 100:  # must start with 'd'
        raise _FastFallback

    pos = 1
    last_top = None
    info = None
    while True:
        if pos >= n:
            raise _FastFallback
        c = d[pos]
        if c == 101:  # root 'e'
            pos += 1
            break
        if not (48 <= c <= 57):
            raise _FastFallback
        key, koff, pos = _fast_read_str(d, n, pos)
        if last_top is not None and key <= last_top:
            raise _FastFallback
        last_top = key
        if key == b"info":
            info = _fast_parse_info(d, n, pos)
            pos = info["_end"]
        else:
            pos = _fast_skip_scalar(d, n, pos)
    if pos != n or info is None:
        raise _FastFallback
    info.pop("_end", None)
    return _build_meta(d, info)


def _fast_parse_info(d, n, pos):
    if pos >= n or d[pos] != 100:  # info must be a dict
        raise _FastFallback
    info_off = pos
    pos += 1
    f = {
        "info_off": info_off, "info_end": -1,
        "name_b": None, "name_off": info_off,
        "pl": None, "pl_off": info_off,
        "pieces_b": None, "pieces_off": info_off,
        "length": None, "length_off": info_off,
        "file_recs": None, "files_off": info_off,
        "_end": -1,
    }
    last_key = None
    while True:
        if pos >= n:
            raise _FastFallback
        c = d[pos]
        if c == 101:  # info 'e'
            f["info_end"] = pos + 1
            f["_end"] = pos + 1
            pos += 1
            break
        if not (48 <= c <= 57):
            raise _FastFallback
        key, _ko, pos = _fast_read_str(d, n, pos)
        if last_key is not None and key <= last_key:
            raise _FastFallback
        last_key = key
        vpos = pos
        if key == b"name":
            nb, _s, pos = _fast_read_str(d, n, vpos)
            _check_component(nb, "name", vpos)
            f["name_b"] = nb
            f["name_off"] = vpos
        elif key == b"piece length":
            if d[vpos] != 105:
                raise _FastFallback
            pl, pos = _fast_read_int(d, n, vpos)
            f["pl"] = pl
            f["pl_off"] = vpos
        elif key == b"pieces":
            pb, _s, pos = _fast_read_str(d, n, vpos)
            f["pieces_b"] = pb
            f["pieces_off"] = vpos
        elif key == b"length":
            if d[vpos] != 105:
                raise _FastFallback
            lv, pos = _fast_read_int(d, n, vpos)
            f["length"] = lv
            f["length_off"] = vpos
        elif key == b"files":
            f["files_off"] = vpos
            f["file_recs"], pos = _fast_parse_files(d, n, vpos)
        else:
            pos = _fast_skip_scalar(d, n, vpos)
    return f


def _fast_parse_files(d, n, vpos):
    # First try the marker-driven bulk extractor for the regular minimal
    # entry shape (d6:lengthi<N>e4:pathl<strings>e e).  Any deviation
    # falls through to the general tight loop, then to the full parser.
    try:
        return _fast_extract_minimal_files(d, n, vpos)
    except _FastFallback:
        pass
    if vpos >= n or d[vpos] != 108:  # 'l'
        raise _FastFallback
    pos = vpos + 1
    recs = []
    i = 0
    while True:
        if pos >= n:
            raise _FastFallback
        if d[pos] == 101:  # files list 'e'
            pos += 1
            break
        feoff = pos
        if d[feoff] != 100:  # file entry must be a dict
            raise _FastFallback
        pos = feoff + 1
        flen = None
        flen_off = feoff
        comps = None
        path_off = feoff
        last_fk = None
        while True:
            if pos >= n:
                raise _FastFallback
            c = d[pos]
            if c == 101:  # entry 'e'
                pos += 1
                break
            if not (48 <= c <= 57):
                raise _FastFallback
            fkey, _k, pos = _fast_read_str(d, n, pos)
            if last_fk is not None and fkey <= last_fk:
                raise _FastFallback
            last_fk = fkey
            vpos2 = pos
            if fkey == b"length":
                if d[vpos2] != 105:
                    raise _FastFallback
                flen, pos = _fast_read_int(d, n, vpos2)
                flen_off = vpos2
            elif fkey == b"path":
                path_off = vpos2
                comps, pos = _fast_parse_path(d, n, vpos2, i)
            else:
                pos = _fast_skip_scalar(d, n, vpos2)
        if flen is None or not isinstance(flen, int) or flen < 0 \
                or comps is None or not comps:
            raise _FastFallback
        if len(comps) > MAX_PATH_COMPONENTS:
            raise _FastFallback
        recs.append({"length": flen, "comps": comps,
                      "comp_offsets": None, "feoff": feoff,
                      "path_off": path_off})
        i += 1
    if not recs:
        raise _FastFallback
    return recs, pos


_LEN_MARKER = b"6:lengthi"
_PATH_MARKER = b"4:pathl"


def _scan_uint(d, n, p):
    """Parse a canonical non-negative decimal integer at *p* (digits only).

    Returns (value, position just after the digits).  Raises
    _FastFallback on an empty/leading-zero/oversized digit run so the
    general parser can produce the authoritative error.
    """
    start = p
    v = 0
    while p < n and 48 <= d[p] <= 57:
        v = v * 10 + (d[p] - 48)
        p += 1
    if p == start or (p - start) > 18:
        raise _FastFallback
    if p - start > 1 and d[start] == 48:
        raise _FastFallback
    return v, p


def _fast_extract_minimal_files(d, n, vpos):
    """Bulk-extract the strict minimal file-entry shape using C-level
    marker checks and tight inline integer scans.  Raises _FastFallback
    on any other shape so the full parser handles it."""
    if vpos >= n or d[vpos] != 108:  # files list 'l'
        raise _FastFallback
    pos = vpos + 1
    recs = []
    i = 0
    mlen = len(_LEN_MARKER)
    mpath = len(_PATH_MARKER)
    while True:
        if pos >= n:
            raise _FastFallback
        if d[pos] == 101:  # files list terminator
            return recs, pos + 1
        feoff = pos
        # entry must start with 'd' immediately followed by '6:lengthi'
        if d[pos] != 100 or not d.startswith(_LEN_MARKER, pos + 1):
            raise _FastFallback
        q = pos + 1 + mlen
        flen, q = _scan_uint(d, n, q)
        if q >= n or d[q] != 101:  # integer terminator 'e'
            raise _FastFallback
        pp = q + 1
        if not d.startswith(_PATH_MARKER, pp):
            raise _FastFallback
        pp += mpath  # first path component length prefix
        comps = []
        while True:
            if pp >= n:
                raise _FastFallback
            if d[pp] == 101:  # path list terminator
                pp += 1
                break
            eoff = pp
            clen, k = _scan_uint(d, n, pp)
            if k >= n or d[k] != 58:  # ':'
                raise _FastFallback
            ds = k + 1
            ce = ds + clen
            if ce > n:
                raise _FastFallback
            cb = d[ds:ce]
            # Fast safety guard for path components; any violation (or
            # anything unusual) bails to the strict parser which emits the
            # authoritative reason + offset.
            if (not cb or cb in (b".", b"..") or b"/" in cb
                    or b"\\" in cb or b"\x00" in cb
                    or len(cb) > MAX_COMPONENT_BYTES):
                raise _FastFallback
            comps.append(cb)
            pp = ce
        if not comps or len(comps) > MAX_PATH_COMPONENTS:
            raise _FastFallback
        if pp >= n or d[pp] != 101:  # file entry terminator
            raise _FastFallback
        pp += 1
        recs.append({"length": flen, "rel": b"/".join(comps),
                      "feoff": feoff})
        i += 1
        pos = pp
    # unreachable


def _fast_parse_path(d, n, vpos, file_i):
    if vpos >= n or d[vpos] != 108:  # 'l'
        raise _FastFallback
    pos = vpos + 1
    comps = []
    while True:
        if pos >= n:
            raise _FastFallback
        if d[pos] == 101:  # path list 'e'
            pos += 1
            break
        eoff = pos
        if not (48 <= d[eoff] <= 57):
            raise _FastFallback
        cb, _s, pos = _fast_read_str(d, n, eoff)
        _check_component(cb,
                         "path component of file entry #%d" % file_i, eoff)
        comps.append(cb)
    if not comps:
        raise _FastFallback
    return comps, pos


def parse_torrent(data):
    """Validate *data* as a .torrent file. Returns TorrentMeta.

    Uses the tight fast extractor for the regular schema and falls back to
    the full strict scanner for anything exotic or malformed (which raises
    the authoritative TorrentError with reason + offset).
    """
    try:
        return _fast_parse(data)
    except _FastFallback:
        return _Parser(data).parse()
    except (IndexError, ValueError, TypeError):
        # Defensive: any unexpected indexing/arithmetic edge in the tight
        # path must never turn into a 500; the general parser handles it.
        return _Parser(data).parse()
