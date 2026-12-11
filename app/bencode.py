"""Strict, canonical BEP-3 bencode parser.

Iterative (no recursion limit issues), reports a byte offset for every
error, and enforces canonical form:
  - dictionary keys strictly increasing (sorted, no duplicates)
  - integers without leading zeros / negative zero
  - string lengths without leading zeros
  - nesting depth limited to MAX_DEPTH
  - no trailing bytes after the top-level value

Parsed containers carry their byte offsets so that semantic (torrent)
validation can also report precise locations.
"""

MAX_DEPTH = 100


class BencodeError(Exception):
    def __init__(self, reason, offset):
        self.reason = reason
        self.offset = offset
        super().__init__("%s (at byte offset %d)" % (reason, offset))


class BDict(dict):
    """A bencoded dictionary with source offsets."""

    __slots__ = ("offset", "end", "key_offsets", "value_offsets")


class BList(list):
    """A bencoded list with source offsets."""

    __slots__ = ("offset", "end", "elem_offsets")


def _parse_int(data, pos, n):
    start = pos
    j = data.find(b"e", pos + 1)
    if j == -1:
        raise BencodeError("unterminated integer (truncated input)", n)
    tok = data[pos + 1:j]
    if not tok:
        raise BencodeError("empty integer", start)
    if tok[:1] == b"-":
        digits = tok[1:]
        if not digits:
            raise BencodeError("invalid integer '-'", start)
        if digits[:1] == b"0":
            raise BencodeError(
                "negative zero or leading zero in integer (non-canonical)", start)
    else:
        digits = tok
        if len(digits) > 1 and digits[:1] == b"0":
            raise BencodeError("leading zero in integer (non-canonical)", start)
    if not digits.isdigit():
        raise BencodeError("invalid integer token", start)
    return int(tok), j + 1


def _parse_string(data, pos, n):
    start = pos
    k = pos
    while k < n and 0x30 <= data[k] <= 0x39:
        k += 1
    if k >= n:
        raise BencodeError("unterminated string length (truncated input)", n)
    if data[k] != 0x3A:  # ':'
        raise BencodeError("expected ':' after string length", k)
    digits = data[pos:k]
    if len(digits) > 1 and digits[:1] == b"0":
        raise BencodeError("leading zero in string length (non-canonical)", start)
    length = int(digits)
    dstart = k + 1
    if dstart + length > n:
        raise BencodeError(
            "string data truncated: declared %d bytes but only %d remain"
            % (length, n - dstart), n)
    return data[dstart:dstart + length], start, dstart + length


def bparse(data):
    """Parse *data* as one canonical bencoded value.

    Returns the value (int / bytes / BList / BDict) or raises BencodeError
    with .reason and .offset.
    """
    n = len(data)
    if n == 0:
        raise BencodeError("empty input: a torrent must start with 'd'", 0)
    pos = 0
    stack = []  # frames: ['l', BList] or ['d', BDict, last_key, pending_key]
    root = None
    have_root = False

    def attach(value, start):
        nonlocal root, have_root
        if not stack:
            # caller guarantees this only happens once (trailing check below)
            root = value
            have_root = True
            return
        frame = stack[-1]
        if frame[0] == "l":
            frame[1].append(value)
            frame[1].elem_offsets.append(start)
        else:
            key = frame[3]
            frame[1][key] = value
            frame[1].value_offsets[key] = start
            frame[3] = None

    while True:
        if pos >= n:
            if stack:
                raise BencodeError("unexpected end of input (truncated)", n)
            break
        if not stack and have_root:
            raise BencodeError("trailing bytes after top-level value", pos)
        c = data[pos]
        if c == 0x65:  # 'e'
            if not stack:
                raise BencodeError("unexpected 'e'", pos)
            frame = stack.pop()
            if frame[0] == "d" and frame[3] is not None:
                raise BencodeError("dictionary key without value", pos)
            obj = frame[1]
            obj.end = pos + 1
            pos += 1
            attach(obj, obj.offset)
            continue
        if stack and stack[-1][0] == "d" and stack[-1][3] is None:
            # a dictionary key must come next: it has to be a byte string
            if not (0x30 <= c <= 0x39):
                raise BencodeError("dictionary key must be a byte string", pos)
            key, kstart, pos = _parse_string(data, pos, n)
            frame = stack[-1]
            last = frame[2]
            if last is not None and key <= last:
                if key == last:
                    raise BencodeError("duplicate dictionary key", kstart)
                raise BencodeError(
                    "dictionary keys out of order (non-canonical bencode)", kstart)
            frame[2] = key
            frame[3] = key
            frame[1].key_offsets[key] = kstart
            continue
        # a value comes next
        start = pos
        if c == 0x69:  # 'i'
            value, pos = _parse_int(data, pos, n)
            attach(value, start)
        elif 0x30 <= c <= 0x39:
            value, _s, pos = _parse_string(data, pos, n)
            attach(value, start)
        elif c == 0x6C:  # 'l'
            if len(stack) + 1 > MAX_DEPTH:
                raise BencodeError(
                    "nesting deeper than %d levels" % MAX_DEPTH, pos)
            lst = BList()
            lst.offset = pos
            lst.elem_offsets = []
            stack.append(["l", lst])
            pos += 1
        elif c == 0x64:  # 'd'
            if len(stack) + 1 > MAX_DEPTH:
                raise BencodeError(
                    "nesting deeper than %d levels" % MAX_DEPTH, pos)
            d = BDict()
            d.offset = pos
            d.key_offsets = {}
            d.value_offsets = {}
            stack.append(["d", d, None, None])
            pos += 1
        else:
            raise BencodeError(
                "invalid token byte 0x%02x (a torrent must start with 'd')" % c
                if pos == 0 else "invalid token byte 0x%02x" % c, pos)
    return root


def bencode(obj):
    """Canonical bencode of ints/bytes/str/lists/dicts."""
    out = []
    _enc(obj, out)
    return b"".join(out)


def _enc(obj, out):
    if isinstance(obj, bool):
        raise TypeError("booleans are not bencodable")
    if isinstance(obj, int):
        out.append(b"i" + str(obj).encode("ascii") + b"e")
    elif isinstance(obj, (bytes, bytearray, memoryview)):
        b = bytes(obj)
        out.append(str(len(b)).encode("ascii"))
        out.append(b":")
        out.append(b)
    elif isinstance(obj, str):
        _enc(obj.encode("utf-8"), out)
    elif isinstance(obj, (list, tuple)):
        out.append(b"l")
        for v in obj:
            _enc(v, out)
        out.append(b"e")
    elif isinstance(obj, dict):
        items = []
        for k, v in obj.items():
            kb = k if isinstance(k, (bytes, bytearray)) else str(k).encode("utf-8")
            items.append((bytes(kb), v))
        items.sort(key=lambda kv: kv[0])
        out.append(b"d")
        for k, v in items:
            _enc(k, out)
            _enc(v, out)
        out.append(b"e")
    else:
        raise TypeError("cannot bencode %r" % type(obj))
