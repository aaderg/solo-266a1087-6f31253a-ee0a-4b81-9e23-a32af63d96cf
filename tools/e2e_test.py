#!/usr/bin/env python3
"""End-to-end test for the seedbox service.

Spawns the real server on a scratch volume and exercises:
  registration (idempotent re-import), rejection of every bad-torrent
  sample with reason+offset, equal-length file upload with bad blocks and
  overlapping-piece recomputation, piece repair with length/SHA-1 checks,
  status/volume queries, streaming exports, kill -9 crash recovery,
  slow-pull concurrency, and the idle-volume byte budget.

Usage: python3 tools/e2e_test.py
"""

import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
APP_DIR = os.path.join(ROOT, "app")
TOOLS_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, TOOLS_DIR)

import make_samples as ms  # noqa: E402

HOST = "127.0.0.1"
PORT = 18099
SAMPLES = os.path.join(tempfile.mkdtemp(prefix="seedbox-samples-"), "samples")

FAILS = []


def check(cond, msg):
    print(("%s %s" % ("ok  " if cond else "FAIL", msg)))
    if not cond:
        FAILS.append(msg)


# --------------------------------------------------------------------- http
def req(method, path, body=None, headers=None):
    c = http.client.HTTPConnection(HOST, PORT, timeout=60)
    c.request(method, path, body=body, headers=headers or {})
    r = c.getresponse()
    data = r.read()
    hdrs = dict(r.getheaders())
    c.close()
    try:
        parsed = json.loads(data.decode("utf-8"))
    except Exception:
        parsed = None
    return r.status, hdrs, parsed, data


def raw_put_partial(path, declared_len, payload_prefix):
    """Send only part of a promised body, then close (stream break)."""
    s = socket.create_connection((HOST, PORT), timeout=30)
    head = ("PUT %s HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n"
            "Connection: close\r\n\r\n" % (path, declared_len)).encode()
    s.sendall(head + payload_prefix)
    s.shutdown(socket.SHUT_WR)
    resp = b""
    try:
        while True:
            d = s.recv(65536)
            if not d:
                break
            resp += d
    finally:
        s.close()
    return resp


# ------------------------------------------------------------------- server
class Server:
    def __init__(self, data_dir):
        self.data_dir = data_dir
        self.log = open(os.path.join(self.data_dir, "..", "server.log"), "ab")
        self.proc = subprocess.Popen(
            [sys.executable, os.path.join(APP_DIR, "main.py"),
             "--data", self.data_dir, "--host", HOST, "--port", str(PORT)],
            stdout=self.log, stderr=self.log)
        deadline = time.time() + 20
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError("server exited early with %s"
                                   % self.proc.returncode)
            try:
                st, _, body, _ = req("GET", "/health")
                if st == 200 and body.get("ok"):
                    return
            except Exception:
                pass
            time.sleep(0.1)
        raise RuntimeError("server did not come up")

    def kill9(self):
        self.proc.kill()
        self.proc.wait()

    def stop(self):
        self.proc.terminate()
        self.proc.wait(timeout=10)
        self.log.close()


def tmp_files(data_dir):
    out = []
    for root, _dirs, files in os.walk(os.path.join(data_dir, "torrents")):
        if os.path.basename(root) == "tmp":
            out += [os.path.join(root, f) for f in files]
    return out


# -------------------------------------------------------------------- phases
def main():
    ms.main([SAMPLES])
    valid = os.path.join(SAMPLES, "valid")
    badt = os.path.join(SAMPLES, "bad_torrents")
    badp = os.path.join(SAMPLES, "bad_pieces")

    work = tempfile.mkdtemp(prefix="seedbox-data-")
    data_dir = os.path.join(work, "data")
    os.makedirs(data_dir)

    single_t = open(os.path.join(valid, "single.torrent"), "rb").read()
    multi_t = open(os.path.join(valid, "multi.torrent"), "rb").read()
    single_bin = ms.single_content()
    readme = ms.multi_file_content("docs/readme.txt")
    blob = ms.multi_file_content("data/blob.bin")
    blob_bad = ms.bad_block_blob()
    stream = ms.multi_stream()
    pl = ms.PIECE_LEN

    srv = Server(data_dir)

    # ---------------------------------------------------------- A: register
    print("\n== A: registration and validation ==")
    st, _, body, _ = req("POST", "/torrents", multi_t,
                         {"Content-Type": "application/x-bittorrent"})
    check(st == 201 and body.get("created") is True, "multi-file torrent registered (201)")
    ih_m = body.get("info_hash", "")
    check(body.get("num_pieces") == 3 and body.get("total_length") == 45000,
          "multi torrent geometry (3 pieces, 45000 bytes)")

    st, _, body2, _ = req("POST", "/torrents", multi_t)
    check(st == 200 and body2.get("created") is False
          and body2.get("info_hash") == ih_m,
          "re-import of same torrent is idempotent (200, original state)")

    st, _, body, _ = req("POST", "/torrents", single_t)
    check(st == 201 and body.get("num_pieces") == 4, "single-file torrent registered")
    ih_s = body.get("info_hash", "")

    for name in sorted(os.listdir(badt)):
        raw = open(os.path.join(badt, name), "rb").read()
        st, _, body, _ = req("POST", "/torrents", raw)
        ok = (st == 400 and isinstance(body, dict)
              and isinstance(body.get("error"), str)
              and isinstance(body.get("offset"), int) and body["offset"] >= 0)
        check(ok, "reject %-40s -> %s"
              % (name, (body or {}).get("error", st)))

    st, _, body, _ = req("GET", "/torrents")
    check(st == 200 and len(body.get("torrents", [])) == 2,
          "rejected torrents left registry unchanged (still 2 torrents)")

    # forged/huge declared lengths must not be honoured
    st, _, body, _ = req("PUT", "/torrents/%s/files/single.bin" % ih_s,
                         b"x", {"Content-Length": "999999999999"})
    check(st == 400 and "length mismatch" in (body or {}).get("error", ""),
          "forged Content-Length rejected without reading the body")

    # ------------------------------------- B: upload, bad blocks, recompute
    print("\n== B: file upload with bad blocks; overlapping pieces recomputed ==")
    st, _, body, _ = req("GET", "/torrents/%s/status" % ih_m)
    check(st == 200 and body["verified_pieces"] == 0
          and len(body["pieces"]) == 3 and len(body["files"]) == 2,
          "initial status: 0/3 pieces verified, 2 files listed")

    st, _, body, _ = req("PUT", "/torrents/%s/files/demo-pack/docs/readme.txt"
                         % ih_m, readme)
    check(st == 200 and body["pieces"][0]["verified"] is False,
          "readme alone cannot verify cross-file piece 0 (needs blob too)")

    st, _, body, _ = req("PUT", "/torrents/%s/files/demo-pack/data/blob.bin"
                         % ih_m, blob_bad)
    got = {p["index"]: p["verified"] for p in body["pieces"]}
    check(st == 200 and got == {0: False, 1: False, 2: True},
          "bad-block upload accepted, overlapping pieces recomputed %s" % got)

    st, _, body, _ = req("GET", "/torrents/%s/files/demo-pack/data/blob.bin" % ih_m)
    check(st == 409, "unverified file export refused (409)")

    # ---------------------------------------------------- C: piece repair
    print("\n== C: piece repair (0-based, length + SHA-1 checked) ==")
    st, _, body, _ = req("PUT", "/torrents/%s/pieces/0" % ih_m,
                         open(os.path.join(badp, "piece0_corrupt.bin"), "rb").read())
    check(st == 409 and "sha1 mismatch" in (body or {}).get("error", ""),
          "corrupt piece rejected with sha1 mismatch (409)")
    st, _, body, _ = req("PUT", "/torrents/%s/pieces/0" % ih_m, b"short")
    check(st == 400 and "length mismatch" in (body or {}).get("error", ""),
          "short piece rejected (400)")
    st, _, body, _ = req("PUT", "/torrents/%s/pieces/9" % ih_m, b"x" * pl)
    check(st == 404, "out-of-range piece index rejected (404)")

    st, _, body, _ = req("PUT", "/torrents/%s/pieces/0" % ih_m, stream[0:pl])
    check(st == 200 and body.get("verified") is True, "piece 0 repaired")
    st, _, body, _ = req("PUT", "/torrents/%s/pieces/1" % ih_m, stream[pl:2 * pl])
    check(st == 200, "piece 1 repaired")

    st, _, body, _ = req("GET", "/torrents/%s/status" % ih_m)
    check(body["verified_pieces"] == 3 and body["complete"] is True
          and all(f["verified"] for f in body["files"]),
          "all pieces and files verified after repair")

    # ------------------------------------------------------ D: streaming out
    print("\n== D: streaming exports and re-import consistency ==")
    st, h, _, data = req("GET", "/torrents/%s/torrent" % ih_m)
    check(st == 200 and data == multi_t, "exported torrent is byte-identical (same info_hash)")
    st, _, body, _ = req("POST", "/torrents", data)
    check(st == 200 and body.get("created") is False,
          "re-import of exported torrent passes all checks, idempotent")

    st, _, _, data = req("GET", "/torrents/%s/files/demo-pack/data/blob.bin" % ih_m)
    check(st == 200 and data == blob, "verified file streams original bytes (bad blocks fixed)")
    st, _, _, data = req("GET", "/torrents/%s/files/demo-pack/docs/readme.txt" % ih_m)
    check(st == 200 and data == readme, "readme export matches")
    st, h, _, data = req("GET", "/torrents/%s/pieces/2" % ih_m)
    check(st == 200 and data == stream[2 * pl:] and h.get("X-Piece-Sha1") ==
          __import__("hashlib").sha1(stream[2 * pl:]).hexdigest(),
          "verified piece export matches stream slice")

    # single file torrent: repair-before-upload then full upload
    st, _, body, _ = req("PUT", "/torrents/%s/pieces/0" % ih_s, single_bin[:pl])
    check(st == 200, "repair creates sparse file before any upload")
    st, _, body, _ = req("PUT", "/torrents/%s/files/single.bin" % ih_s, single_bin)
    check(st == 200 and all(p["verified"] for p in body["pieces"]),
          "single.bin upload verifies all 4 pieces")
    st, _, _, data = req("GET", "/torrents/%s/files/single.bin" % ih_s)
    check(st == 200 and data == single_bin, "single.bin export matches")

    # stream break mid-upload must be rejected and change nothing
    resp = raw_put_partial("/torrents/%s/files/single.bin" % ih_s,
                           len(single_bin), single_bin[:20000])
    check(b"400" in resp.split(b"\r\n")[0], "broken stream upload rejected (400)")
    st, _, body, _ = req("GET", "/torrents/%s/status" % ih_s)
    check(body["verified_pieces"] == 4, "state unchanged after broken stream")
    check(tmp_files(data_dir) == [], "no tmp files left after broken stream")

    # --------------------------------------------- E: restart persistence
    print("\n== E: restart persistence (only acknowledged changes survive) ==")
    srv.kill9()
    srv = Server(data_dir)
    st, _, body, _ = req("GET", "/torrents/%s/status" % ih_m)
    check(st == 200 and body["verified_pieces"] == 3,
          "verified pieces survive kill -9 + restart")
    st, _, _, data = req("GET", "/torrents/%s/files/demo-pack/data/blob.bin" % ih_m)
    check(st == 200 and data == blob, "file data survives restart")

    # crash in the middle of an upload: only the old acknowledged state remains
    s = socket.create_connection((HOST, PORT), timeout=30)
    head = ("PUT /torrents/%s/files/single.bin HTTP/1.1\r\nHost: x\r\n"
            "Content-Length: %d\r\n\r\n" % (ih_s, len(single_bin))).encode()
    s.sendall(head + b"\x00" * 25000)
    time.sleep(0.3)
    srv.kill9()
    s.close()
    srv = Server(data_dir)
    st, _, body, _ = req("GET", "/torrents/%s/status" % ih_s)
    check(st == 200 and body["verified_pieces"] == 4,
          "kill -9 mid-upload keeps last acknowledged state")
    check(tmp_files(data_dir) == [], "half-written tmp files cleaned on restart")
    st, _, body, _ = req("GET", "/volume")
    check(st == 200 and body["within_budget"] is True,
          "volume within budget after crash recovery (%d <= %d)"
          % (body.get("allocated_bytes", -1), body.get("budget_bytes", -1)))

    # ------------------------------------- F: slow pull vs concurrent writes
    print("\n== F: slow pull does not block / is not corrupted ==")
    result = {}

    def slow_reader():
        c = http.client.HTTPConnection(HOST, PORT, timeout=120)
        c.request("GET", "/torrents/%s/files/demo-pack/data/blob.bin" % ih_m)
        r = c.getresponse()
        buf = bytearray()
        while True:
            d = r.read(512)
            if not d:
                break
            buf += d
            time.sleep(0.02)
        result["status"] = r.status
        result["data"] = bytes(buf)
        result["t_end"] = time.time()
        c.close()

    t = threading.Thread(target=slow_reader)
    t0 = time.time()
    t.start()
    time.sleep(0.2)  # reader is now mid-stream
    done = {}

    def writer(name, fn):
        fn()
        done[name] = time.time()

    w1 = threading.Thread(target=writer, args=("bad_upload", lambda: req(
        "PUT", "/torrents/%s/files/demo-pack/data/blob.bin" % ih_m, blob_bad)))
    w2 = threading.Thread(target=writer, args=("repair", lambda: req(
        "PUT", "/torrents/%s/pieces/2" % ih_m, stream[2 * pl:])))
    w1.start()
    w2.start()
    w1.join()
    w2.join()
    t.join()
    check(result.get("status") == 200 and result.get("data") == blob,
          "slow reader received the bytes valid at pull start")
    check(all(done[k] < result["t_end"] for k in done),
          "concurrent bad upload + repair finished before slow pull (not blocked)")
    st, _, body, _ = req("GET", "/torrents/%s/status" % ih_m)
    check(body["verified_pieces"] < 3,
          "bad upload recomputed pieces after the pull")
    st, _, body, _ = req("PUT", "/torrents/%s/files/demo-pack/data/blob.bin"
                         % ih_m, blob)
    check(st == 200 and all(p["verified"] for p in body["pieces"]),
          "good upload restores full verification")

    # ---------------------------------------------------- G: volume budget
    print("\n== G: idle volume budget ==")
    st, _, body, _ = req("GET", "/volume")
    total = body["total_length"]
    check(body["within_budget"] and body["allocated_bytes"] <= int(1.2 * total) + 4 * 1024 * 1024,
          "idle volume %d bytes <= 1.2x total %d + 4MiB"
          % (body["allocated_bytes"], total))
    check(tmp_files(data_dir) == [], "no tmp files at idle")

    srv.stop()
    shutil.rmtree(SAMPLES, ignore_errors=True)
    shutil.rmtree(work, ignore_errors=True)

    print("\n%s" % ("ALL CHECKS PASSED" if not FAILS else
                    "%d CHECK(S) FAILED" % len(FAILS)))
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())
