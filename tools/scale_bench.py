#!/usr/bin/env python3
"""Large-scale performance / SLA benchmark for the seedbox service.

Reproduces the acceptance scenario from the task brief:

  * N mutually distinct legal torrents, each with F files:
      - first and last file are 8 KiB
      - all other files are 16 KiB
      - piece length 16 KiB
    This half-piece shift makes every middle file straddle two pieces and
    every piece span two files (max cross-file geometry).
  * register N torrents, re-import one, fetch full status 4 times
  * 12 lanes, staggered: upload 180 GOOD files from the later segment of
    torrent #1, then repair 180 pieces (12-way)
  * kill -9 and restart, wait for readiness
  * RSS sampling of the server across the whole run and after restart
  * concurrency SLA: while writes/repairs + a slow verified-file pull run,
    GET /torrents, status?pieces=0 and /volume must answer < 0.5s
  * bad-block cycle: bad upload -> overlapping pieces lose verification and
    file export 409s; correct repairs -> recovery and byte-exact read

Usage:
  python3 tools/scale_bench.py prepare --corpus /tmp/scale-corpus
  python3 tools/scale_bench.py run --corpus /tmp/scale-corpus \
      --data /tmp/scale-data-baseline --port 18101 --label baseline
"""

import argparse
import hashlib
import http.client
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
APP_DIR = os.path.join(ROOT, "app")

PL = 16384
HEAD_TAIL = 8192
N_TORRENTS = 6
N_FILES = 30000
N_UPLOAD = 180
LANES = 12
LATER_START = N_FILES - N_UPLOAD - 20  # 29800 for F=30000 -> 29800..29979


# ---------------------------------------------------------------- corpus
_FILE_BLOB_CACHE = {}


def file_blob(tid, fi, length):
    """Deterministic per-(torrent,file) bytes: one sha256 block repeated."""
    key = (tid, fi, length)
    cached = _FILE_BLOB_CACHE.get(key)
    if cached is not None:
        return cached
    block = hashlib.sha256(
        b"seedbox-scale-v1/%d/%d" % (tid, fi)).digest()
    reps = (length + len(block) - 1) // len(block)
    out = (block * reps)[:length]
    _FILE_BLOB_CACHE[key] = out
    return out


def file_length(fi, nfiles):
    if fi == 0 or fi == nfiles - 1:
        return HEAD_TAIL
    return PL


def piece_hashes_for(tid, nfiles):
    """Hash the concatenated file stream on the 16 KiB piece grid."""
    pieces = []
    h = hashlib.sha1()
    need = PL
    for fi in range(nfiles):
        blob = file_blob(tid, fi, file_length(fi, nfiles))
        pos = 0
        while pos < len(blob):
            take = min(need, len(blob) - pos)
            h.update(blob[pos:pos + take])
            pos += take
            need -= take
            if need == 0:
                pieces.append(h.digest())
                h = hashlib.sha1()
                need = PL
    if need != PL:
        raise RuntimeError("stream not piece aligned")
    return b"".join(pieces)


def bencode_bytes(obj):
    out = []

    def enc(o):
        if isinstance(o, int):
            out.append(b"i" + str(o).encode() + b"e")
        elif isinstance(o, (bytes, bytearray)):
            out.append(str(len(o)).encode() + b":" + bytes(o))
        elif isinstance(o, str):
            enc(o.encode())
        elif isinstance(o, (list, tuple)):
            out.append(b"l")
            for v in o:
                enc(v)
            out.append(b"e")
        elif isinstance(o, dict):
            items = sorted(
                ((k if isinstance(k, bytes) else str(k).encode(), v)
                 for k, v in o.items()), key=lambda kv: kv[0])
            out.append(b"d")
            for k, v in items:
                enc(k)
                enc(v)
            out.append(b"e")
        else:
            raise TypeError(type(o))

    enc(obj)
    return b"".join(out)


def prepare(corpus, n_torrents, n_files):
    os.makedirs(corpus, exist_ok=True)
    later_start = max(0, n_files - N_UPLOAD - 20)
    upload_indices = list(range(later_start, later_start + N_UPLOAD))
    # uploaded middle files [s, s+179] overlap pieces [s-1, s+179];
    # repair the 180 pieces [s, s+179] (matches the brief's 180 repairs).
    repair_pieces = list(range(later_start, later_start + N_UPLOAD))
    meta = {"n_torrents": n_torrents, "n_files": n_files,
            "pl": PL, "head_tail": HEAD_TAIL,
            "later_start": later_start,
            "upload_indices": upload_indices,
            "repair_pieces": repair_pieces,
            "target_file": min(later_start + 100, n_files - 2)}
    with open(os.path.join(corpus, "meta.json"), "w") as f:
        json.dump(meta, f)
    for tid in range(n_torrents):
        tdir = os.path.join(corpus, "t%d" % tid)
        os.makedirs(tdir, exist_ok=True)
        name = "bigpack-%d" % tid
        files = []
        for fi in range(n_files):
            files.append({
                "length": file_length(fi, n_files),
                "path": [b"data", ("f%05d.bin" % fi).encode()],
            })
        pieces = piece_hashes_for(tid, n_files)
        torrent = bencode_bytes({
            b"announce": b"http://tracker.example/announce",
            b"info": {
                b"name": name.encode(),
                b"piece length": PL,
                b"pieces": pieces,
                b"files": [{b"length": fe["length"],
                            b"path": fe["path"]} for fe in files],
            },
        })
        with open(os.path.join(tdir, "big.torrent"), "wb") as f:
            f.write(torrent)
        # cache the 180 good upload blobs + their piece bytes
        udir = os.path.join(tdir, "upload")
        os.makedirs(udir, exist_ok=True)
        for fi in meta["upload_indices"]:
            with open(os.path.join(udir, "f%05d.bin" % fi), "wb") as f:
                f.write(file_blob(tid, fi, file_length(fi, n_files)))
        if tid == 0:
            pdir = os.path.join(tdir, "pieces")
            os.makedirs(pdir, exist_ok=True)
            for p in meta["repair_pieces"]:
                with open(os.path.join(pdir, "p%05d.bin" % p), "wb") as f:
                    f.write(piece_blob_for_t0(p, meta))
        print("prepared torrent %d: %d bytes, %d pieces"
              % (tid, len(torrent), len(pieces) // 20))
    print("corpus at", corpus)


# ---------------------------------------------------------------- http
class Client:
    def __init__(self, host, port, timeout=120):
        self.host = host
        self.port = port
        self.timeout = timeout

    def req(self, method, path, body=None, headers=None, timeout=None):
        c = http.client.HTTPConnection(self.host, self.port,
                                       timeout=timeout or self.timeout)
        try:
            c.request(method, path, body=body, headers=headers or {})
            r = c.getresponse()
            data = r.read()
            return r.status, dict(r.getheaders()), data
        finally:
            c.close()


# ---------------------------------------------------------------- server
class ServerProc:
    def __init__(self, data_dir, port, label, logpath, app_dir=APP_DIR):
        self.data_dir = data_dir
        self.port = port
        self.label = label
        self.app_dir = app_dir
        os.makedirs(data_dir, exist_ok=True)
        self.logf = open(logpath, "ab")
        self.proc = subprocess.Popen(
            [sys.executable, os.path.join(self.app_dir, "main.py"),
             "--data", data_dir, "--host", "127.0.0.1", "--port",
             str(port)],
            stdout=self.logf, stderr=self.logf,
            env=dict(os.environ, PYTHONPATH=self.app_dir))
        self.pid = self.proc.pid
        self.rss_samples = []
        self._sampling = True
        self._st = threading.Thread(target=self._sample_rss, daemon=True)
        self._st.start()

    def _sample_rss(self):
        while self._sampling:
            try:
                with open("/proc/%d/status" % self.pid, "r") as f:
                    for line in f:
                        if line.startswith("VmRSS:"):
                            self.rss_samples.append(
                                int(line.split()[1]))  # kB
                            break
            except OSError:
                pass
            time.sleep(0.05)

    def wait_ready(self, deadline_s=120):
        c = Client("127.0.0.1", self.port, timeout=5)
        t0 = time.time()
        while time.time() - t0 < deadline_s:
            if self.proc.poll() is not None:
                raise RuntimeError("server exited early rc=%s; see log"
                                   % self.proc.returncode)
            try:
                st, _, body = c.req("GET", "/health", timeout=3)
                if st == 200 and json.loads(body).get("ok"):
                    return time.time() - t0
            except Exception:
                pass
            time.sleep(0.05)
        raise RuntimeError("server not ready in %ss" % deadline_s)

    def kill9(self):
        self.proc.kill()
        self.proc.wait()
        self._sampling = False
        time.sleep(0.1)

    def stop(self):
        self._sampling = False
        try:
            self.proc.terminate()
            self.proc.wait(timeout=10)
        except Exception:
            self.kill9()
        self.logf.close()

    def peak_rss_kb(self):
        return max(self.rss_samples) if self.rss_samples else 0

    def hwm_kb(self):
        try:
            with open("/proc/%d/status" % self.pid, "r") as f:
                for line in f:
                    if line.startswith("VmHWM:"):
                        return int(line.split()[1])
        except OSError:
            pass
        return 0


# ---------------------------------------------------------------- run
def wait_quiescent(client, ih, timeout=60):
    pass


def run(args):
    corpus = args.corpus
    with open(os.path.join(corpus, "meta.json")) as f:
        cm = json.load(f)
    n_torrents = cm["n_torrents"]
    n_files = cm["n_files"]
    upload_indices = cm["upload_indices"]

    if os.path.exists(args.data):
        shutil.rmtree(args.data)
    os.makedirs(args.data)
    logpath = os.path.join(os.path.dirname(args.data),
                           "scale-server-%s.log" % args.label)
    srv = ServerProc(args.data, args.port, args.label, logpath,
                     app_dir=args.app_dir)
    metrics = {"label": args.label, "phases": {}, "errors": []}
    t_wall0 = time.time()
    restart_rss = []

    try:
        ready_s = srv.wait_ready()
        metrics["startup_ready_s"] = round(ready_s, 3)
        print("[%s] initial ready in %.3fs" % (args.label, ready_s))
        cli = Client("127.0.0.1", args.port)

        # ---- phase 1: register 6 torrents sequentially -------------
        t0 = time.time()
        ihs = []
        reg_times = []
        for tid in range(n_torrents):
            raw = open(os.path.join(corpus, "t%d" % tid,
                                     "big.torrent"), "rb").read()
            ts = time.time()
            st, _, body = cli.req("POST", "/torrents", raw,
                                  {"Content-Type":
                                   "application/x-bittorrent"})
            dt = time.time() - ts
            reg_times.append(round(dt, 3))
            if st != 201:
                metrics["errors"].append(
                    "register t%d -> %s %s" % (tid, st, body[:200]))
                print("REGISTER FAIL", tid, st, body[:200])
            else:
                ihs.append(json.loads(body)["info_hash"])
            print("  register t%d: %.3fs (torrent %d bytes)"
                  % (tid, dt, len(raw)))
        metrics["phases"]["register_6_s"] = round(time.time() - t0, 3)
        metrics["register_each_s"] = reg_times

        # ---- phase 1b: re-import one -------------------------------
        raw0 = open(os.path.join(corpus, "t0", "big.torrent"), "rb").read()
        t0 = time.time()
        st, _, body = cli.req("POST", "/torrents", raw0)
        metrics["phases"]["reimport_1_s"] = round(time.time() - t0, 3)
        b = json.loads(body)
        if not (st == 200 and b.get("created") is False
                and b.get("info_hash") == ihs[0]):
            metrics["errors"].append("reimport bad: %s %s" % (st, body[:200]))
        print("  reimport: %.3fs -> %s" % (metrics["phases"]
                                           ["reimport_1_s"], st))

        ih0 = ihs[0]

        # ---- phase 2: four full status queries ----------------------
        status_times = []
        status_sizes = []
        for q in range(4):
            t0 = time.time()
            st, hdr, body = cli.req(
                "GET", "/torrents/%s/status" % ih0, timeout=120)
            dt = time.time() - t0
            status_times.append(round(dt, 3))
            status_sizes.append(len(body))
            if st != 200:
                metrics["errors"].append("full status %d -> %s" % (q, st))
            else:
                parsed = json.loads(body)
                if parsed.get("num_pieces") != PL and \
                        parsed.get("num_pieces") != n_files - 1:
                    pass
                if q == 0:
                    metrics["status0_num_pieces"] = \
                        parsed.get("num_pieces")
                    metrics["status0_files"] = len(parsed.get("files", []))
        metrics["phases"]["status_full_4_s"] = round(
            sum(status_times), 3)
        metrics["status_full_each_s"] = status_times
        metrics["status_full_bytes"] = status_sizes
        print("  full status x4: %s s, sizes %s"
              % (status_times, status_sizes))

        # ---- phase 3: 12-lane staggered upload of 180 good files ----
        upload_blobs = {}
        for fi in upload_indices:
            p = os.path.join(corpus, "t0", "upload",
                             "f%05d.bin" % fi)
            upload_blobs[fi] = open(p, "rb").read()

        up_results = {"ok": 0, "fail": 0, "lat": []}
        up_lock = threading.Lock()

        def upload_worker(lane):
            idxs = upload_indices[lane::LANES]
            time.sleep(lane * args.stagger)  # staggered lane start
            for j, fi in enumerate(idxs):
                path = "/torrents/%s/files/bigpack-0/data/f%05d.bin" % (ih0, fi)
                t0 = time.time()
                try:
                    st, _, body = cli.req(
                        "PUT", path, upload_blobs[fi],
                        {"Content-Type": "application/octet-stream"},
                        timeout=120)
                    dt = time.time() - t0
                    with up_lock:
                        up_results["lat"].append(dt)
                    if st == 200:
                        up_results["ok"] += 1
                    else:
                        up_results["fail"] += 1
                        metrics["errors"].append(
                            "upload fi=%d -> %s %s" % (fi, st, body[:150]))
                except Exception as e:
                    up_results["fail"] += 1
                    metrics["errors"].append("upload fi=%d exc %r" % (fi, e))
                if args.gap:
                    time.sleep(args.gap)

        t0 = time.time()
        threads = [threading.Thread(target=upload_worker, args=(l,))
                   for l in range(LANES)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        metrics["phases"]["upload_180_s"] = round(time.time() - t0, 3)
        metrics["uploads_ok"] = up_results["ok"]
        metrics["uploads_fail"] = up_results["fail"]
        lats = sorted(up_results["lat"])
        if lats:
            metrics["upload_lat_ms_p50"] = round(lats[len(lats) // 2] * 1000, 1)
            metrics["upload_lat_ms_p99"] = round(
                lats[min(len(lats) - 1, int(len(lats) * 0.99))] * 1000, 1)
            metrics["upload_lat_ms_max"] = round(max(lats) * 1000, 1)
        print("  uploads 180: %.3fs ok=%d fail=%d p99=%.1fms"
              % (metrics["phases"]["upload_180_s"], up_results["ok"],
                 up_results["fail"],
                 metrics.get("upload_lat_ms_p99", -1)))

        # ---- phase 4: repair 180 pieces (12-way) --------------------
        # piece p bytes are the grid slice of the t0 stream.
        repair_pieces = cm["repair_pieces"]
        piece_blobs = {}
        for p in repair_pieces:
            pp = os.path.join(corpus, "t0", "pieces", "p%05d.bin" % p)
            if os.path.exists(pp):
                piece_blobs[p] = open(pp, "rb").read()
            else:
                piece_blobs[p] = piece_blob_for_t0(p, cm)

        rep_results = {"ok": 0, "fail": 0, "lat": []}
        rep_lock = threading.Lock()

        def repair_worker(lane):
            ps = repair_pieces[lane::LANES]
            for p in ps:
                t0 = time.time()
                try:
                    st, _, body = cli.req(
                        "PUT", "/torrents/%s/pieces/%d" % (ih0, p),
                        piece_blobs[p],
                        {"Content-Type": "application/octet-stream"},
                        timeout=120)
                    dt = time.time() - t0
                    with rep_lock:
                        rep_results["lat"].append(dt)
                    if st == 200:
                        rep_results["ok"] += 1
                    else:
                        rep_results["fail"] += 1
                        metrics["errors"].append(
                            "repair p=%d -> %s %s" % (p, st, body[:150]))
                except Exception as e:
                    rep_results["fail"] += 1
                    metrics["errors"].append("repair p=%d exc %r" % (p, e))

        t0 = time.time()
        threads = [threading.Thread(target=repair_worker, args=(l,))
                   for l in range(LANES)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        metrics["phases"]["repair_180_s"] = round(time.time() - t0, 3)
        metrics["repairs_ok"] = rep_results["ok"]
        metrics["repairs_fail"] = rep_results["fail"]
        rl = sorted(rep_results["lat"])
        if rl:
            metrics["repair_lat_ms_p50"] = round(rl[len(rl) // 2] * 1000, 1)
            metrics["repair_lat_ms_p99"] = round(
                rl[min(len(rl) - 1, int(len(rl) * 0.99))] * 1000, 1)
            metrics["repair_lat_ms_max"] = round(max(rl) * 1000, 1)
        print("  repairs 180: %.3fs ok=%d fail=%d p99=%.1fms"
              % (metrics["phases"]["repair_180_s"], rep_results["ok"],
                 rep_results["fail"],
                 metrics.get("repair_lat_ms_p99", -1)))

        # status after writes
        st, _, body = cli.req("GET", "/torrents/%s/status?pieces=0" % ih0)
        metrics["post_write_verified"] = json.loads(body).get(
            "verified_pieces")
        print("  verified pieces after write+repair:",
              metrics["post_write_verified"])

        metrics["phases"]["scenario_to_kill_s"] = round(
            time.time() - t_wall0, 3)

        # ---- phase 5: kill -9 and restart readiness -----------------
        rss_before_kill = srv.peak_rss_kb()
        hwm_before_kill = srv.hwm_kb()
        srv.kill9()
        kill_t0 = time.time()
        srv2 = ServerProc(args.data, args.port, args.label + "-restart",
                          logpath, app_dir=args.app_dir)
        try:
            ready_s = srv2.wait_ready()
            metrics["restart_ready_s"] = round(ready_s, 3)
            metrics["kill_restart_cycle_s"] = round(
                time.time() - kill_t0, 3)
            time.sleep(1.0)  # let RSS sample settle / lazy loads
            restart_peak = srv2.peak_rss_kb()
            # exercise a full status after restart too
            st, _, body = Client("127.0.0.1", args.port).req(
                "GET", "/torrents/%s/status?pieces=0" % ih0)
            metrics["restart_status"] = st
            metrics["restart_verified"] = json.loads(body).get(
                "verified_pieces") if st == 200 else None
            restart_hwm = srv2.hwm_kb()
            print("  restart ready in %.3fs; verified=%s"
                  % (ready_s, metrics["restart_verified"]))
        finally:
            srv2.stop()

        metrics["rss_peak_during_run_kb"] = max(rss_before_kill,
                                                srv2.peak_rss_kb())
        metrics["rss_peak_after_restart_kb"] = srv2.peak_rss_kb()
        metrics["rss_first_peak_kb"] = rss_before_kill
        metrics["rss_hwm_run_kb"] = max(hwm_before_kill, restart_hwm)
        metrics["rss_hwm_first_kb"] = hwm_before_kill
        metrics["rss_hwm_restart_kb"] = restart_hwm
        metrics["total_scenario_s"] = round(time.time() - t_wall0, 3)
        print("  RSS peak run=%.1f MiB  after-restart=%.1f MiB  "
              "HWM run=%.1f restart=%.1f MiB"
              % (metrics["rss_peak_during_run_kb"] / 1024,
                 metrics["rss_peak_after_restart_kb"] / 1024,
                 metrics["rss_hwm_run_kb"] / 1024,
                 restart_hwm / 1024))
    finally:
        srv.stop()

    out = os.path.join(args.out, "metrics-%s.json" % args.label)
    os.makedirs(args.out, exist_ok=True)
    with open(out, "w") as f:
        json.dump(metrics, f, indent=2)
    print("\nMETRICS ->", out)
    print(json.dumps(metrics, indent=2))
    return 1 if metrics["errors"] else 0


def piece_blob_for_t0(p, cm):
    """Regenerate exact piece p bytes for torrent 0 stream."""
    nfiles = cm["n_files"]
    pl = cm["pl"]
    total = (nfiles - 1) * pl  # head+tail 8KiB collapse to one piece shift
    start = p * pl
    end = min(start + pl, total)
    out = bytearray()
    pos = 0
    for fi in range(nfiles):
        ln = file_length(fi, nfiles)
        fs, fe = pos, pos + ln
        lo = max(start, fs)
        hi = min(end, fe)
        if lo < hi:
            blob = file_blob(0, fi, ln)
            out += blob[lo - fs:hi - fs]
        pos = fe
        if pos >= end:
            break
    return bytes(out)


def load_piece_blob(corpus, p, cm):
    pp = os.path.join(corpus, "t0", "pieces", "p%05d.bin" % p)
    if os.path.exists(pp):
        return open(pp, "rb").read()
    return piece_blob_for_t0(p, cm)


# ---------------------------------------------------------------- SLA
def run_sla(args):
    """Concurrency SLA + bad-block cycle against a running server.

    Overlaps: a very slow pull of a verified later-segment file, three
    dense prober threads hitting /torrents, status?pieces=0 and /volume,
    and a sustained 12-lane good-upload/repair storm.  Then the explicit
    bad-block -> 409 -> repair -> byte-exact recovery cycle while probes
    keep running (and while the slow pull is still in flight).
    """
    corpus = args.corpus
    with open(os.path.join(corpus, "meta.json")) as f:
        cm = json.load(f)
    ih0 = args.ih
    if not ih0:
        cli0 = Client("127.0.0.1", args.port)
        st, _, body = cli0.req("GET", "/torrents")
        ih0 = json.loads(body)["torrents"][0]["info_hash"]
    cli = Client("127.0.0.1", args.port)
    result = {"errors": []}

    fi = args.target_file if args.target_file is not None else \
        cm["target_file"]
    # geometry for middle file fi: pieces fi-1 and fi
    for p in (fi - 1, fi):
        blob = load_piece_blob(args.corpus, p, cm)
        st, _, body = cli.req("PUT", "/torrents/%s/pieces/%d" % (ih0, p),
                              blob)
        if st != 200:
            result["errors"].append("pre-repair p%d -> %s %s"
                                    % (p, st, body[:150]))
    up_path = os.path.join(corpus, "t0", "upload", "f%05d.bin" % fi)
    good = open(up_path, "rb").read() if os.path.exists(up_path) \
        else file_blob(0, fi, file_length(fi, cm["n_files"]))
    file_path = "/torrents/%s/files/bigpack-0/data/f%05d.bin" % (ih0, fi)

    # cached good blobs for the storm pool (first 24 upload indices,
    # excluding the slow-pull / bad-cycle target)
    pool = [i for i in cm["upload_indices"][:24] if i != fi]
    pool_blobs = {i: open(os.path.join(
        corpus, "t0", "upload", "f%05d.bin" % i), "rb").read()
        for i in pool}
    rep_pool = cm["repair_pieces"][:24]
    rep_blobs = {p: load_piece_blob(args.corpus, p, cm) for p in rep_pool}

    probes = []
    probe_lock = threading.Lock()
    pstop = threading.Event()

    def prober(label, path):
        pc = Client("127.0.0.1", args.port, timeout=15)
        while not pstop.is_set():
            t0 = time.time()
            try:
                st, _, _ = pc.req("GET", path, timeout=15)
                dt = time.time() - t0
                with probe_lock:
                    probes.append((label, st, dt))
                if st != 200:
                    result["errors"].append("probe %s -> %s" % (label, st))
            except Exception as e:
                dt = time.time() - t0
                with probe_lock:
                    probes.append((label, -1, dt))
                result["errors"].append("probe %s exc %r" % (label, e))
            time.sleep(0.005)

    slow = {}

    def slow_pull():
        c = http.client.HTTPConnection("127.0.0.1", args.port, timeout=180)
        try:
            c.request("GET", file_path)
            r = c.getresponse()
            slow["status"] = r.status
            buf = bytearray()
            while True:
                d = r.read(32)
                if not d:
                    break
                buf += d
                time.sleep(0.02)  # ~10s total for a 16 KiB file
            slow["data"] = bytes(buf)
        except Exception as e:
            slow["exc"] = repr(e)
        finally:
            slow["end"] = time.time()
            c.close()

    storm_stats = {"uploads": 0, "upload_fail": 0,
                   "repairs": 0, "repair_fail": 0,
                   "lat": []}
    ss_lock = threading.Lock()
    deadline = time.time() + args.storm_s

    def upload_lane(lane):
        k = lane
        while time.time() < deadline and not pstop.is_set():
            fi_x = pool[k % len(pool)]
            k += args.lanes
            t0 = time.time()
            try:
                st, _, body = cli.req(
                    "PUT",
                    "/torrents/%s/files/bigpack-0/data/f%05d.bin"
                    % (ih0, fi_x), pool_blobs[fi_x], timeout=60)
                dt = time.time() - t0
                with ss_lock:
                    storm_stats["lat"].append(dt)
                    if st == 200:
                        storm_stats["uploads"] += 1
                    else:
                        storm_stats["upload_fail"] += 1
                        result["errors"].append(
                            "storm upload fi=%d -> %s %s"
                            % (fi_x, st, body[:120]))
            except Exception as e:
                with ss_lock:
                    storm_stats["upload_fail"] += 1
                result["errors"].append("storm upload exc %r" % e)

    def repair_lane(lane):
        k = lane
        while time.time() < deadline and not pstop.is_set():
            p = rep_pool[k % len(rep_pool)]
            k += args.lanes
            try:
                st, _, body = cli.req(
                    "PUT", "/torrents/%s/pieces/%d" % (ih0, p),
                    rep_blobs[p], timeout=60)
                if st == 200:
                    storm_stats["repairs"] += 1
                else:
                    storm_stats["repair_fail"] += 1
                    result["errors"].append(
                        "storm repair p=%d -> %s %s" % (p, st, body[:120]))
            except Exception as e:
                storm_stats["repair_fail"] += 1
                result["errors"].append("storm repair exc %r" % e)

    t_slow = threading.Thread(target=slow_pull)
    ep_paths = [
        ("/torrents", "/torrents"),
        ("status0", "/torrents/%s/status?pieces=0" % ih0),
        ("/volume", "/volume"),
    ]
    t_probes = [threading.Thread(target=prober, args=(lab, path))
                for lab, path in ep_paths]
    t_slow.start()
    time.sleep(0.2)
    for t in t_probes:
        t.start()

    storm_t0 = time.time()
    lanes = [threading.Thread(target=upload_lane, args=(l,))
             for l in range(max(1, args.lanes - 4))]
    rlanes = [threading.Thread(target=repair_lane, args=(l,))
              for l in range(4)]
    for t in lanes + rlanes:
        t.start()
    for t in lanes + rlanes:
        t.join()
    storm_wall = time.time() - storm_t0

    # ---- explicit bad-block cycle while probers + slow pull continue ----
    cycle = {}
    bad = bytearray(good)
    bad[4000] ^= 0xFF
    bad[12000] ^= 0x01
    t0 = time.time()
    st, _, body = cli.req("PUT", file_path, bytes(bad))
    cycle["bad_upload_s"] = round(time.time() - t0, 3)
    cycle["bad_status"] = st
    cycle["overlap"] = {p["index"]: p["verified"]
                       for p in json.loads(body).get("pieces", [])} \
        if st == 200 else {}
    st2, _, _ = cli.req("GET", file_path)
    cycle["read_after_bad"] = st2
    for p in (fi - 1, fi):
        st3, _, _ = cli.req("PUT", "/torrents/%s/pieces/%d" % (ih0, p),
                            load_piece_blob(args.corpus, p, cm))
        if st3 != 200:
            result["errors"].append("restore p%d -> %s" % (p, st3))
    st4, _, data = cli.req("GET", file_path)
    cycle["read_after_restore"] = st4
    cycle["bytes_ok"] = data == good
    st5, _, _ = cli.req("PUT", file_path, good)
    cycle["good_reupload"] = st5

    pstop.set()
    for t in t_probes:
        t.join(timeout=10)
    t_slow.join(timeout=30)

    result["cycle"] = cycle
    result["storm_wall_s"] = round(storm_wall, 3)
    result["storm"] = {k: v for k, v in storm_stats.items() if k != "lat"}
    lats = sorted(storm_stats["lat"])
    if lats:
        result["storm"]["upload_lat_ms_p50"] = round(
            lats[len(lats) // 2] * 1000, 1)
        result["storm"]["upload_lat_ms_p99"] = round(
            lats[min(len(lats) - 1, int(len(lats) * 0.99))] * 1000, 1)
        result["storm"]["upload_lat_ms_max"] = round(max(lats) * 1000, 1)
    result["slow_status"] = slow.get("status")
    result["slow_bytes_ok"] = slow.get("data") == good
    result["slow_len"] = len(slow.get("data", b""))
    result["slow_pull_s"] = round(slow.get("end", 0) - storm_t0, 3) \
        if slow.get("end") else None
    if slow.get("exc"):
        result["errors"].append("slow pull exc %s" % slow["exc"])

    stats = {}
    for lab, _ in ep_paths:
        xs = sorted(dt for ep, st, dt in probes if ep == lab and st == 200)
        bad_probes = [(st, dt) for ep, st, dt in probes if ep == lab
                      and st != 200]
        if xs:
            stats[lab] = {
                "n": len(xs),
                "max_ms": round(max(xs) * 1000, 1),
                "p99_ms": round(xs[min(len(xs) - 1,
                                       int(len(xs) * 0.99))] * 1000, 1),
                "over_0p5s": sum(1 for x in xs if x > 0.5),
                "failures": len(bad_probes),
            }
        else:
            stats[lab] = {"n": 0, "max_ms": None, "p99_ms": None,
                          "over_0p5s": 0, "failures": len(bad_probes)}
    result["probe_stats"] = stats
    result["probe_count"] = len(probes)
    result["verdict_sla"] = all(
        v["max_ms"] is not None and v["max_ms"] < 500
        and v["failures"] == 0 and v["over_0p5s"] == 0
        for v in stats.values()) and all(v["n"] >= 10 for v in stats.values())
    result["verdict_correctness"] = (
        slow.get("status") == 200 and result["slow_bytes_ok"]
        and cycle.get("read_after_bad") == 409
        and cycle.get("read_after_restore") == 200
        and cycle.get("bytes_ok") is True
        and cycle.get("bad_status") == 200
        and all(v is False for v in cycle.get("overlap", {}).values()))
    print(json.dumps(result, indent=2))
    out = os.path.join(args.out, "sla-%s.json" % args.label)
    os.makedirs(args.out, exist_ok=True)
    with open(out, "w") as f:
        json.dump(result, f, indent=2)
    return 0 if (result["verdict_sla"]
                 and result["verdict_correctness"]
                 and not result["errors"]) else 1


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("--corpus", required=True)
    p.add_argument("--torrents", type=int, default=N_TORRENTS)
    p.add_argument("--files", type=int, default=N_FILES)
    p.set_defaults(func=prepare_cmd)

    r = sub.add_parser("run")
    r.add_argument("--corpus", required=True)
    r.add_argument("--data", required=True)
    r.add_argument("--out", default="/tmp/scale-results")
    r.add_argument("--port", type=int, default=18101)
    r.add_argument("--label", default="run")
    r.add_argument("--app-dir", default=APP_DIR)
    r.add_argument("--stagger", type=float, default=0.05)
    r.add_argument("--gap", type=float, default=0.0)
    r.set_defaults(func=run_cmd)

    s = sub.add_parser("sla")
    s.add_argument("--corpus", required=True)
    s.add_argument("--out", default="/tmp/scale-results")
    s.add_argument("--port", type=int, default=18101)
    s.add_argument("--label", default="sla")
    s.add_argument("--ih", default=None)
    s.add_argument("--target-file", type=int, default=None)
    s.add_argument("--storm-s", type=float, default=6.0)
    s.add_argument("--lanes", type=int, default=12)
    s.set_defaults(func=sla_cmd)
    args = ap.parse_args()
    return args.func(args)


def prepare_cmd(args):
    prepare(args.corpus, args.torrents, args.files)
    return 0


def run_cmd(args):
    return run(args)


def sla_cmd(args):
    return run_sla(args)


if __name__ == "__main__":
    sys.exit(main())
