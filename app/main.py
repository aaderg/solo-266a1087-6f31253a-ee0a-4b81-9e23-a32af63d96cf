"""Entry point for the seedbox service."""

import argparse
import ctypes
import sys
import threading

from server import make_server
from storage import Store, log


def _cap_glibc_arenas():
    """Limit glibc malloc arenas on Linux.

    Thread-per-connection servers otherwise create up to 8*CPU arenas
    whose retained heaps inflate peak RSS under concurrent churn.  This is
    a best-effort, stdlib-only tuning knob; on non-glibc platforms it is a
    no-op.
    """
    if sys.platform != "linux":
        return
    try:
        libc = ctypes.CDLL("libc.so.6")
        # M_ARENA_MAX = -8
        libc.mallopt(-8, 2)
    except Exception:
        pass


def _trim_loop(interval_s=5.0):
    """Periodically return freed glibc heap pages so RSS stays bounded
    across long phases of large status/JSON churn."""
    import time
    from storage import malloc_trim
    while True:
        time.sleep(interval_s)
        try:
            malloc_trim()
        except Exception:
            pass


def main(argv=None):
    ap = argparse.ArgumentParser(description="persistent seeding and "
                                 "cross-file piece-repair HTTP service")
    ap.add_argument("--data", default="/data",
                    help="volume directory for persistent state")
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=8080)
    args = ap.parse_args(argv)

    _cap_glibc_arenas()
    store = Store(args.data)
    threading.Thread(target=_trim_loop, name="heap-trim",
                     daemon=True).start()
    srv = make_server(args.host, args.port, store)
    log("serving on %s:%d, volume at %s" % (args.host, args.port, args.data))
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
