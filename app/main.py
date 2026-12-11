"""Entry point for the seedbox service."""

import argparse
import sys

from server import make_server
from storage import Store, log


def main(argv=None):
    ap = argparse.ArgumentParser(description="persistent seeding and "
                                 "cross-file piece-repair HTTP service")
    ap.add_argument("--data", default="/data",
                    help="volume directory for persistent state")
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=8080)
    args = ap.parse_args(argv)

    store = Store(args.data)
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
