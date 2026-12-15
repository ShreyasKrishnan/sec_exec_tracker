"""app.py — entry point for the SEC Exec Tracker Flask webapp.

Usage:
    python app.py                         # starts on port 5000, all interfaces
    python app.py --port 8080             # custom port
    python app.py --host 127.0.0.1        # localhost only

Teammates on the same network can reach it via:
    http://<your-machine-IP>:5000
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

# Ensure the project root is on sys.path (needed when launched from a different cwd)
PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from webapp import create_app


def main() -> None:
    parser = argparse.ArgumentParser(description="SEC Exec Tracker web UI")
    parser.add_argument("--host", default="0.0.0.0",
                        help="Host to bind to (default: 0.0.0.0 = all interfaces)")
    parser.add_argument("--port", type=int, default=5000,
                        help="Port to listen on (default: 5000)")
    parser.add_argument("--debug", action="store_true",
                        help="Enable Flask debug/reloader mode")
    args = parser.parse_args()

    app = create_app()

    print(f"\n  SEC Exec Tracker is running.")
    print(f"  Local  : http://localhost:{args.port}")
    if args.host == "0.0.0.0":
        import socket
        try:
            ip = socket.gethostbyname(socket.gethostname())
            print(f"  Network: http://{ip}:{args.port}")
        except OSError:
            pass
    print(f"  Press Ctrl+C to stop.\n")

    app.run(host=args.host, port=args.port, debug=args.debug)


if __name__ == "__main__":
    main()
