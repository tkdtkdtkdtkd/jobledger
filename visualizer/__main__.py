from __future__ import annotations

import argparse
import threading
import webbrowser

from visualizer.server import create_server


def main() -> None:
    parser = argparse.ArgumentParser(description="JobLedger Live Execution Visualizer")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8765, help="Bind port (default: 8765)")
    parser.add_argument("--no-open", action="store_true", help="Do not automatically open browser")
    args = parser.parse_args()

    server = create_server(host=args.host, port=args.port)
    actual_host, actual_port = server.server_address
    url = f"http://{actual_host}:{actual_port}"
    print(f"JobLedger Execution Visualizer running at {url}")
    print("Press Ctrl+C to stop.")

    if not args.no_open:
        threading.Timer(0.4, lambda: webbrowser.open(url)).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down visualizer...")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
