from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any, Dict, Sequence

from .ferment_parity import FermentParityService
from .http_api import build_http_server
from .pipeline import CellarFermentPipeline


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="baijiu-cellar-acid",
        description="Strong-aroma baijiu mud-pit yellow-water acidity aggregation and numerical alignment CLI.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    demo_p = subparsers.add_parser("demo", help="Run sample cellar alignment demo and print structured JSON.")
    demo_p.add_argument("--db", default=":memory:", help="Optional SQLite ledger path.")

    bench_p = subparsers.add_parser("bench", help="Benchmark throughput, p95 latency, and peak memory.")
    bench_p.add_argument("--items", type=int, default=320, help="Total pit readings to process.")
    bench_p.add_argument("--batches", type=int, default=4, help="Number of commit epochs.")

    fault_p = subparsers.add_parser("fault-replay", help="Run topology parity and fault containment replay.")
    fault_p.add_argument("--items", type=int, default=40, help="Synthetic pit readings count.")
    fault_p.add_argument("--cutoff-day", type=int, default=35, help="Causal fermentation-day cutoff.")

    serve_p = subparsers.add_parser("serve", help="Start stdlib ThreadingHTTPServer diagnostic API.")
    serve_p.add_argument("--host", default="0.0.0.0", help="Bind host address.")
    serve_p.add_argument("--port", type=int, default=8080, help="Bind port number.")
    serve_p.add_argument(
        "--db",
        default=os.environ.get("CELLAR_DB_PATH", ":memory:"),
        help="SQLite WAL checkpoint ledger file path.",
    )
    return parser


def execute_cli(argv: Sequence[str] | None = None) -> Tuple_Exit_Payload:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.command == "demo":
        pipe = CellarFermentPipeline(db_path=args.db)
        try:
            payload = pipe.run_demo()
        finally:
            pipe.close()
        return 0, payload

    if args.command == "bench":
        pipe = CellarFermentPipeline(":memory:")
        try:
            payload = pipe.run_benchmark(items=args.items, batches=args.batches)
        finally:
            pipe.close()
        return 0, payload

    if args.command == "fault-replay":
        parity_svc = FermentParityService()
        report = parity_svc.run_fault_replay(
            sample_count=args.items,
            cutoff_day=args.cutoff_day,
        )
        payload = report.to_dict()
        exit_code = 0 if report.all_faults_contained else 2
        return exit_code, payload

    if args.command == "serve":
        pipe = CellarFermentPipeline(db_path=args.db)
        server = build_http_server(host=args.host, port=args.port, pipeline=pipe)
        actual_host, actual_port = server.server_address
        sys.stdout.write(
            json.dumps(
                {
                    "status": "listening",
                    "host": actual_host,
                    "port": actual_port,
                    "db": args.db,
                }
            )
            + "\n"
        )
        sys.stdout.flush()
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            pipe.close()
        return 0, {"status": "stopped"}

    raise ValueError(f"Unsupported command: {args.command}")


def main(argv: Sequence[str] | None = None) -> int:
    code, payload = execute_cli(argv)
    if payload:
        sys.stdout.write(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    return code


Tuple_Exit_Payload = tuple[int, Dict[str, Any]]

if __name__ == "__main__":
    raise SystemExit(main())
