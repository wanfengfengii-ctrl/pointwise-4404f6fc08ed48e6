"""命令行入口：python3 -m ridge_spool {demo|verify} [--quick]。"""

import argparse
import sys

from .harness_verifier import run_verify
from .harness_demo import run_demo


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="ridge_spool")
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name in ("verify", "demo"):
        p = sub.add_parser(name)
        p.add_argument("--quick", action="store_true", help="缩小负载规模用于快速回归")
        p.add_argument(
            "--payload-count",
            type=int,
            default=None,
            help="覆盖规模核验的摘要总条数（默认 200000，quick 为 20000）",
        )
        p.add_argument("--workdir", default=None, help="存储目录的父目录（默认临时目录）")
    args = parser.parse_args(argv)
    if args.cmd == "verify":
        return run_verify(quick=args.quick, count=args.payload_count, workdir=args.workdir)
    return run_demo(quick=args.quick, count=args.payload_count, workdir=args.workdir)


if __name__ == "__main__":
    sys.exit(main())
