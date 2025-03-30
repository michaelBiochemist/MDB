import argparse
import logging
import sys

from mikeformation.etl import runner as etl_runner


def configure_logging(loglevel: int | None = None) -> None:
    logger = logging.getLogger("mikeformation")
    logger.setLevel(loglevel if loglevel else logging.WARNING)

    if not logger.hasHandlers():
        formatter = logging.Formatter(
            fmt="%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s:%(funcName)s - %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S",
        )
        streamHandler = logging.StreamHandler(stream=sys.stdout)
        streamHandler.setLevel(logging.DEBUG)
        streamHandler.setFormatter(formatter)
        logger.addHandler(streamHandler)
        return


def parse_args(args: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "-v",
        "--verbose",
        dest="loglevel",
        help="set loglevel to INFO",
        action="store_const",
        const=logging.INFO,
    )
    parser.add_argument(
        "-vv",
        "--very-verbose",
        dest="loglevel",
        help="set loglevel to DEBUG",
        action="store_const",
        const=logging.DEBUG,
    )

    sub_parser = parser.add_subparsers()

    parser_etl = sub_parser.add_parser("etl")
    parser_etl.set_defaults(func=etl_runner)

    return parser.parse_args(args)


def main(args: list[str]) -> None:
    args = parse_args(args)
    configure_logging(args.loglevel)

    args.func(args)


def run() -> None:
    main(sys.argv[1:])


if __name__ == "__main__":
    run()
