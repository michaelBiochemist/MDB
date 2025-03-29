import argparse
import sys

from mikeformation import transform


def parse_args(args: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    sub_parser = parser.add_subparsers()

    parser_transform = sub_parser.add_parser("transform")
    parser_transform.set_defaults(func=transform.runner)

    return parser.parse_args(args)


def main(args: list[str]) -> None:
    args = parse_args(args)
    args.func(args)


def run() -> None:
    main(sys.argv[1:])


if __name__ == "__main__":
    run()
