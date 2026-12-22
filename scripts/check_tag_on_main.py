import argparse
import subprocess
import sys

EXIT_ON_MAIN = 0
EXIT_NOT_ON_MAIN = 1
EXIT_UNRESOLVABLE = 2
GIT_IS_ANCESTOR = 0
GIT_IS_NOT_ANCESTOR = 1


def git(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", *args], capture_output=True, text=True, check=False)


def resolves_to_commit(ref: str) -> bool:
    return git("rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}").returncode == 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="check_tag_on_main.py",
        description="Check that the release commit is on the main branch.",
    )
    parser.add_argument("--commit", default="HEAD", help="commit to release")
    parser.add_argument("--main", default="origin/main", help="main branch ref")
    arguments = parser.parse_args(argv)
    for ref in (arguments.commit, arguments.main):
        if not resolves_to_commit(ref):
            print(f"check_tag_on_main: cannot resolve {ref}", file=sys.stderr)
            return EXIT_UNRESOLVABLE
    ancestry = git("merge-base", "--is-ancestor", arguments.commit, arguments.main)
    if ancestry.returncode == GIT_IS_ANCESTOR:
        print(f"check_tag_on_main: {arguments.commit} is on {arguments.main}")
        return EXIT_ON_MAIN
    if ancestry.returncode == GIT_IS_NOT_ANCESTOR:
        print(
            f"check_tag_on_main: {arguments.commit} is not on {arguments.main}; "
            f"release only commits of {arguments.main}",
            file=sys.stderr,
        )
        return EXIT_NOT_ON_MAIN
    print(
        f"check_tag_on_main: git merge-base failed: {ancestry.stderr.strip()}",
        file=sys.stderr,
    )
    return EXIT_UNRESOLVABLE


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
