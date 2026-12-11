"""Publish a pinned, optionally patched catalog checkout for reuse by other worktrees."""

import argparse
import errno
import subprocess
import tempfile
from pathlib import Path


def clone_catalog(destination, url, revision, patch):
    if (destination / ".git").is_dir():
        return

    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as staging:
        checkout = Path(staging) / "checkout"
        subprocess.run(["git", "clone", "--no-checkout", url, checkout], check=True)
        subprocess.run(["git", "checkout", "--detach", revision], cwd=checkout, check=True)
        if patch:
            subprocess.run(["git", "apply", patch.resolve()], cwd=checkout, check=True)

        # Only expose the checkout after setup succeeds, even if two worktrees clone concurrently.
        try:
            checkout.rename(destination)
        except OSError as error:
            if error.errno not in (errno.EEXIST, errno.ENOTEMPTY) or not (destination / ".git").is_dir():
                raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    parser.add_argument("url")
    parser.add_argument("revision")
    parser.add_argument("patch", nargs="?", type=Path)
    args = parser.parse_args()
    clone_catalog(args.destination, args.url, args.revision, args.patch)
