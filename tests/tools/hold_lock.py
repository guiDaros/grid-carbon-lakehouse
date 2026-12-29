"""Hold the run lock of a lake until killed: the other process of the lock tests (specs/006).

    python tests/tools/hold_lock.py <storage root> <lease seconds>

Prints its process id once it holds the lock.
"""

import os
import sys
import time

from gridcarbon.config import load_settings
from gridcarbon.lock import run_lock


def main(root: str, lease_seconds: int) -> None:
    with run_lock(root, load_settings(), lease_seconds=lease_seconds, renew_seconds=5):
        print(os.getpid(), flush=True)
        time.sleep(300)


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]))
