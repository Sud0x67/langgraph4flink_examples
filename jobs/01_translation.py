"""uv run python jobs/01_translation.py [options]"""

import sys

from lg4flink.runner import main

if __name__ == "__main__":
    main(["translation", *sys.argv[1:]])
