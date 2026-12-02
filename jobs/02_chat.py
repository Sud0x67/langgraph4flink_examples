"""uv run python jobs/02_chat.py [options]"""

import sys

from lg4flink.runner import main

if __name__ == "__main__":
    main(["chat", *sys.argv[1:]])
