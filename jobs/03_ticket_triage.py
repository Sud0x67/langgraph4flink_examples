"""uv run python jobs/03_ticket_triage.py [options]"""

import sys

from lg4flink.runner import main

if __name__ == "__main__":
    main(["triage", *sys.argv[1:]])
