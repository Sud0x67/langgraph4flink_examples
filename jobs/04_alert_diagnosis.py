"""uv run python jobs/04_alert_diagnosis.py [options]"""

import sys

from lg4flink.runner import main

if __name__ == "__main__":
    main(["diagnosis", *sys.argv[1:]])
