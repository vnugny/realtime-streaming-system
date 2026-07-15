"""Put the repo root on sys.path so `import producer`, `streaming`, `sink`
resolve when tests are run via the bare `pytest` command (which, unlike
`python -m pytest`, does not add the current directory to sys.path)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
