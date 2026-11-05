# CONSTANTS
from pathlib import Path
from datetime import timedelta

# REPOS = ["networkx/networkx"] # Set A: numpy, statsmodels, networkx. add the other 2 back in later
# WINDOW_START = "2026-01-01T00:00:00Z" # switch back to 2024-01-01T00:00:00Z at the end

REPOS = ["numpy/numpy", "statsmodels/statsmodels", "networkx/networkx"]
WINDOW_START = "2024-01-01T00:00:00Z"
API = "https://api.github.com"
RAW = Path("data/raw")  # landing files
DB = "packages.duckdb"
OVERLAP = timedelta(days=3)