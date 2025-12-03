"""What's a docstring?"""

# /usr/bin/env python
import os

DEPLOYMENT_URL = os.getenv("EPIDATA_ETL_DEVELOPMENT_DEPLOYMENT_URL", "localhost")
print(DEPLOYMENT_URL)
GITHUB_ACTION = os.getenv("IN_GITHUB_ACTION", False)
print(GITHUB_ACTION)
