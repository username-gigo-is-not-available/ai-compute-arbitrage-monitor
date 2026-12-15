import sys

from config.loader import ConfigLoader
from lakehouse.setup import run_setup

# python -m lakehouse.main <dataset>, e.g. python -m lakehouse.main compute_offers. The DAG's setup task runs it:
# a BashOperator locally, the Cloud Run python job on GCP.
if __name__ == "__main__":
    ConfigLoader().setup_logging()
    run_setup(*sys.argv[1:])
