"""Single place where DAG names are defined: change them here, nowhere else."""

FSA_DAG_ID = "fsa_landing"
FSA_DAG_DISPLAY_NAME = "FSA landing"

OFSTED_DAG_ID = "ofsted_landing"
OFSTED_DAG_DISPLAY_NAME = "Ofsted landing"

STAGING_DAG_ID = "staging_load"
STAGING_DAG_DISPLAY_NAME = "Staging load"

WAREHOUSE_DAG_ID = "warehouse_load"
WAREHOUSE_DAG_DISPLAY_NAME = "Warehouse load"

# Airflow Assets chaining the DAGs: landing -> staging_load -> warehouse_load.
# Updated by fsa_landing when a full run is loaded into MongoDB (not by sample runs).
FSA_LANDING_ASSET_NAME = "project_landing_fsa"
# Updated by ofsted_landing when a run is loaded into MongoDB (Ofsted runs are always full).
OFSTED_LANDING_ASSET_NAME = "project_landing_ofsted"
# Updated by staging_load when every finalize step succeeded.
STAGING_ASSET_NAME = "project_staging"
