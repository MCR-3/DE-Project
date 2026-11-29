"""Single place where DAG names are defined: change them here, nowhere else."""

FSA_DAG_ID = "fsa_landing"
FSA_DAG_DISPLAY_NAME = "FSA landing"

OFSTED_DAG_ID = "ofsted_landing"
OFSTED_DAG_DISPLAY_NAME = "Ofsted landing"

STAGING_DAG_ID = "staging_load"
STAGING_DAG_DISPLAY_NAME = "Staging load"

WAREHOUSE_DAG_ID = "warehouse_load"
WAREHOUSE_DAG_DISPLAY_NAME = "Warehouse load"

# Asset updated by staging_load when every finalize step succeeded; warehouse_load is scheduled on it.
STAGING_ASSET_NAME = "project_staging"
