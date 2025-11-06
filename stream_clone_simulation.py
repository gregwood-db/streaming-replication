"""
This script simulates the normal and failover operations of a stream cloning process.

Order of operations during regular operation:
    1. Create a shared table in the target workspace using create_shared_tables (if it does not already exist)
    2. Clone the source table to the target workspace using sync_table_versions
    3. Use copy_stream_checkpoint to copy stream checkpoints to target workspace
    4. Run update_manifest to update the target manifest with current delta version:checkpoint version mappings

Order of operations during failover:
    1. Run find_last_valid_version in the target workspace to find the last valid version of the checkpoint
    2. Get the new table reservoirId and sinkIdin the target workspace
    3. Run update_offset on the `metadata` and `offsets` files with the new reservoirId and sinkId
    4. Clean up any offsets that were invalid for the given table pair
    5. Run restore_table_to_version to restore the target table to the last valid version (if necessary)
    6. Start the stream and validate that it runs successfully
"""

import os
import time
from dotenv import load_dotenv
from databricks.sdk import WorkspaceClient
from dbx_helpers import create_shared_tables, create_warehouse
from simulation_helpers import simulate_normal_ops, simulate_failover

# Load environment variables from .env file
load_dotenv()

# Check for required environment variables
required_env_vars = [
    "SOURCE_PAT", "TARGET_PAT", "SOURCE_HOST", "TARGET_HOST",
    "TARGET_LZ_DIR", "MANIFEST_TABLE", "SOURCE_CHECKPOINT_DIR",
    "TARGET_CHECKPOINT_DIR", "SHARED_CATALOG_NAME", "RESERVOIR_TABLE_LIST",
    "SINK_TABLE_LIST"
]

missing_vars = [var for var in required_env_vars if not os.getenv(var)]
if missing_vars:
    raise ValueError(f"Missing required environment variables: {', '.join(missing_vars)}")

source_pat = os.getenv("SOURCE_PAT")
target_pat = os.getenv("TARGET_PAT")
source_host= os.getenv("SOURCE_HOST")
target_host= os.getenv("TARGET_HOST")
lz_location = os.getenv("TARGET_LZ_DIR")
manifest_table = os.getenv("MANIFEST_TABLE")
source_checkpoint_dirs = os.getenv("SOURCE_CHECKPOINT_DIR").split(",")
target_checkpoint_dirs = os.getenv("TARGET_CHECKPOINT_DIR").split(",")
shared_catalog_name = os.getenv("SHARED_CATALOG_NAME") # name of the catalog in the target workspace where tables will be shared
reservoir_table_list = os.getenv("RESERVOIR_TABLE_LIST").split(",") # full table names for stream source tables
sink_table_list = os.getenv("SINK_TABLE_LIST").split(",") # full table names for stream target tables
target_rpo = os.getenv("TARGET_RPO") # in minutes; if not set, set to 30 minutes
target_rto = os.getenv("TARGET_RTO") # in minutes; if not set, set to 30 minutes
num_replication_cycles = os.getenv("NUM_REPLICATION_CYCLES") # if not set, run indefinitely
verbose = os.getenv("VERBOSE") # if not set, False

# Initialize WorkspaceClients
w_source = WorkspaceClient(token=source_pat, host=source_host)
w_target = WorkspaceClient(token=target_pat, host=target_host)

# Create shared tables in target workspace if they do not already exist
create_shared_tables(w_source, w_target, shared_catalog_name, reservoir_table_list + sink_table_list)

# Create a warehouse for normal workspace ops
target_whid = create_warehouse(w_target)

# get RPO; if it does not exist, set to 30 minutes
if not target_rpo:
    target_rpo = 30
else:
    target_rpo = int(target_rpo)

# get RTO; if it does not exist, set to 30 minutes
if not target_rto:
    target_rto = 30
else:
    target_rto = int(target_rto)

# if num_replication_cycles is not set, run indefinitely 
if not num_replication_cycles:
    num_replication_cycles = float('inf')
else:
    num_replication_cycles = int(num_replication_cycles)

# if verbose not set, set to False 
if not verbose:
    verbose = False
else:
    verbose = True

# simulate normal operations
simulate_normal_ops(w_source, 
                    w_target, 
                    source_checkpoint_dirs, 
                    target_checkpoint_dirs, 
                    shared_catalog_name, 
                    lz_location, 
                    manifest_table, 
                    reservoir_table_list, 
                    sink_table_list, 
                    target_whid,
                    num_replication_cycles,
                    target_rpo,
                    verbose)

################################
# --- Disaster occurs here --- #
################################

# Create a warehouse for failover workspace ops
target_whid = create_warehouse(w_target)

start_time = time.perf_counter()
simulate_failover(w_target, 
                  reservoir_table_list, 
                  sink_table_list, 
                  target_checkpoint_dirs, 
                  manifest_table, 
                  target_whid)

end_time = time.perf_counter()
elapsed_time = end_time - start_time
if elapsed_time/60 > target_rto:
    print(f"Failover exceeded RTO (took {round(elapsed_time/60)} minutes).")
else:
    print(f"Failover completed successfully in {round(elapsed_time/60)} minutes (within RTO of {target_rto} minutes).")
