from databricks.sdk import WorkspaceClient
from typing import List
import time
import os
from dbx_helpers import (get_table_version, sync_table_versions, copy_stream_checkpoint, 
                         update_manifest, create_warehouse, find_last_valid_version, cleanup_invalid_checkpoints, 
                         restore_table_to_version, is_warehouse_running, create_manifest)
from streaming_helpers import update_offset, get_table_id_from_metadata, get_table_id_from_sql

def simulate_normal_ops(w_source: WorkspaceClient, 
                        w_target: WorkspaceClient, 
                        source_checkpoint_dirs: List[str], 
                        target_checkpoint_dirs: List[str], 
                        shared_catalog_name: str, 
                        lz_location: str,
                        manifest_table: str,
                        reservoir_table_list: List[str], 
                        sink_table_list: List[str],
                        target_whid: str=None,
                        num_replication_cycles=float('inf'),
                        target_rpo=30,
                        verbose=False):
    """
    Simulates the normal operations of the stream cloning process.
    """
    if not target_whid:
        target_whid = create_warehouse(w_target)

    if verbose: print("Performing initial sync of tables...")

    # Create manifest table if it doesn't already exist
    _ = create_manifest(w_target, target_whid, manifest_table, verbose=verbose)

    # Perform initial sync of tables
    for reservoir_table, sink_table, source_dir, target_dir in zip(reservoir_table_list, sink_table_list, source_checkpoint_dirs, target_checkpoint_dirs):
        
        # sync both the reservoir and sink tables from source WS to target WS
        table_versions = []
        for table in [reservoir_table, sink_table]:
            try:
                # we cannot grab this from the shared table, since shared tables do not include delta metadata
                source_metadata = w_source.tables.get(table, include_delta_metadata=True)
            except Exception as e:
                print(f"Error getting source table metadata: {e}")
                raise Exception(f"Error getting source table metadata: {e}")
            
            # Construct target table name (same catalog structure as source)
            target_table_name = f"{source_metadata.catalog_name}.{source_metadata.schema_name}.{source_metadata.name}"
            
            # Check if table exists in target; if it does, skip cloning but record version
            try:
                target_metadata = w_target.tables.get(target_table_name, include_delta_metadata=True)
                if verbose: print(f"Target table {target_table_name} already exists. Skipping initial load...")
                # Still need to record the version for manifest update
                target_version = get_table_version(w = w_target, table_metadata = target_metadata, whid = target_whid, verbose=verbose)

                if not target_version:
                    print(f"Error getting target table version from SQL: {target_table_name}")
                    raise Exception(f"Error getting target table version from SQL: {target_table_name}")

                table_versions.append(target_version)
                continue
            except Exception as e:
                if verbose: print(f"Target table {target_table_name} does not exist. Creating initial load...")

            target_creation_params = {
                "catalog_name": source_metadata.catalog_name,
                "schema_name": source_metadata.schema_name,
                "table_name": source_metadata.name}
                
            # external tables need an explicit storage location
            if source_metadata.as_dict()["table_type"] == "EXTERNAL":
                target_creation_params["target_location"] = os.path.join(lz_location, 
                target_creation_params["catalog_name"], 
                target_creation_params["schema_name"], 
                table)

            # Construct the shared table name from the shared catalog
            shared_table_name = f"{shared_catalog_name}.{source_metadata.schema_name}.{source_metadata.name}"
            source_metadata.full_name = shared_table_name
            source_metadata.catalog_name = shared_catalog_name

            # perform the table sync and record the current target version
            if verbose: print(f"Syncing table {table}...")
            sync_result = sync_table_versions(w_target, target_whid, source_metadata, target_creation_params=target_creation_params, verbose=verbose)
            if sync_result["status"] != 0:
                raise Exception(f"Error syncing table versions: {sync_result['message']}")
            
            table_versions.append(sync_result["source_version"])

        # copy the stream checkpoint from source WS to target WS
        if verbose: print(f"Copying stream checkpoint for table pair {reservoir_table} and {sink_table}...")
        chk_result = copy_stream_checkpoint(w_source, w_target, source_dir, target_dir, verbose=verbose)
        if chk_result["status"] != 0:
            raise Exception(f"Error copying stream checkpoint: {chk_result['message']}")

        # add the copied tables to the manifest
        update_result = update_manifest(w_target, 
                                        target_whid, 
                                        manifest_table, 
                                        chk_result, 
                                        reservoir_table, 
                                        sink_table, 
                                        table_versions[0], # reservoir version
                                        table_versions[1], # sink version
                                        chk_result["last_run_ms"])
        if update_result["status"] != 0:
            raise Exception(f"Error updating manifest: {update_result['message']}")

    # Main steady-state operational loop:
    #  - Clone the source table to the target workspace using sync_table_versions
    #  - Use copy_stream_checkpoint to copy stream checkpoints to target workspace
    #  - Run update_manifest to update the target manifest with current delta version:checkpoint version mappings
    cycle_count = 0
    while cycle_count < int(num_replication_cycles):

        if verbose: print(f"Starting replication cycle {cycle_count + 1}...")

        start_time = time.perf_counter()

        # check if the warehouse is running; start it if not
        if verbose: print(f"Checking if warehouse {target_whid} is running...")
        is_running = is_warehouse_running(w_target, target_whid, verbose=verbose)
        if not is_running:
            if verbose: print(f"Warehouse {target_whid} is not running. Starting it...")
            w_target.warehouses.start_and_wait(target_whid)

        for reservoir_table, sink_table, source_dir, target_dir in zip(reservoir_table_list, sink_table_list, source_checkpoint_dirs, target_checkpoint_dirs):
            
            # sync the reservoir and sink tables from source WS to target WS
            table_versions = []
            for table in [reservoir_table, sink_table]:
                if verbose: print(f"Processing table {table}...")
                try:
                    shared_table_name = f"{shared_catalog_name}.{table.split('.')[1]}.{table.split('.')[2]}"
                    source_metadata = w_target.tables.get(shared_table_name, include_delta_metadata=True)
                    target_metadata = w_target.tables.get(table, include_delta_metadata=True)
                except Exception as e:
                    print(f"Error getting metadata for table {table}: {e}")
                    break

                if verbose: print(f"Syncing table {table}...")
                sync_result = sync_table_versions(w_target, target_whid, source_metadata, target_metadata, sql_retries=3, verbose=verbose)
            
                if sync_result["status"] != 0:
                    print(f"Error syncing table versions: {sync_result['message']}")
                    break

                table_versions.append(sync_result["source_version"])

            # Skip checkpoint and manifest update if table sync failed
            if len(table_versions) != 2:
                print(f"Skipping checkpoint and manifest update due to table sync errors")
                continue

            # copy the stream checkpoint for this table pair
            if verbose: print(f"Copying stream checkpoint for table pair {reservoir_table} and {sink_table}...")
            chk_result = copy_stream_checkpoint(w_source, w_target, source_dir, target_dir, modified_after_ms=chk_result["last_run_ms"], verbose=verbose)

            if chk_result["status"] != 0:
                print(f"Error copying stream checkpoint: {chk_result['message']}")
                continue

            # update the manifest with the current delta version:checkpoint version mappings
            if verbose: print(f"Updating manifest for table pair {reservoir_table} and {sink_table}...")
            update_result = update_manifest(w_target, 
                                            target_whid, 
                                            manifest_table, 
                                            chk_result, 
                                            reservoir_table, 
                                            sink_table,
                                            table_versions[0], # reservoir version
                                            table_versions[1], # sink version
                                            chk_result["last_run_ms"],
                                            verbose=verbose)

            if update_result["status"] != 0:
                print(f"Error updating manifest: {update_result['message']}")
                continue

        end_time = time.perf_counter()
        elapsed_time = end_time - start_time
        print(f"Stream cloning completed successfully in {elapsed_time/60} minutes; waiting {round((int(target_rpo) * 60 - elapsed_time)/60)} minutes.")

        if elapsed_time < int(target_rpo) * 60:
            time.sleep(int(target_rpo) * 60 - elapsed_time)
        else:
            print(f"Cycle exceeded RPO (took {elapsed_time/60} minutes, target {target_rpo} minutes). Restarting stream cloning.")

        cycle_count += 1


def simulate_failover(w: WorkspaceClient,
                      reservoir_table_list: List[str], 
                      sink_table_list: List[str], 
                      target_checkpoint_dirs: List[str], 
                      manifest_table: str,
                      target_whid: str,
                      verbose=False):
    """
    Simulates the failover operations of the stream cloning process.
    """
    # Main failover loop:
    #  - Find valid delta versions for table pairs
    #  - Get the new table reservoirId and sinkId in the target workspace
    #  - Run update_offset on the `metadata` and `offsets` files with the new reservoirId and sinkId
    #  - Clean up any offsets that were invalid for the given table pair
    #  - Restore the target table to the last valid version (if necessary)
    for reservoir_table, sink_table, checkpoint_dir in zip(reservoir_table_list, sink_table_list, target_checkpoint_dirs):
        
        # get the valid versions for the table pair
        last_valid_versions = find_last_valid_version(w, reservoir_table, sink_table, manifest_table, target_whid, verbose=verbose)
        if last_valid_versions["status"] != 0:
            print(f"Error finding last valid version: {last_valid_versions['message']}")
            break

        # get the new table reservoirId and sinkId in the target workspace
        # try to get the table ID from the metadata first, then fallback to SQL if needed
        new_reservoir_id = get_table_id_from_metadata(w.tables.get(reservoir_table, include_delta_metadata=True))
        if not new_reservoir_id:
            new_reservoir_id = get_table_id_from_sql(w, reservoir_table, target_whid, verbose=verbose)
            if not new_reservoir_id:
                print(f"Error getting reservoir table ID from SQL: {reservoir_table}")
                continue

        new_sink_id = get_table_id_from_metadata(w.tables.get(sink_table, include_delta_metadata=True))
        if not new_sink_id:
            new_sink_id = get_table_id_from_sql(w, sink_table, target_whid, verbose=verbose)
            if not new_sink_id:
                print(f"Error getting sink table ID from SQL: {sink_table}")
                continue

        # run update_offset on the `metadata` and `offsets` files with the new reservoirId and sinkId
        for offset_id in range(0, last_valid_versions["offset"]+1):
            reservoir_status = update_offset(w, checkpoint_dir, new_reservoir_id, offset_id=offset_id)
        
        sink_status = update_offset(w, checkpoint_dir, new_sink_id)
       
        if reservoir_status["status"] != 0:
            print(f"Error updating reservoir offset: {reservoir_status['message']}")
            break
        if sink_status["status"] != 0:
            print(f"Error updating sink offset: {sink_status['message']}")
            break

        # clean up any offsets that were invalid for the given table pair
        cleanup_status = cleanup_invalid_checkpoints(w, last_valid_versions["invalid_checkpoints"], verbose=verbose)
        if cleanup_status["status"] != 0:
            print(f"Error cleaning up invalid offsets: {cleanup_status['message']}")
            break

        # restore the target table to the last valid version
        restore_status = restore_table_to_version(w, sink_table, last_valid_versions["sink_version"], target_whid, verbose=verbose)
        if restore_status["status"] != 0:
            print(f"Error restoring table to last valid version: {restore_status['message']}")
            break
