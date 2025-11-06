import time
import os
import json

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import sql as dbsql
from databricks.sdk.service.sql import Disposition
from databricks.sdk.service.sql import StatementState
from databricks.sdk.errors.platform import BadRequest
from databricks.sdk.service.sql import CreateWarehouseRequestWarehouseType
from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout
from databricks.sdk.service.sharing import (AuthenticationType, SharedDataObjectUpdate,
                                            SharedDataObjectUpdateAction, SharedDataObject,
                                            SharedDataObjectDataObjectType, SharedDataObjectStatus)
from databricks.sdk.service.catalog import Privilege, PermissionsChange, TableType

from volume_crawler import sync_volumes
from streaming_helpers import extract_reservoir_version


def get_table_version_from_metadata(table_info):
    """
    Extracts the table version from a TableInfo metadata object.
    
    The version is extracted from the delta.commitAttributes nested within 
    delta_runtime_properties_kvpairs.delta_runtime_properties.
    
    Args:
        table_info: TableInfo object containing table metadata
        
    Returns:
        int: The table version number, or None if not found
    """
    try:
        # Access the delta runtime properties
        if not hasattr(table_info, 'delta_runtime_properties_kvpairs'):
            return None
            
        delta_runtime_props = table_info.delta_runtime_properties_kvpairs
        
        if not delta_runtime_props or not hasattr(delta_runtime_props, 'delta_runtime_properties'):
            return None
            
        runtime_props_dict = delta_runtime_props.delta_runtime_properties
        
        # Get the delta.commitAttributes value (which is a JSON string)
        commit_attrs_json = runtime_props_dict.get('delta.commitAttributes')
        
        if not commit_attrs_json:
            return None
            
        # Parse the JSON string and extract the version
        commit_attrs = json.loads(commit_attrs_json)
        version = commit_attrs.get('version')
        
        return int(version) if version is not None else None
        
    except (AttributeError, KeyError, json.JSONDecodeError, ValueError, TypeError) as e:
        # Return None if any step fails
        return None


def get_table_version_from_sql(w: WorkspaceClient, table_name: str, warehouse_id: str, verbose: bool = False):
    """
    Fallback method to extract the Delta table version using SQL DESCRIBE HISTORY command.
    
    This is useful when get_table_version_from_metadata() fails because the delta metadata doesn't
    include version information.
    
    Args:
        w: WorkspaceClient - WorkspaceClient for the workspace
        table_name: str - Full name of the table (catalog.schema.table)
        warehouse_id: str - Warehouse ID to use for SQL execution
        verbose: bool - Whether to print verbose output
        
    Returns:
        int | None - The table version number if found, None otherwise
    """
    
    try:
        # Execute DESCRIBE HISTORY command with ORDER BY and LIMIT
        statement = f"SELECT version FROM (DESCRIBE HISTORY {table_name}) ORDER BY version DESC LIMIT 1"
        if verbose: print(f"Executing: {statement}")
        
        resp = w.statement_execution.execute_statement(
            warehouse_id=warehouse_id,
            statement=statement,
            wait_timeout="30s"
        )
        
        # Wait for query completion
        while resp.status.state in {StatementState.PENDING, StatementState.RUNNING}:
            resp = w.statement_execution.get_statement(resp.statement_id)
            time.sleep(0.1)
        
        if resp.status.state != StatementState.SUCCEEDED:
            if verbose:
                print(f"Query failed with state: {resp.status.state}")
            return None
        
        # Extract results
        if not resp.result or not resp.result.data_array:
            if verbose: print("No results returned from DESCRIBE HISTORY")
            return None
        
        # Get the version from the first (and only) row, first column
        row = resp.result.data_array[0]
        version = row[0]
        
        if version is None:
            if verbose:
                print("Version field is None")
            return None
        
        # Convert to int
        try:
            version_int = int(version)
            if verbose:
                print(f"Successfully extracted table version: {version_int}")
            return version_int
        except (ValueError, TypeError) as e:
            if verbose:
                print(f"Error converting version to int: {e}")
            return None
        
    except Exception as e:
        if verbose:
            print(f"Error extracting table version from SQL: {e}")
        return None


def get_table_version(w: WorkspaceClient = None,
                      table_metadata = None,
                      table_name: str = None,
                      whid: str = None,
                      verbose: bool = False):
    """
    Convenience wrapper to get table version using either metadata or SQL fallback.
    
    This function provides a flexible interface that:
    1. First tries to extract version from table metadata if provided
    2. Falls back to SQL query if metadata approach fails or only table name is provided
    3. Returns None if both methods fail
    
    Args:
        w: WorkspaceClient - WorkspaceClient for the workspace (required for SQL fallback)
        table_metadata: TableInfo object from w.tables.get() (optional)
        table_name: str - Full table name (catalog.schema.table) (optional, used for SQL fallback)
        warehouse_id: str - Warehouse ID for SQL execution (optional, used for SQL fallback)
        verbose: bool - Whether to print verbose output
        
    Returns:
        int | None - The table version number if found, None otherwise
    """
    
    version = None
    
    # if we have neither table metadata nor table name, return None
    if not table_metadata and not (table_name and whid and w):
        if verbose: print("Cannot get table version using provided parameters. Returning...")
        return version

    # Fill in missing params as necessary
    if not table_metadata and w and table_name:
        table_metadata = w.tables.get(table_name, include_delta_metadata=True)
    elif table_metadata and not table_name:
        table_name = table_metadata.full_name

    # Try metadata approach first if table_metadata is provided
    if table_metadata:
        try:
            version = get_table_version_from_metadata(table_metadata)
            if version is not None:
                if verbose: print(f"Successfully extracted version for {table_name} from metadata: {version}")
                return version
            elif verbose: print("Could not extract version from metadata, trying SQL fallback...")
        except Exception as e:
            if verbose: print(f"Error extracting version from metadata: {e}, trying SQL fallback...")
    
    # Fall back to SQL approach if metadata failed
    if table_name and w:
        if not whid:
            whid = create_warehouse(w)

        try:
            version = get_table_version_from_sql(w, table_name, whid, verbose=verbose)
            if version is not None:
                if verbose:
                    print(f"Successfully extracted version for {table_name} from SQL: {version}")
                return version
        except Exception as e:
            if verbose:
                print(f"Error extracting version from SQL: {e}")
    elif table_name and not whid:
        if verbose:
            print("Warning: table_name provided but warehouse_id is missing for SQL fallback")
    
    # Both methods failed or insufficient parameters
    if verbose:
        print("Could not extract table version using any available method")
    
    return version


def execute_sql_statement(w: WorkspaceClient, 
                          wh: str=None, 
                          statement: str=None, 
                          response_backoff: float=0.1,
                          retries: int=3,
                          retry_backoff: float=1.0,
                          verbose: bool=False):
    """
    Executes a SQL statement with retry logic.
    If no warehouse is provided, a warehouse will be created and the statement will be executed in it.
    Note that this does NOT return the result of the statement; it only returns the status of the statement.

    Args:
        w: WorkspaceClient - WorkspaceClient for the workspace
        wh: str - Warehouse ID for the workspace
        statement: str - SQL statement to execute
        response_backoff: float - Time to wait between polling for statement completion (default: 0.1s)
        retries: int - Number of retry attempts on failure (default: 3)
        retry_backoff: float - Initial backoff time between retries in seconds, uses exponential backoff (default: 1.0s)
        verbose: bool - Whether to print verbose output

    Returns:
        dict - {"status": int, "message": str}
    """

    if not statement:
        return {"status": 0, "message": "No statement provided."}
    
    if not wh:
        try:
            wh = create_warehouse(w)
        except Exception as e:
            return {"status": 1, "message": f"No warehouse provided and error creating warehouse: {e}"}

    last_error = None
    
    for attempt in range(retries + 1):  # +1 because we want retries in addition to the initial attempt
        try:
            if attempt > 0 and verbose:
                print(f"Retry attempt {attempt}/{retries} for statement: {statement[:100]}...")
            
            resp = w.statement_execution.execute_statement(warehouse_id=wh,
                                                          wait_timeout="0s",
                                                          on_wait_timeout=ExecuteStatementRequestOnWaitTimeout("CONTINUE"),
                                                          disposition=Disposition("EXTERNAL_LINKS"),
                                                          statement=statement)

            while resp.status.state in {StatementState.PENDING, StatementState.RUNNING}:
                resp = w.statement_execution.get_statement(resp.statement_id)
                time.sleep(response_backoff)

            if resp.status.state != StatementState.SUCCEEDED:
                error_msg = f"Statement {statement} failed; please see warehouse logs for details."
                last_error = error_msg
                
                # If we have retries left, wait and retry
                if attempt < retries:
                    backoff_time = retry_backoff * (2 ** attempt)  # Exponential backoff
                    if verbose:
                        print(f"Statement failed, retrying in {backoff_time}s...")
                    time.sleep(backoff_time)
                    continue
                else:
                    return {"status": 1, "message": error_msg}
            else:
                if attempt > 0 and verbose:
                    print(f"Statement succeeded on retry attempt {attempt}")
                return {"status": 0, "message": f"Statement {statement} succeeded."}

        except Exception as e:
            last_error = f"Error running statement {statement}: {e}"
            
            # If we have retries left, wait and retry
            if attempt < retries:
                backoff_time = retry_backoff * (2 ** attempt)  # Exponential backoff
                if verbose:
                    print(f"Exception occurred: {e}, retrying in {backoff_time}s...")
                time.sleep(backoff_time)
                continue
            else:
                return {"status": 1, "message": last_error}
    
    # Should not reach here, but just in case
    return {"status": 1, "message": last_error or "Unknown error occurred"}


def sync_table_versions(w=None,
                        target_sql_warehouse=None,
                        source_metadata=None,
                        target_metadata=None,
                        target_creation_params=None,
                        sql_retries: int = 3,
                        verbose=False):
    """
    Incrementally clones a target table to a source table's current version. 
    If the target table already exists, provide target_metadata; otherwise provide creation parameters in target_creation_params.
    
    Structure of target_creation_params: {"catalog_name": str, "schema_name": str, "table_name": str}

    Args:
        w: WorkspaceClient - WorkspaceClient for the target workspace
        shared_table_name: str - Name of share in target workspace
        target_sql_warehouse: str - Warehouse ID for the target workspace
        source_metadata: dbsql.Table - Metadata of the source table (from w.tables.get)
        target_metadata: dbsql.Table - Metadata of the target table (from w.tables.get)
        target_creation_params: dict - Parameters for creating the target table (required if target_metadata is not provided)
        verbose: bool - Whether to print verbose output

    Returns:
        dict - {"status": int, "message": str, "source_version": int, "target_version": int}
    """

    if not w:
        return {"status": 1, "message": "WorkspaceClient is required.", "source_version": None, "target_version": None}
    elif not source_metadata:
        return {"status": 1, "message": "Source table metadata is required.", "source_version": None, "target_version": None}

    source_version = get_table_version(w = w, table_metadata = source_metadata, whid = target_sql_warehouse, verbose=verbose)
    source_table_name = source_metadata.full_name

    if target_metadata:
        try:
            # Construct full table name from metadata
            table_name = target_metadata.full_name
            table_type = target_metadata.table_type
            target_version = get_table_version(w = w, table_metadata = target_metadata, whid = target_sql_warehouse, verbose=verbose)
            target_location = target_metadata.as_dict()["properties"].get("delta.storage_location")
        except Exception as e:
            return {"status": 1, "message": f"Error getting target metadata: {e}", "source_version": None, "target_version": None}
    else:
        try:
            table_type = source_metadata.as_dict()["table_type"]
            target_version=-1
            table_name="{}.{}.{}".format(target_creation_params["catalog_name"], target_creation_params["schema_name"], target_creation_params["table_name"])
            target_location=target_creation_params.get("target_location", None)
        except Exception as e:
            return {"status": 1, "message": f"Error forming target creation parameters: {e}", "source_version": None, "target_version": None}

        if table_type in [TableType.MANAGED, "MANAGED"]:
            target_location=None
        else:
            if not target_location:
                return {"status": 1, "message": "Target location is required for EXTERNAL tables that do not yet exist.", "source_version": None, "target_version": None}

    if source_version == target_version:
        return {"status": 0, "message": "Source and target tables versions are already equal.", "source_version": source_version, "target_version": target_version}
    elif target_version > source_version:
        return {"status": 1, "message": "Target version is greater than source version. Please check source and target tables.", "source_version": source_version, "target_version": target_version}
    elif table_type not in ["EXTERNAL", "MANAGED", TableType.MANAGED, TableType.EXTERNAL]:
        return {"status": 1, "message": f"Table must be either MANAGED or EXTERNAL; received {table_type}.", "source_version": source_version, "target_version": target_version}

    if verbose: print(f"Cloning table {table_name} from version {target_version} to {source_version}...")        

    for v in range(target_version, source_version):
        if table_type in [TableType.EXTERNAL, "EXTERNAL"]:
            sql_string = f"CREATE OR REPLACE TABLE {table_name} DEEP CLONE {source_table_name} LOCATION {target_location} VERSION AS OF {v+1}"
        elif table_type in [TableType.MANAGED, "MANAGED"]:
            sql_string = f"CREATE OR REPLACE TABLE {table_name} DEEP CLONE {source_table_name} VERSION AS OF {v+1}"
        else:
            return {"status": 1, "message": f"Table must be either MANAGED or EXTERNAL; received {table_type}."}

        if verbose: print(f"Cloning version {v+1}...")
        
        status = execute_sql_statement(w, target_sql_warehouse, sql_string, retries=sql_retries)
        if status["status"] != 0:
            return {"status": 1, "message": f"Error cloning version {v+1}; execute_sql_statement returned {status['message']}", "source_version": source_version, "target_version": v}
        else:
            if verbose: print("Cloning succeeded.")

    return {"status": 0, "message": "Cloning completed successfully.", "source_version": source_version, "target_version": target_version}


def restore_table_to_version(w: WorkspaceClient,
                             table_name: str,
                             target_version: int,
                             wh: str = None,
                             verbose: bool = False):
    """
    Convenience function to restore a table to a specific version using the RESTORE TABLE command.
    If the current version of the table and the target version match, the function returns without performing any operation.
    
    Args:
        w: WorkspaceClient - WorkspaceClient for the workspace
        table_name: str - Full name of the table to restore
        target_version: int - Target delta version to restore to
        wh: str - Warehouse ID for the workspace (optional, will create one if not provided)
        verbose: bool - Whether to print verbose output
        
    Returns:
        dict - {"status": int, "message": str, "current_version": int, "target_version": int}
    """
    
    if target_version is None or target_version < 0:
        return {"status": 1, "message": "Valid target version is required.", "current_version": None, "target_version": target_version}
    
    # Get current version of the table
    try:
        table_metadata = w.tables.get(table_name, include_delta_metadata=True)
        current_version = get_table_version_from_metadata(table_metadata)
    except Exception as e:
        return {"status": 1, "message": f"Error getting table metadata for {table_name}: {e}", "current_version": None, "target_version": target_version}
    
    # Check if current version matches target version
    if current_version == target_version:
        if verbose:
            print(f"Table {table_name} is already at version {target_version}. No restore needed.")
        return {"status": 0, "message": f"Table {table_name} is already at version {target_version}.", "current_version": current_version, "target_version": target_version}
    
    # Execute RESTORE command
    if verbose:
        print(f"Restoring table {table_name} from version {current_version} to version {target_version}...")
    
    sql_string = f"RESTORE TABLE {table_name} TO VERSION AS OF {target_version}"
    
    status = execute_sql_statement(w, wh, sql_string)
    
    if status["status"] != 0:
        return {"status": 1, "message": f"Error restoring table {table_name} to version {target_version}: {status['message']}", "current_version": current_version, "target_version": target_version}
    
    if verbose:
        print(f"Successfully restored table {table_name} to version {target_version}.")
    
    return {"status": 0, "message": f"Successfully restored table {table_name} to version {target_version}.", "current_version": current_version, "target_version": target_version}


def create_warehouse(w: WorkspaceClient, warehouse_size: str="Small", wh_type=CreateWarehouseRequestWarehouseType("PRO")):
    """
    Convenience function to create a warehouse.
    """
    try:
        wh = w.warehouses.create(name=f'sdk-{time.time_ns()}',
                                 cluster_size=warehouse_size,
                                 max_num_clusters=1,
                                 auto_stop_mins=10,
                                 warehouse_type=wh_type,
                                 enable_serverless_compute=True,
                                 tags=dbsql.EndpointTags(
                                    custom_tags=[dbsql.EndpointTagPair(key="Owner", value="dr-sync-tool")])).result()
        return wh.id  # Return just the ID string, not the entire object
    except Exception as e:
        print(f"Error creating warehouse: {e}")
        return None


def is_warehouse_running(w: WorkspaceClient, warehouse_id: str, verbose: bool = False):
    """
    Checks if a warehouse is actively running.
    
    Args:
        w: WorkspaceClient - WorkspaceClient for the workspace
        warehouse_id: str - The warehouse ID to check
        verbose: bool - Whether to print verbose output
        
    Returns:
        bool: True if the warehouse is running, False otherwise
    """
    try:
        warehouse = w.warehouses.get(warehouse_id)
        
        # Check if the warehouse state indicates it's running
        # Valid states: RUNNING, STARTING, STOPPED, STOPPING, DELETED, DELETING
        if hasattr(warehouse, 'state'):
            is_running = warehouse.state.value == 'RUNNING'
            if verbose:
                print(f"Warehouse {warehouse_id} state: {warehouse.state.value}")
            return is_running
        else:
            if verbose:
                print(f"Could not determine state for warehouse {warehouse_id}")
            return False
            
    except Exception as e:
        if verbose:
            print(f"Error checking warehouse {warehouse_id}: {e}")
        return False


def copy_stream_checkpoint(w_source: WorkspaceClient, 
                           w_target: WorkspaceClient, 
                           source_checkpoint_dir: str, 
                           target_checkpoint_dir: str,
                           modified_after_ms: int=None,
                           verbose: bool = False):
    """
    Copies a stream checkpoint from the source workspace to the target workspace.
    Directories must be UC volumes and must already exist in the source and target workspaces.

    Args:
        w_source: WorkspaceClient - WorkspaceClient for the source workspace
        w_target: WorkspaceClient - WorkspaceClient for the target workspace
        source_checkpoint_dir: str - Path to the source checkpoint directory
        target_checkpoint_dir: str - Path to the target checkpoint directory
    """

    # test validity of source and target checkpoints; target may not exist (will be created)
    try:
        w_source.files.get_directory_metadata(source_checkpoint_dir)
    except Exception as e:
        if verbose: print(f"Error getting source checkpoint directory: {e}")
        return {"status": 1, "message": f"Error getting source checkpoint directory: {e}"}

    try:
        w_target.files.create_directory(target_checkpoint_dir)
    except Exception as e:
        if verbose: print(f"Error creating target checkpoint directory: {e}")

    try:
        updated_files = sync_volumes(w_source, w_target, source_checkpoint_dir, target_checkpoint_dir, modified_after_ms=modified_after_ms)
        # Pass through all fields from sync_volumes (including last_run_ms) and add status/message/base_path
        result = {
            "status": 0,
            "message": "Checkpoint copied successfully",
            "base_path": target_checkpoint_dir  # Add base path for constructing full checkpoint paths
        }
        result.update(updated_files)
        return result
    except Exception as e:
        if verbose: print(f"Error syncing volumes: {e}")
        return {"status": 1, "message": f"Error syncing volumes: {e}"}


def create_shared_tables(w_source: WorkspaceClient, 
                         w_target: WorkspaceClient,
                         shared_catalog_name: str, 
                         shared_table_list: list[str],
                         recipient_name: str="dr_automation_recipient",
                         drop_existing: bool=False,
                         verbose: bool = True):
    """
    Creates a shared catalog in the target workspace containing tables in shared_table_list.
    If drop_existing is True, the shared catalog will be dropped and recreated if it already exists.

    Args:
        w_source: WorkspaceClient - WorkspaceClient for the source workspace
        w_target: WorkspaceClient - WorkspaceClient for the target workspace
        shared_catalog_name: str - Name of the shared catalog to create
        shared_table_list: list[str] - List of tables to share; full names only
        recipient_name: str - Name of the recipient to create
        drop_existing: bool - Whether to drop the existing shared catalog if it already exists
    """

    # Get the current metastore assignment for each workspace
    source_metastore_assignment = w_source.metastores.current()
    target_metastore_assignment = w_target.metastores.current()
    
    # Get the actual metastore objects to access global_metastore_id
    source_metastore = w_source.metastores.get(source_metastore_assignment.metastore_id)
    target_metastore = w_target.metastores.get(target_metastore_assignment.metastore_id)
    
    source_metastore_id = source_metastore.global_metastore_id
    target_metastore_id = target_metastore.global_metastore_id
    
    if verbose:
        print(f"Source metastore ID: {source_metastore_id}")
        print(f"Target metastore ID: {target_metastore_id}")

    # try to create the target workspace as adelta sharing recipient in the source workspace
    try:
        if verbose: print(f"Creating recipient with id {target_metastore_id}...")
        recipient = w_source.recipients.create(name=recipient_name,
                                            authentication_type=AuthenticationType.DATABRICKS,
                                            data_recipient_global_metastore_id=target_metastore_id)
    except BadRequest:
        try:
            recipient = [r for r in w_source.recipients.list() if r.data_recipient_global_metastore_id == target_metastore_id][0]
            if verbose: print(f"Recipient with id {target_metastore_id} already exists. Skipping creation...")
        except IndexError:
            if verbose: print(f"Recipient with id {target_metastore_id} could not be created. Please validate the id and create it manually.")

    # get remote provider name; it may or may not be the same as local_metastore_id
    try:
        remote_provider_name = [p.name for p in w_target.providers.list() if
                                p.data_provider_global_metastore_id == source_metastore_id][0]
    except IndexError:
        if verbose: print("Provider could not be found in target workspace; please check that it was created.")
        raise Exception(f"Provider with metastore id {source_metastore_id} not found in target workspace. Cannot create shared catalog.")

    # create the shared catalog and update permissions
    if verbose: print(f"Creating shared catalog {shared_catalog_name}...")
    try:
        share = w_source.shares.create(name=shared_catalog_name)
        share_name = share.name
    except BadRequest:
        if verbose: print(f"Share {shared_catalog_name} already exists. Skipping creation...")
        share_name = shared_catalog_name

    try:
        _ = w_source.shares.update_permissions(share_name,
                                               changes=[PermissionsChange(add=[Privilege.SELECT],
                                                                          principal=recipient.name)])
    except BadRequest:
        if verbose: print(f"Could not update permissions for share {share_name}.")

    # remove tables already in the share, as this will cause a BadRequest error
    try:
        share_info = w_source.shares.get(share_name, include_shared_data=True)
        existing_tables = [t.name for t in share_info.objects]
        shared_table_list = [table for table in shared_table_list if table not in existing_tables]
        removed_tables = [table for table in shared_table_list if table in existing_tables]
        if removed_tables: print(f"Removed following tables from share {share_name} because they already exist: {removed_tables}")
    except Exception as e:
        if verbose: print(f"Error getting existing tables in share {share_name}: {e}")

    # build the updates object for all tables to be shared
    updates = [SharedDataObjectUpdate(action=SharedDataObjectUpdateAction.ADD,
                               data_object=SharedDataObject(name=table,
                                                            data_object_type=SharedDataObjectDataObjectType.TABLE,
                                                            status=SharedDataObjectStatus.ACTIVE))
                for table in shared_table_list]

    # update the share
    if updates:
        try:
            _ = w_source.shares.update(share_name, updates=updates)
        except Exception as e:
            if verbose: 
                print(f"Error updating share {share_name}: {e}")
                print("Skipping share update...")

    # create the shared catalog in the target workspace
    try:
        _ = w_target.catalogs.create(name=shared_catalog_name, provider_name=remote_provider_name, share_name=share_name)
        if verbose: print(f"Shared catalog {shared_catalog_name} created successfully.")
    except BadRequest:
        if not drop_existing:
            if verbose: print(f"Shared catalog {shared_catalog_name} already exists. Skipping creation.")
        else:
            if verbose: print(f"Shared catalog {shared_catalog_name} already exists. Dropping and recreating...")
            _ = w_target.catalogs.delete(shared_catalog_name)

            try: 
                _ = w_target.catalogs.create(name=shared_catalog_name, provider_name=remote_provider_name, share_name=share_name)
                if verbose: print(f"Shared catalog {shared_catalog_name} recreated successfully.")
            except Exception as e:
                if verbose: print(f"Error recreating shared catalog {shared_catalog_name}: {e}")
                

def create_manifest(w: WorkspaceClient, 
                    wh_id: str, 
                    manifest_table: str, 
                    verbose: bool = False):
    """
    Creates the manifest table if it doesn't already exist.
    """
    try:
        w.tables.get(manifest_table)
    except Exception as e:
        if verbose: print(f"Could not get manifest table {manifest_table}. Attempting to create it...")
        try:
            sql_string = f"CREATE TABLE {manifest_table} (reservoir_table STRING, sink_table STRING, reservoir_version INT, sink_version INT, checkpoint_path STRING, timestamp BIGINT)"
            status = execute_sql_statement(w, wh_id, sql_string)
            if status["status"] != 0:
                if verbose: print(f"Error creating manifest table: {status['message']}")
                return {"status": 1, "message": f"Error creating manifest table: {status['message']}"}
            else:
                if verbose: print(f"Manifest table {manifest_table} created successfully.")
        except Exception as e:
            print(f"Error creating manifest table: {e}")
            return {"status": 1, "message": f"Error creating manifest table: {e}"}

    return {"status": 0, "message": "Manifest table created successfully."}


def update_manifest(w: WorkspaceClient, 
                    wh_id: str, 
                    manifest_table: str, 
                    updated_files: dict, 
                    reservoir_table: str,
                    sink_table: str,
                    reservoir_version: int,
                    sink_version: int,
                    ts: int,
                    verbose: bool = False):
    """
    Updates the manifest table with the current delta version:checkpoint version mappings.

    Args:
        w: WorkspaceClient - WorkspaceClient for the workspace
        wh_id: str - Warehouse ID for the workspace
        manifest_table: str - Name of the manifest table (fully qualified, including catalog and schema)
        updated_files: dict - Dictionary of updated files from sync_volumes
        reservoir_table: str - Full name of the reservoir table being replicated
        sink_table: str - Full name of the sink table being replicated
        reservoir_version: int - Current delta version of the reservoir table being updated
        sink_version: int - Current delta version of the sink table being updated
        ts: int - timestamp of the checkpoint (output from copy_stream_checkpoint)
        verbose: bool - Whether to print verbose output

    Returns:
        dict - {"status": int, "message": str}
    """
    
    if verbose: print(f"Updating manifest with updated files: {updated_files}")

    # Ensure manifest_table is fully qualified (catalog.schema.table)
    if manifest_table.count('.') < 2:
        # If not fully qualified, use the reservoir table's catalog and schema
        reservoir_parts = reservoir_table.split('.')
        if len(reservoir_parts) >= 2:
            catalog = reservoir_parts[0]
            schema = reservoir_parts[1]
            manifest_table = f"{catalog}.{schema}.{manifest_table}"
        else:
            return {"status": 1, "message": f"Manifest table must be fully qualified (catalog.schema.table) or reservoir table must be fully qualified"}

    try:
        w.tables.get(manifest_table)
    except Exception as e:
        if verbose: print(f"Could not get manifest table {manifest_table}. Attempting to create it...")
        try:
            sql_string = f"CREATE TABLE {manifest_table} (reservoir_table STRING, sink_table STRING, reservoir_version INT, sink_version INT, checkpoint_path STRING, timestamp INT)"
            status = execute_sql_statement(w, wh_id, sql_string)
            if status["status"] != 0:
                if verbose: print(f"Error creating manifest table: {status['message']}")
                return {"status": 1, "message": f"Error creating manifest table: {status['message']}"}
            else:
                if verbose: print(f"Manifest table {manifest_table} created successfully.")
        except Exception as e:
            if verbose: print(f"Error creating manifest table: {e}")
            return {"status": 1, "message": f"Error creating manifest table: {e}"}

    for file in updated_files["uploaded_files"]:
        if ("offsets" not in file) and ("metadata" not in file):
            continue

        full_path = os.path.join(updated_files["base_path"], file)
        sql_string = f"INSERT INTO {manifest_table} (reservoir_table, sink_table, reservoir_version, sink_version, checkpoint_path, timestamp) VALUES ('{reservoir_table}', '{sink_table}', {reservoir_version}, {sink_version}, '{full_path}', {ts})"

        try:
            status = execute_sql_statement(w, wh_id, sql_string)
            if status["status"] != 0:
                if verbose: print(f"Error updating manifest: {status['message']}")
        except Exception as e:
            if verbose: print(f"Error updating manifest: {e}")

    return {"status": 0, "message": "Manifest updated successfully."}


def validate_table_version(w: WorkspaceClient, table_name: str, expected_version: int, verbose: bool = False):
    """
    Convenience function to validate that a table's current version matches the expected version.
    
    Args:
        w: WorkspaceClient - WorkspaceClient for the workspace
        table_name: str - Full name of the table to validate
        expected_version: int - Expected delta version
        
    Returns:
        bool - True if version matches, False otherwise
    """
    try:
        table_metadata = w.tables.get(table_name, include_delta_metadata=True)
        current_version = get_table_version_from_metadata(table_metadata)
        return current_version == expected_version
    except Exception as e:
        if verbose: print(f"Error validating table {table_name}: {e}")
        return False


def find_last_valid_version(w: WorkspaceClient, 
                            reservoir_table: str, 
                            sink_table: str,
                            manifest_table: str, 
                            wh_id: str = None,
                            verbose: bool = False):
    """
    Finds the latest valid version of a reservoir/sink table pair by validating checkpoint data.
    
    This function:
    1. Queries the manifest table for all checkpoints of the given table pair
    2. Starting from the highest offset checkpoint, validates:
       - The checkpoint file's reservoirVersion matches the manifest's reservoir_version
       - The actual table versions match the expected versions from the manifest
    3. Returns the first (most recent) validated checkpoint
    
    Args:
        w: WorkspaceClient - WorkspaceClient for the workspace
        reservoir_table: str - Full name of the reservoir table
        sink_table: str - Full name of the sink table
        manifest_table: str - Full name of the manifest table
        wh_id: str - Warehouse ID for SQL queries (optional)
        verbose: bool - Whether to print verbose output

    Returns:
        dict - {
            "status": int,
            "message": str,
            "reservoir_table": str,
            "sink_table": str,
            "reservoir_version": int,
            "sink_version": int,
            "checkpoint_path": str,
            "offset": int,
            "invalid_checkpoints": list[dict] - List of checkpoints that failed validation
        }
    """
    
    # Query manifest table for all checkpoints of this table pair
    query = f"""
        SELECT reservoir_table, sink_table, reservoir_version, sink_version, checkpoint_path, timestamp
        FROM {manifest_table}
        WHERE reservoir_table = '{reservoir_table}' AND sink_table = '{sink_table}'
        ORDER BY timestamp DESC
    """
    
    try:
        if not wh_id:
            wh = create_warehouse(w)
            if not wh:
                if verbose: print("Could not create warehouse for query execution")
                return {"status": 1, "message": "Could not create warehouse for query execution", "reservoir_table": reservoir_table, "sink_table": sink_table, "reservoir_version": None, "sink_version": None, "checkpoint_path": None, "offset": None, "invalid_checkpoints": []}
            wh_id = wh.id
            
        resp = w.statement_execution.execute_statement(
            warehouse_id=wh_id,
            statement=query,
            wait_timeout="30s")
        
        # Wait for query completion
        while resp.status.state in {StatementState.PENDING, StatementState.RUNNING}:
            resp = w.statement_execution.get_statement(resp.statement_id)
            time.sleep(0.1)
            
        if resp.status.state != StatementState.SUCCEEDED:
            if verbose: print(f"Query failed: {resp.status.state}")
            return {"status": 1, "message": f"Query failed: {resp.status.state}", "reservoir_table": reservoir_table, "sink_table": sink_table, "reservoir_version": None, "sink_version": None, "checkpoint_path": None, "offset": None, "invalid_checkpoints": []}
            
        # Extract results
        if not resp.result or not resp.result.data_array:
            if verbose: print("No checkpoints found in manifest table for the given table pair")
            return {"status": 1, "message": "No checkpoints found in manifest table for the given table pair", "reservoir_table": reservoir_table, "sink_table": sink_table, "reservoir_version": None, "sink_version": None, "checkpoint_path": None, "offset": None, "invalid_checkpoints": []}
            
        checkpoints = []
        for row in resp.result.data_array:
            checkpoints.append({
                "reservoir_table": row[0],
                "sink_table": row[1],
                "reservoir_version": int(row[2]) if row[2] else None,
                "sink_version": int(row[3]) if row[3] else None,
                "checkpoint_path": row[4],
                "timestamp": int(row[5]) if row[5] else None
            })
            
    except Exception as e:
        if verbose: print(f"Error querying manifest table: {e}")
        return {
            "status": 1,
            "message": f"Error querying manifest table: {e}",
            "reservoir_table": reservoir_table,
            "sink_table": sink_table,
            "reservoir_version": None,
            "sink_version": None,
            "checkpoint_path": None,
            "offset": None,
            "invalid_checkpoints": []
        }
    
    # Group by offset and sort by offset descending
    checkpoint_map = {}
    for checkpoint in checkpoints:
        path = checkpoint["checkpoint_path"]
        # Extract offset number from path (last component)
        try:
            offset = int(os.path.basename(path))
            if offset not in checkpoint_map:
                checkpoint_map[offset] = []
            checkpoint_map[offset].append(checkpoint)
        except (ValueError, AttributeError):
            if verbose: print(f"Warning: Could not extract offset from path: {path}")
            continue
    
    # Sort offsets in descending order
    sorted_offsets = sorted(checkpoint_map.keys(), reverse=True)
    
    if not sorted_offsets:
        if verbose: print("No valid checkpoint paths found in manifest")
        return {
            "status": 1,
            "message": "No valid checkpoint paths found in manifest",
            "reservoir_table": reservoir_table,
            "sink_table": sink_table,
            "reservoir_version": None,
            "sink_version": None,
            "checkpoint_path": None,
            "offset": None,
            "invalid_checkpoints": []
        }
    
    # Track invalid checkpoints for cleanup
    invalid_checkpoints = []
    
    # Iterate through checkpoints from highest to lowest offset
    for offset in sorted_offsets:
        # Get the most recent checkpoint at this offset (by timestamp)
        checkpoints_at_offset = sorted(checkpoint_map[offset], key=lambda x: x["timestamp"], reverse=True)
        checkpoint = checkpoints_at_offset[0]
        
        checkpoint_path = checkpoint["checkpoint_path"]
        manifest_reservoir_version = checkpoint["reservoir_version"]
        manifest_sink_version = checkpoint["sink_version"]
        
        if verbose: print(f"Validating checkpoint at offset {offset}: {checkpoint_path}")
        
        # Read and parse checkpoint file
        try:
            # Read the checkpoint file from volumes (as bytes)
            checkpoint_content = w.files.download(checkpoint_path).contents.read()
            
            # Extract reservoirVersion using the helper function
            reservoir_version_str = extract_reservoir_version(checkpoint_content)
            
            if reservoir_version_str is None:
                reason = "Missing reservoirVersion field in checkpoint file"
                print(f"Warning: {reason}: {checkpoint_path}")
                invalid_checkpoints.append({
                    "offset": offset,
                    "checkpoint_path": checkpoint_path,
                    "reason": reason
                })
                continue
            
            try:
                checkpoint_reservoir_version = int(reservoir_version_str)
            except (ValueError, TypeError):
                reason = f"Invalid reservoirVersion: {reservoir_version_str}"
                if verbose: print(f"Warning: {reason} in checkpoint file {checkpoint_path}")
                invalid_checkpoints.append({
                    "offset": offset,
                    "checkpoint_path": checkpoint_path,
                    "reason": reason
                })
                continue
                
        except Exception as e:
            if verbose: print(f"Error reading checkpoint file {checkpoint_path}: {e}")
            raise Exception(f"Could not read checkpoint file: {e}")
        
        # Validate checkpoint reservoirVersion matches manifest
        if checkpoint_reservoir_version != manifest_reservoir_version:
            reason = f"Checkpoint reservoirVersion ({checkpoint_reservoir_version}) does not match manifest ({manifest_reservoir_version})"
            if verbose: print(f"Warning: {reason}")
            invalid_checkpoints.append({
                "offset": offset,
                "checkpoint_path": checkpoint_path,
                "reason": reason
            })
            continue
        
        # Validate actual table versions match expected versions
        reservoir_valid = validate_table_version(w, reservoir_table, manifest_reservoir_version)
        if not reservoir_valid:
            reason = f"Reservoir table {reservoir_table} version does not match expected version {manifest_reservoir_version}"
            if verbose: print(f"Warning: {reason}")
            invalid_checkpoints.append({
                "offset": offset,
                "checkpoint_path": checkpoint_path,
                "reason": reason
            })
            continue
            
        sink_valid = validate_table_version(w, sink_table, manifest_sink_version)
        if not sink_valid:
            reason = f"Sink table {sink_table} version does not match expected version {manifest_sink_version}"
            if verbose: print(f"Warning: {reason}")
            invalid_checkpoints.append({
                "offset": offset,
                "checkpoint_path": checkpoint_path,
                "reason": reason
            })
            continue
        
        # All validations passed
        if verbose: print(f"Successfully validated checkpoint at offset {offset}")
        return {
            "status": 0,
            "message": f"Successfully validated checkpoint at offset {offset}",
            "reservoir_table": reservoir_table,
            "sink_table": sink_table,
            "reservoir_version": manifest_reservoir_version,
            "sink_version": manifest_sink_version,
            "checkpoint_path": checkpoint_path,
            "offset": offset,
            "invalid_checkpoints": invalid_checkpoints
        }
    
    # All checkpoints failed validation
    if verbose: print(f"Warning: Could not validate any checkpoints for {reservoir_table} -> {sink_table}")
    return {
        "status": 1,
        "message": "All checkpoints failed validation",
        "reservoir_table": reservoir_table,
        "sink_table": sink_table,
        "reservoir_version": None,
        "sink_version": None,
        "checkpoint_path": None,
        "offset": None,
        "invalid_checkpoints": invalid_checkpoints
    }


def cleanup_invalid_checkpoints(w: WorkspaceClient, invalid_checkpoints: list[dict], verbose: bool = False):
    """
    Deletes invalid checkpoint files from UC volumes.
    
    This function removes checkpoint offset files that failed validation to prevent them
    from interfering with streaming operations in the target workspace.
    
    Args:
        w: WorkspaceClient - WorkspaceClient for the workspace (target)
        invalid_checkpoints: list[dict] - List of invalid checkpoints from find_last_valid_version
                                          Each dict contains: offset, checkpoint_path, reason
        verbose: bool - Whether to print detailed progress information
        
    Returns:
        dict - {
            "status": int,
            "message": str,
            "deleted_files": list[str] - List of successfully deleted checkpoint paths,
            "failed_deletions": list[dict] - List of failed deletions with path and error
        }
    """
    
    if not invalid_checkpoints:
        return {
            "status": 0,
            "message": "No invalid checkpoints to clean up",
            "deleted_files": [],
            "failed_deletions": []
        }
    
    deleted_files = []
    failed_deletions = []
    
    for checkpoint in invalid_checkpoints:
        checkpoint_path = checkpoint.get("checkpoint_path")
        offset = checkpoint.get("offset")
        reason = checkpoint.get("reason", "Unknown reason")
        
        if not checkpoint_path:
            if verbose: print(f"Warning: Invalid checkpoint entry missing checkpoint_path: {checkpoint}")
            continue
        
        if verbose:
            print(f"Attempting to delete checkpoint at offset {offset}: {checkpoint_path}")
            print(f"  Reason: {reason}")
        
        try:
            # Delete the checkpoint files - must be done for /offsets AND /commits
            w.files.delete(checkpoint_path)
            w.files.delete(checkpoint_path.replace("/offsets", "/commits"))
            deleted_files.append(checkpoint_path)
            deleted_files.append(checkpoint_path.replace("/offsets", "/commits"))
            if verbose: print(f"  Successfully deleted: {checkpoint_path} and {checkpoint_path.replace('/offsets', '/commits')}")
        except Exception as e:
            error_msg = f"Failed to delete {checkpoint_path}: {e}"
            if verbose: print(f"  Error: {error_msg}")
            failed_deletions.append({
                "checkpoint_path": checkpoint_path,
                "offset": offset,
                "error": str(e),
                "reason": reason
            })
    
    # Prepare return message
    total_attempted = len(invalid_checkpoints)
    success_count = len(deleted_files)
    failure_count = len(failed_deletions)
    
    if failure_count == 0:
        status = 0
        message = f"Successfully deleted all {success_count} invalid checkpoint files"
    elif success_count == 0:
        status = 1
        message = f"Failed to delete all {failure_count} invalid checkpoint files"
    else:
        status = 0  # Partial success
        message = f"Deleted {success_count}/{total_attempted} invalid checkpoint files ({failure_count} failures)"
    
    if verbose: print(f"\nCleanup summary: {message}")
    
    return {
        "status": status,
        "message": message,
        "deleted_files": deleted_files,
        "failed_deletions": failed_deletions
    }
