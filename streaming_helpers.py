from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState
from typing import Optional
import json
import os
import re
import time


def replace_bytes(data: bytes, search: str, replace: str, encoding: str = "utf-8") -> bytes:
    """
    Small utility to replace a string in a bytes object.
    """

    try:
        search_b = search.encode(encoding)
    except Exception as e:
        raise Exception(f"Error encoding search string: {e}")

    try:
        replace_b = replace.encode(encoding)
    except Exception as e:
        raise Exception(f"Error encoding replace string: {e}")

    return bytes(data).replace(search_b, replace_b)


def extract_token_from_bytes(data: bytes, key: str, encoding: str = "utf-8") -> Optional[str]:
    """
    Extract the value for a given JSON key from a bytes payload that may contain
    newline-separated JSON records (e.g., checkpoint files). Returns the first
    match as a string, or None if not found.

    Args:
        data: bytes - Bytes object to extract the token from
        key: str - Key to extract from the JSON object
        encoding: str - Encoding to use for the bytes object

    Returns:
        str | None - The value of the key, or None if not found
    """
    try:
        text = data.decode(encoding)
    except Exception:
        # Fallback best-effort decode
        text = data.decode(encoding, errors="ignore")

    # Try JSON per-line parsing first (robust to whitespace ordering)
    for line in text.splitlines():
        line = line.strip()
        if not line or not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
            if key in obj:
                return str(obj[key])
        except Exception:
            continue

    # Fallback regex on the whole text for string values
    pattern = re.compile(rf'"{re.escape(key)}"\s*:\s*"(.*?)"')
    m = pattern.search(text)
    if m:
        return m.group(1)
    return None


def extract_reservoir_version(data: bytes, encoding: str = "utf-8") -> Optional[str]:
    """Convenience wrapper to extract reservoirId from checkpoint bytes."""
    return extract_token_from_bytes(data, "reservoirVersion", encoding=encoding)


def extract_reservoir_id(data: bytes, encoding: str = "utf-8") -> Optional[str]:
    """Convenience wrapper to extract reservoirId from checkpoint bytes."""
    return extract_token_from_bytes(data, "reservoirId", encoding=encoding)


def extract_sink_id(data: bytes, encoding: str = "utf-8") -> Optional[str]:
    """Convenience wrapper to extract source ID from checkpoint bytes."""
    return extract_token_from_bytes(data, "id", encoding=encoding)


def get_table_id_from_metadata(table) -> Optional[str]:
    """
    Extracts the Delta table ID from a TableInfo dictionary.
    
    The table ID is deeply nested in the delta_runtime_properties_kvpairs structure:
    delta_runtime_properties_kvpairs.delta_runtime_properties['delta.commitAttributes']
    -> properties['delta.commitSummary'] -> checksumOpt.metadata.id
    
    Args:
        table: TableInfo from w.tables.get(...)
        
    Returns:
        str | None - The table ID if found, None otherwise
    """

    try:
        table_dict = table.as_dict()
    except Exception as e:
        raise Exception(f"Error getting table metadata: {e}")

    try:
        if "delta_runtime_properties_kvpairs" not in table_dict or not table_dict["delta_runtime_properties_kvpairs"]:
            return None
            
        delta_props = table_dict["delta_runtime_properties_kvpairs"]
        
        if "delta_runtime_properties" not in delta_props or not delta_props["delta_runtime_properties"]:
            return None
            
        runtime_props = delta_props["delta_runtime_properties"]
        
        if "delta.commitAttributes" not in runtime_props:
            return None
            
        commit_attrs_str = runtime_props["delta.commitAttributes"]
        
        # Parse the commit attributes JSON
        commit_attrs = json.loads(commit_attrs_str)
        
        # Navigate to the checksumOpt.metadata.id field
        if "properties" not in commit_attrs or "delta.commitSummary" not in commit_attrs["properties"]:
            return None
            
        commit_summary_str = commit_attrs["properties"]["delta.commitSummary"]
        commit_summary = json.loads(commit_summary_str)
        
        if "checksumOpt" not in commit_summary or "metadata" not in commit_summary["checksumOpt"]:
            return None
            
        if "id" not in commit_summary["checksumOpt"]["metadata"]:
            return None
            
        return commit_summary["checksumOpt"]["metadata"]["id"]
        
    except (json.JSONDecodeError, KeyError, TypeError) as e:
        # Return None on any parsing errors
        raise Exception(f"Error extracting table ID from metadata: {e}")


def get_table_id_from_sql(w: WorkspaceClient, table_name: str, warehouse_id: str, verbose: bool = False) -> Optional[str]:
    """
    Fallback method to extract the Delta table ID using SQL DESCRIBE DETAIL command.
    
    This is useful when get_table_id_from_metadata() fails because the table hasn't been
    streamed to/from yet and delta metadata doesn't include the ID.
    
    Args:
        w: WorkspaceClient - WorkspaceClient for the workspace
        table_name: str - Full name of the table (catalog.schema.table)
        warehouse_id: str - Warehouse ID to use for SQL execution
        verbose: bool - Whether to print verbose output
        
    Returns:
        str | None - The table ID if found, None otherwise
    """
    
    try:
        # Execute DESCRIBE DETAIL command
        statement = f"DESCRIBE DETAIL {table_name}"
        if verbose:
            print(f"Executing: {statement}")
        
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
            if verbose:
                print("No results returned from DESCRIBE DETAIL")
            return None
        
        # DESCRIBE DETAIL returns one row with multiple columns
        # We need to find the column index for 'id'
        if not resp.manifest or not resp.manifest.schema:
            if verbose:
                print("No schema information in query results")
            return None
        
        # Find the column index for 'id'
        id_column_index = None
        for idx, column in enumerate(resp.manifest.schema.columns):
            if column.name == 'id':
                id_column_index = idx
                break
        
        if id_column_index is None:
            if verbose:
                print("'id' column not found in DESCRIBE DETAIL results")
            return None
        
        # Get the table ID from the first (and only) row
        row = resp.result.data_array[0]
        table_id = row[id_column_index]
        
        if verbose:
            print(f"Successfully extracted table ID: {table_id}")
        
        return table_id
        
    except Exception as e:
        if verbose:
            print(f"Error extracting table ID from SQL: {e}")
        return None


def update_offset(w: WorkspaceClient, checkpoint_dir: str, new_table_id: str, offset_id: str=None):
    """
    Updates the reservoirId or sourceId in an offset file.

    If offset_id is provided, the reservoirId will be updated; otherwise, the sourceId will be updated.

    Args:
        w: WorkspaceClient - WorkspaceClient for the workspace
        checkpoint_dir: str - Path to the checkpoint directory
        offset_id: str - ID of the offset file to update (optional); must be provided for reservoirId, not for sourceId
        new_table_id: str - New table ID to replace the original reservoirId or sourceId with

    Returns:
        str - Path of the updated offset file
    """
    if offset_id is None:
        offset_path = os.path.join(checkpoint_dir, "metadata")
        is_metadata = True
    else:
        offset_path = os.path.join(checkpoint_dir, "offsets", str(offset_id))
        is_metadata = False
    
    try:
        offset_file = w.files.download(offset_path)
    except Exception as e:
        raise Exception(f"Error fetching offset file: {e}")

    offset_contents_original = offset_file.contents.read()

    if is_metadata:
        original_table_id = extract_sink_id(offset_contents_original)
    else:
        original_table_id = extract_reservoir_id(offset_contents_original)

    if original_table_id is None:
        raise Exception(f"Original table ID not found in offset file: {offset_path}")

    offset_contents_new = replace_bytes(offset_contents_original, original_table_id, new_table_id)

    try:
        w.files.upload(offset_path, offset_contents_new, overwrite=True)
    except Exception as e:
        raise Exception(f"Error uploading offset file: {e}")

    return offset_path

