# Streaming Table Cloning
This is a small repo focused on replicating streaming tables from one location to another; it is mostly aimed at DR strategies, 
but could be useful in migrations or other scenarios where a stream needs to be seamlessly migrated.

*Note: this repo focuses ONLY on traditional Delta-to-Delta streams; it does not cover Materialized Views, Lakeflow pipelines, Autoloader, Streaming tables, etc.*

## Overview: Delta Streaming 
Traditional Delta streams use two tables: one as a source, and one as a target. The target table reads from the source, and writes periodically according to the selected batch mode. 
Metadata about the stream is stored in a directory known as the *checkpoint*, which contains the following structure:
```
checkpoint_dir
|---metadata
|---offsets
    |---0
    |---1
    |---...
|---commits
    |---0
    |---1
    |---...
```

The `metadata` file contains metadata about the target streaming table, while the offsets and commits folders contain information about the next batch to be processed (`commits`) and the last batch that was written (`offsets`). 

## Restoring a Stream
Typically, it would be necessary to stream in _both_ the primary and secondary region in order to guarantee a stream is exactly recoverable; this is because the checkpoint contains
data that is specifically tied to in-region metadata. Specifically, the `metadata` file and `reservoidId` (from the `offsets` files) refer to an environment-specific ID that is
not globally unique or relevant. Additionally, the checkpoint refers to Delta versions of the source/target that may not be available in the secondary region when a disaster occurs.

Due to these limitations, streams are typically run on a trigger in the secondary (say, overnight) in order to provide some reasonably recent state, should a disaster occur; when
a failover does occur, the remaining state is restored via a sync-up to the most recent data. This is a passable solution, but does not lend itself to tight RTO/RPO. Direct transfer
of streaming state is a more desirable solution, but is historically difficult.

## High Level Approach
This repo aims to provide a lightweight approach to stream cloning by following the steps below:
1. Periodically copy the stream source and target table data to a new region using Deep Clone<sup>*</sup>
2. Copy the stream checkpoint data at the same time as the clone
3. Store the checkpoint data in the secondary region, along with the source and target table versions at the time of copy
4. During failover, find the latest version of the checkpoint where the source table version is available in the secondary
5. In that version of the checkpoint, update the table IDs of the source and target table to match the in-region ID in the secondary
6. Restore the target table to the version referenced in the selected checkpoint snapshot
7. Restart the stream

<sup>*</sup>_Note that versions must match between the primary/secondary versions of tables, which is not true by default with Deep Clone._

## How to Use This Repo
The main function of this repo is `stream_clone_simulation.py`. It runs the main logic for both regular operations and failover; failover can be simulated at a specific time by setting the variable `num_replication_cycles`; this will run the replication every `target_rpo` minutes until the specified number of cycles is reached, and then begin the failover process.

To run `stream_clone_simulation.py`, you must specify the following variables in a .env file:

| Environment Variable | Description | Required |
|---------------------|-------------|----------|
| `SOURCE_PAT` | Personal Access Token for the source workspace | Yes |
| `TARGET_PAT` | Personal Access Token for the target workspace | Yes |
| `SOURCE_HOST` | Hostname/URL of the source Databricks workspace | Yes |
| `TARGET_HOST` | Hostname/URL of the target Databricks workspace | Yes |
| `TARGET_LZ_DIR` | Landing zone directory path in the target workspace for table storage | Yes |
| `MANIFEST_TABLE` | Fully qualified table name for storing replication manifest data | Yes |
| `SHARED_CATALOG_NAME` | Name of the catalog in the target workspace where tables will be shared | Yes |
| `RESERVOIR_TABLE_LIST` | Comma-separated list of fully qualified streaming _source_ (reservoir) table names to replicate | Yes |
| `SINK_TABLE_LIST` | Comma-separated list of fully qualified streaming _target_ (sink) table names to replicate | Yes |
| `SOURCE_CHECKPOINT_DIR` | Comma-separated list of checkpoint directories in the source workspace; corresponds to table pairs in `RESERVOIR_TABLE_LIST` and `SINK_TABLE_LIST` | Yes |
| `TARGET_CHECKPOINT_DIR` | Comma-separated list of checkpoint directories in the target workspace; corresponds to table pairs in `RESERVOIR_TABLE_LIST` and `SINK_TABLE_LIST` | Yes |
| `TARGET_RPO` | Recovery Point Objective cycle time in minutes (defaults to 30 if not specified) | No |
| `TARGET_RTO` | Recovery Time Objective time in minutes (defaults to 30 if not specified) | No |
| `NUM_REPLICATION_CYCLES` | Number of replication cycles to run before failover simulation (runs indefinitely if not set) | No |

Once these variables are specified, you should be able to directly run `stream_clone_simulation.py`.

If you need to access the underlying helper functions, they are organized into the following structure:
- `dbx_helpers.py`: functions dealing with Databricks-native features, such as syncing delta tables, creating warehouses, and executing SQL statements.
- `replication_helpers.py`: functions focused on the replication of streaming data, such as extracting table IDs and copying offet data.
- `volume_crawler.py`: an implementation of a crawler to pick up changed files in one volume and replicate the changes to another volume.
- `simulation_helpers.py`: functions that help simulate normal and failover operations

These functions can be adapted as necessary to meet operational needs.

## Caveats
This repo is intended for _delta to delta_ streaming only. It does not work for Materialized Views, Streaming Tables (i.e. LDP tables), etc. Additional points to consider are:
- Features that automatically create new commits in the Delta Log, such as Predictive Optimization, _must_ be disabled for this approach to work. PO commits cannot be guaranteed or even expected to happen at the same time on both the source and target workspaces, meaning there would be version drift between tables in these two workspaces.
- It's possible that streams will continue writing in the primary, even after a failover is initiated. This should be accounted for in any production system, and any data pushed to the secondary after failover is initiated should be ignored.
- Operations such as `VACUUM` create a new commit in the Delta Log, and therefore must be done at the same time in both the source and target workspaces.
- We assume that all tables have the same fully-qualified names (i.e. "catalog.schema.table") in both the primary and secondary catalogs. This could be changes by mapping source and target tables in the code.

## Todo
- Add support for more complex scenarios, such as cascaded streams and stateful streaming
- Better logging/tracking of table status
- Performance improvements, including better parallelization
- Handle gaps in checkpoints
