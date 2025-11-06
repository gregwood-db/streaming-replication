from dataclasses import dataclass, field
from typing import Dict, Any, Optional, Tuple
from typing import Union
from concurrent.futures import ThreadPoolExecutor
import threading
import time
import fnmatch
import posixpath
from databricks.sdk import WorkspaceClient
from typing import List


@dataclass
class CrawlerFile:
    name: str
    path: str
    relative_path: str
    size: int
    last_modified_ms: int
    is_directory: bool = False


@dataclass
class CrawlerDir:
    name: str
    path: str
    relative_path: str
    children: Dict[str, "CrawlerNode"] = field(default_factory=dict)
    is_directory: bool = True
    last_modified_ms: Optional[int] = None


CrawlerNode = Union[CrawlerFile, CrawlerDir]


@dataclass
class CrawlResult:
    root: CrawlerDir
    index_by_relpath: Dict[str, CrawlerNode]
    index_by_abspath: Dict[str, CrawlerNode]

    def to_dict(self) -> Dict[str, Any]:
        def node_to_dict(node: CrawlerNode) -> Dict[str, Any]:
            if isinstance(node, CrawlerFile):
                return {
                    "kind": "file",
                    "name": node.name,
                    "path": node.path,
                    "relative_path": node.relative_path,
                    "size": node.size,
                    "last_modified_ms": node.last_modified_ms,
                }
            else:
                return {
                    "kind": "dir",
                    "name": node.name,
                    "path": node.path,
                    "relative_path": node.relative_path,
                    "last_modified_ms": node.last_modified_ms,
                    "children": {k: node_to_dict(v) for k, v in node.children.items()},
                }

        return {
            "root": node_to_dict(self.root),
        }

    @staticmethod
    def from_dict(d: Dict[str, Any]) -> "CrawlResult":
        def dict_to_node(obj: Dict[str, Any]) -> CrawlerNode:
            kind = obj.get("kind")
            if kind == "file":
                return CrawlerFile(
                    name=obj["name"],
                    path=obj["path"],
                    relative_path=obj["relative_path"],
                    size=int(obj["size"]),
                    last_modified_ms=int(obj["last_modified_ms"]),
                )
            elif kind == "dir":
                children = {k: dict_to_node(v) for k, v in obj.get("children", {}).items()}
                return CrawlerDir(
                    name=obj["name"],
                    path=obj["path"],
                    relative_path=obj["relative_path"],
                    last_modified_ms=obj.get("last_modified_ms"),
                    children=children,
                )
            else:
                raise ValueError(f"Unexpected node kind: {kind}")

        root = dict_to_node(d["root"])
        assert isinstance(root, CrawlerDir)

        index_by_relpath: Dict[str, CrawlerNode] = {}
        index_by_abspath: Dict[str, CrawlerNode] = {}

        def index(node: CrawlerNode):
            index_by_relpath[node.relative_path] = node
            index_by_abspath[node.path] = node
            if isinstance(node, CrawlerDir):
                for child in node.children.values():
                    index(child)

        index(root)
        return CrawlResult(root=root, index_by_relpath=index_by_relpath, index_by_abspath=index_by_abspath)


def crawl_volume(w: WorkspaceClient,
                 path: str,
                 include_globs: Optional[List[str]] = None,
                 exclude_globs: Optional[List[str]] = None,
                 max_depth: Optional[int] = None,
                 max_workers: int = 1,
                 retries: int = 3,
                 retry_backoff: float = 0.2) -> CrawlResult:
    """
    Crawl a Databricks Volume directory and return a traversable tree with indexes.

    Args:
        w: WorkspaceClient bound to the workspace.
        path: Absolute path to a directory in a Databricks Volume.
        include_globs: If provided, files must match at least one pattern to be included.
        exclude_globs: If provided, any path matching a pattern is excluded (files and directories).
        max_depth: Optional maximum depth to crawl relative to the root (0 means only the root, no listing).
        max_workers: Max threads used for concurrent directory listing.
        retries: Number of retries for each directory listing before failing the crawl.
        retry_backoff: Initial backoff seconds for retries (exponential).

    Returns:
        CrawlResult containing the root node and indexes by relative and absolute paths.
    """

    def normalize(p: str) -> str:
        return posixpath.normpath(p)

    def rel_of(abs_path: str, root_abs: str) -> str:
        rel = posixpath.relpath(abs_path, root_abs)
        return "" if rel == "." else rel

    def matches_any(rel_path: str, patterns: Optional[List[str]]) -> bool:
        if not patterns:
            return False
        return any(fnmatch.fnmatch(rel_path, pat) for pat in patterns)

    def should_exclude(rel_path: str) -> bool:
        return matches_any(rel_path, exclude_globs)

    def should_include_file(rel_path: str) -> bool:
        if include_globs is None:
            return True
        return matches_any(rel_path, include_globs)

    root_path = normalize(path)
    root_name = posixpath.basename(root_path)
    root_rel = ""

    root_node = CrawlerDir(name=root_name, path=root_path, relative_path=root_rel)
    index_by_relpath: Dict[str, CrawlerNode] = {root_rel: root_node}
    index_by_abspath: Dict[str, CrawlerNode] = {root_path: root_node}

    children_lock = threading.Lock()

    def list_dir_with_retries(dir_path: str):
        attempt = 0
        last_exc = None
        while attempt <= retries:
            try:
                entries = list(w.files.list_directory_contents(dir_path))
                entries.sort(key=lambda e: e.name)
                return entries
            except Exception as e:
                last_exc = e
                if attempt == retries:
                    break
                time.sleep(retry_backoff * (2 ** attempt))
                attempt += 1
        raise last_exc

    # Worker pool that processes directories from a queue
    from queue import Queue
    dir_queue: Queue = Queue()
    dir_queue.put((root_node, 0))  # (dir_node, depth)

    def worker():
        while True:
            dir_item = dir_queue.get()
            if dir_item is None:
                dir_queue.task_done()
                break
            dir_node, depth = dir_item
            try:
                if max_depth is not None and depth >= max_depth:
                    continue

                for entry in list_dir_with_retries(dir_node.path):
                    entry_abs = normalize(entry.path)
                    entry_rel = rel_of(entry_abs, root_path)

                    if should_exclude(entry_rel):
                        continue

                    if getattr(entry, "is_directory", False):
                        child_dir = CrawlerDir(
                            name=entry.name,
                            path=entry_abs,
                            relative_path=entry_rel,
                            last_modified_ms=getattr(entry, "last_modified", None),
                        )
                        with children_lock:
                            dir_node.children[child_dir.name] = child_dir
                            index_by_relpath[entry_rel] = child_dir
                            index_by_abspath[entry_abs] = child_dir

                        if max_depth is None or (depth + 1) < max_depth:
                            dir_queue.put((child_dir, depth + 1))
                    else:
                        if not should_include_file(entry_rel):
                            continue
                        size_val = getattr(entry, "file_size", 0) or 0
                        last_modified_val = getattr(entry, "last_modified", 0) or 0
                        child_file = CrawlerFile(
                            name=entry.name,
                            path=entry_abs,
                            relative_path=entry_rel,
                            size=int(size_val),
                            last_modified_ms=int(last_modified_val),
                        )
                        with children_lock:
                            dir_node.children[child_file.name] = child_file
                            index_by_relpath[entry_rel] = child_file
                            index_by_abspath[entry_abs] = child_file
            finally:
                dir_queue.task_done()

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        workers = [executor.submit(worker) for _ in range(max_workers)]
        dir_queue.join()
        for _ in range(max_workers):
            dir_queue.put(None)
        for res in workers:
            res.result()

    return CrawlResult(root=root_node, index_by_relpath=index_by_relpath, index_by_abspath=index_by_abspath)


def diff_crawls(a: CrawlResult, b: CrawlResult) -> Dict[str, Any]:
    """
    Compute a case-sensitive diff of two crawl results over files and directories.

    Returns a dict with sets of relative paths:
        - added: present only in b
        - removed: present only in a
        - modified: present in both but different fingerprint (size/mtime for files, mtime for dirs)
    """
    def fingerprint(node: CrawlerNode) -> Tuple[str, int, int]:
        if isinstance(node, CrawlerFile):
            return ("file", int(node.size), int(node.last_modified_ms))
        else:
            lm = 0 if node.last_modified_ms is None else int(node.last_modified_ms)
            return ("dir", 0, lm)

    paths_a = {p for p in a.index_by_relpath.keys() if p != ""}
    paths_b = {p for p in b.index_by_relpath.keys() if p != ""}

    added = paths_b - paths_a
    removed = paths_a - paths_b
    common = paths_a & paths_b

    modified = set()
    for p in common:
        na = a.index_by_relpath[p]
        nb = b.index_by_relpath[p]
        if fingerprint(na) != fingerprint(nb):
            modified.add(p)

    return {
        "added": added,
        "removed": removed,
        "modified": modified,
    }


def sync_volumes(w_source: WorkspaceClient,
                 w_target: WorkspaceClient,
                 source_root_path: str,
                 target_root_path: str,
                 source_crawl: CrawlResult = None,
                 target_crawl: CrawlResult = None,
                 dry_run: bool = False,
                 max_workers: int = 1,
                 retries: int = 3,
                 retry_backoff: float = 0.2,
                 modified_after_ms: Optional[int] = None) -> Dict[str, Any]:
    """
    Synchronize destination to match source according to two CrawlResults.

    This function will create any missing directories, and then upload new/modified files 
    from source to destination. Changes in the target are not synced back to the source.

    Args:
        w_source, w_target: Workspace clients for source and target workspaces.
        source_root_path, target_root_path: Absolute volume paths for the source and target roots.
        source_crawl, target_crawl: CrawlResult trees for source and target; if not provided, crawl will be performed first.
        dry_run: If True, compute plan only and do nothing.
        max_workers: Concurrency level for list, creation, and deletion operations.
        retries: Number of retries per operation.
        retry_backoff: Initial backoff seconds (exponential).
        modified_after_ms: If provided (epoch ms), only treat a file as modified if the
            source's last_modified_ms is strictly greater than this threshold. This helps
            avoid re-uploading files whose mtimes differ due to a prior sync.

    Returns:
        Dict with keys: created_dirs, uploaded_files, deleted_files, deleted_dirs (all as lists of relative paths),
        and last_run_ms (epoch ms) that can be used as modified_after_ms for the next incremental run.
    """

    if not source_crawl:
        try:
            source_crawl = crawl_volume(w=w_source, path=source_root_path, max_workers=max_workers, retries=retries, retry_backoff=retry_backoff)
        except Exception as e:
            raise Exception(f"Error crawling source volume: {e}")
    if not target_crawl:
        try:
            target_crawl = crawl_volume(w=w_target, path=target_root_path, max_workers=max_workers, retries=retries, retry_backoff=retry_backoff)
        except Exception as e:
            raise Exception(f"Error crawling target volume: {e}")

    diffs = diff_crawls(source_crawl, target_crawl)

    created_dirs: list[str] = []
    uploaded_files: list[str] = []
    deleted_files: list[str] = []
    deleted_dirs: list[str] = []

    # Classify added/removed into files vs dirs using the correct side's index
    # diffs semantics: added = present only in target; removed = present only in source
    to_delete_dirs = sorted([p for p in diffs["added"] if isinstance(target_crawl.index_by_relpath[p], CrawlerDir)], reverse=True)
    to_delete_files = sorted([p for p in diffs["added"] if isinstance(target_crawl.index_by_relpath[p], CrawlerFile)])

    to_create_dirs = sorted(
        [p for p in diffs["removed"] if isinstance(source_crawl.index_by_relpath[p], CrawlerDir)],
        key=lambda p: p.count('/'))
    to_create_files = sorted([p for p in diffs["removed"] if isinstance(source_crawl.index_by_relpath[p], CrawlerFile)])

    modified_files = sorted([p for p in diffs["modified"] if isinstance(source_crawl.index_by_relpath[p], CrawlerFile)])
    if modified_after_ms is not None:
        modified_files = [
            p for p in modified_files
            if isinstance(source_crawl.index_by_relpath[p], CrawlerFile)
            and int(getattr(source_crawl.index_by_relpath[p], "last_modified_ms", 0)) > int(modified_after_ms)
        ]
    # Directories can be modified if mtime changes; no action necessary unless you want to touch

    def source_abs(rel: str) -> str:
        return source_root_path if rel == "" else posixpath.normpath(posixpath.join(source_root_path, rel))

    def target_abs(rel: str) -> str:
        return target_root_path if rel == "" else posixpath.normpath(posixpath.join(target_root_path, rel))

    def with_retries(fn, *args, **kwargs):
        last_exc = None
        for attempt in range(retries + 1):
            try:
                return fn(*args, **kwargs)
            except Exception as e:
                last_exc = e
                if attempt == retries:
                    raise last_exc
                time.sleep(retry_backoff * (2 ** attempt))

    # 1) Create missing directories (top-down order)
    for rel in to_create_dirs:
        if dry_run:
            created_dirs.append(rel)
            continue
        with_retries(w_target.files.create_directory, target_abs(rel))
        created_dirs.append(rel)

    # 2) Upload new and modified files
    def transfer_file(rel: str):
        if dry_run:
            return rel
        
        # Download from source and upload to dest via file API streaming
        source_p = source_abs(rel)
        target_p = target_abs(rel)

        # Read file content from source
        dl = with_retries(w_source.files.download, source_p)
        stream = getattr(dl, "contents", dl)
        try:
            content = stream.read()
        except Exception as e:
            raise Exception(f"Error reading content from {source_p}: {e}")

        # Ensure parent directory exists
        parent_rel = posixpath.dirname(rel)
        if parent_rel and parent_rel not in target_crawl.index_by_relpath:
            # parent may not be explicitly listed; create just in case
            try:
                with_retries(w_target.files.create_directory, target_abs(parent_rel))
            except Exception:
                pass
        # Write to destination
        with_retries(w_target.files.upload, target_p, content, overwrite=True)
        return rel

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for rel in to_create_files:
            try:
                if not dry_run:
                    uploaded_files.append(transfer_file(rel))
                else:
                    uploaded_files.append(rel)
            except Exception:
                raise

        for rel in modified_files:
            try:
                if not dry_run:
                    uploaded_files.append(transfer_file(rel))
                else:
                    uploaded_files.append(rel)
            except Exception:
                raise

    # 3) Delete removed files and directories (files first, then dirs bottom-up)
    def delete_file(rel: str):
        if dry_run:
            return rel
        with_retries(w_target.files.delete, target_abs(rel))
        return rel

    def delete_dir(rel: str):
        if dry_run:
            return rel
        with_retries(w_target.files.delete, target_abs(rel), recursive=True)
        return rel

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for rel in to_delete_files:
            try:
                deleted_files.append(delete_file(rel))
            except Exception:
                raise

        for rel in to_delete_dirs:
            try:
                deleted_dirs.append(delete_dir(rel))
            except Exception:
                raise

    last_run_ms = int(time.time() * 1000)
    return {
        "created_dirs": created_dirs,
        "uploaded_files": uploaded_files,
        "deleted_files": deleted_files,
        "deleted_dirs": deleted_dirs,
        "last_run_ms": last_run_ms,
        "base_path": target_root_path
    }
    