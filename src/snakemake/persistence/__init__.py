import asyncio
import hashlib
import json
import os
import shutil
import threading
import time
from abc import abstractmethod
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from enum import StrEnum
from functools import lru_cache
from pathlib import Path
from pprint import pformat
from typing import (
    Any,
    Callable,
    Iterable,
    NamedTuple,
)
from uuid import UUID, uuid4

from snakemake_interface_common.exceptions import WorkflowError
from snakemake_interface_executor_plugins.persistence import (
    PersistenceExecutorInterface,
)
from snakemake_interface_executor_plugins.settings import ExecMode
from sqlalchemy import JSON, Column
from sqlmodel import Field, SQLModel

import snakemake.exceptions
from snakemake.common.misc import is_serializable
from snakemake.io import IOCache, _IOFile, get_flag_value, is_flagged
from snakemake.logging import logger
from snakemake.persistence.detached import (
    input_symlink_targets,
    legacy_sqlite_session_active,
    local_path_key,
    publish_json,
    sync_directory,
)

RECORD_FORMAT_VERSION = 7
UNREPRESENTABLE = object()


class DetachedRunState(StrEnum):
    DETACHING = "detaching"
    DETACHED = "detached"
    FAILED = "failed"


ACTIVE_DETACHED_RUN_STATES = {
    DetachedRunState.DETACHING,
    DetachedRunState.DETACHED,
}


class MetadataRecord(SQLModel):
    rule: str | None = None
    input: list[str] | None = Field(default=None, sa_column=Column(JSON))
    log: list[str] | None = Field(default=None, sa_column=Column(JSON))
    shellcmd: str | None = None
    params: list[Any] | None = Field(default=None, sa_column=Column(JSON))
    code: str | None = None
    record_format_version: int = 0
    software_stack_hash: str | None = None
    software: list[dict[str, Any]] | None = Field(default=None, sa_column=Column(JSON))
    job_hash: int | None = None
    starttime: float | None = None
    endtime: float | None = None
    incomplete: bool | None = None
    external_jobid: str | None = None
    input_checksums: dict[str, Any] | None = Field(
        default_factory=dict, sa_column=Column(JSON)
    )

    def __getitem__(self, key: str) -> Any:
        try:
            return getattr(self, key)
        except AttributeError:
            raise KeyError(key)

    def get(self, key: str, default: Any = None) -> Any:
        return getattr(self, key, default)

    def keys(self):
        return self.model_dump().keys()

    def items(self):
        return self.model_dump().items()


class DetachedJobProvenance(SQLModel):
    params: list[tuple[str | None, str]]
    shellcmd: str | None
    code: str | None


class DetachedJobRecord(SQLModel):
    members: list[str]
    outputs: list[str]
    # Older manifests recorded only writes.
    inputs: list[str] | None = None
    input_symlinks: dict[str, str] | None = None
    provenance: dict[str, DetachedJobProvenance] | None = None
    external_jobid: str | None = None
    postprocessed: bool = False
    attempt: int | None = None

    @property
    def identity(self) -> tuple[tuple[str, ...], tuple[str, ...]]:
        return tuple(self.members), tuple(self.outputs)

    @property
    def storage_key(self) -> str:
        return hashlib.sha256(json.dumps(self.identity).encode()).hexdigest()


class SourceArchiveInfo(NamedTuple):
    query: str
    checksum: str


class DetachedRunManifest(SQLModel):
    # Each full snapshot starts a new set of incremental job updates.
    job_epoch: UUID | None = None
    run_id: str = Field(default_factory=lambda: str(uuid4()))
    jobs: list[DetachedJobRecord] = Field(default_factory=list)
    source_archive: SourceArchiveInfo | None = None
    jobs_finished: bool = False
    # A legacy controller already passed its start hook before submitting work.
    started: bool = True
    success_hook_started: bool = False
    completed: bool = False

    @property
    def pending_outputs(self) -> set[str]:
        return {
            out for job in self.jobs if not job.postprocessed for out in job.outputs
        }

    @property
    def owned_input_keys(self) -> set[str]:
        keys = set()
        for job in self.jobs:
            if job.postprocessed or job.inputs is None:
                continue
            keys.update(job.inputs)
            symlinks = job.input_symlinks
            if symlinks is None:
                symlinks = input_symlink_targets(job.inputs)
            keys.update(symlinks.values())
        return keys

    @property
    def owned_output_keys(self) -> set[str]:
        keys = self.pending_outputs
        for job in self.jobs:
            if job.inputs is None and not job.postprocessed:
                # Old manifests did not distinguish storage queries from paths.
                for output in job.outputs:
                    keys.add("storage:" + output)
                    if os.path.isabs(output):
                        keys.add(local_path_key(output))
        return keys


class DetachedRunInfo(SQLModel):
    state: DetachedRunState = DetachedRunState.DETACHING
    created_at: float
    updated_at: float
    executor: str
    namespace: str
    message: str | None = None


class DetachedRunRecord(DetachedRunInfo):
    # Older run records have no ownership information and need manual recovery.
    manifest: DetachedRunManifest | None = None

    @property
    def completed(self) -> bool:
        return self.manifest is not None and self.manifest.completed

    @property
    def active(self) -> bool:
        return self.state in ACTIVE_DETACHED_RUN_STATES and not self.completed


@dataclass
class ParamsChange:
    only_old: set[Any] = field(default_factory=set)
    only_new: set[Any] = field(default_factory=set)
    files: set[str] = field(default_factory=set)

    def __bool__(self):
        return bool(self.only_old or self.only_new)

    def __or__(self, other):
        if not self:
            return other
        if not other:
            return self
        return ParamsChange(
            only_old=self.only_old | other.only_old,
            only_new=self.only_new | other.only_new,
            files=self.files | other.files,
        )

    def __iter__(self):
        return iter(self.files)

    def __str__(self):
        if not self:
            return "No params change"
        else:

            def fmt_set(s, label):
                if s:
                    return f"{label}: {','.join(s)}"
                else:
                    return f"{label}: <nothing exclusive>"

            return (
                "Union of exclusive params before and now across all output: "
                f"{fmt_set(self.only_old, 'before')} "
                f"{fmt_set(self.only_new, 'now')} "
            )


NO_PARAMS_CHANGE = ParamsChange()


def _bool_or_gen(func, job, file=None):
    if file is None:
        return (f for f in job.output if func(job, file=f))
    else:
        return func(job, file=file)


class EnvironmentMaintenanceMixin:
    """Handles standard filesystem cleanups (shadow, software deployment)."""

    shadow_path: str | Path
    container_img_path: str | Path
    conda_env_archive_path: str | Path
    dag: Any

    def cleanup_shadow(self) -> None:
        if os.path.exists(self.shadow_path):
            shutil.rmtree(self.shadow_path)
            os.mkdir(self.shadow_path)


class FileBackupMixin:
    """Handles backing up and restoring output files locally."""

    path: Path

    @property
    def _backup_path(self) -> Path:
        return self.path / "backups"

    def _get_backup_path(self, path: Path) -> Path:
        if path.is_absolute():
            path = path.relative_to(path.parents[-1])
        return self._backup_path / path

    def backup_output(self, path: Path) -> None:
        backup_path = self._get_backup_path(path)
        backup_path.parent.mkdir(parents=True, exist_ok=True)
        if path.is_dir():
            shutil.copytree(path, backup_path)
        else:
            shutil.copy(path, backup_path)

    def restore_output(self, path: Path) -> bool:
        backup_path = self._get_backup_path(path)
        if not backup_path.exists():
            logger.warning(f"Cannot restore {path}: no backup found.")
            return False
        elif backup_path.is_dir():
            if path.exists():
                shutil.rmtree(path)
            shutil.copytree(backup_path, path)
            shutil.rmtree(backup_path)
            return True
        else:
            shutil.copy(backup_path, path)
            backup_path.unlink()
            return True

    def cleanup_backup(self, path: Path) -> None:
        backup_path = self._get_backup_path(path)
        if backup_path.exists():
            if backup_path.is_dir():
                shutil.rmtree(backup_path)
            else:
                backup_path.unlink()


class PersistenceBase(
    PersistenceExecutorInterface, EnvironmentMaintenanceMixin, FileBackupMixin
):
    dag: Any
    max_checksum_file_size: int

    def __init__(
        self,
        nolock=False,
        dag=None,
        shadow_prefix=None,
        warn_only=False,
        path: Path | None = None,
    ):
        self._path = Path(path or ".snakemake").absolute()
        self._controller_thread = None
        self._locked_job_epoch = None
        self._uses_default_sqlite = False
        os.makedirs(self.path, exist_ok=True)

        self.dag = dag

        self.benchmark_path = os.path.join(self.path, "benchmarks")
        self.source_cache = os.path.join(self.path, "source_cache")
        self.iocache_path = os.path.join(self.path, "iocache")
        self._aux_path = os.path.join(self.path, "auxiliary")

        if shadow_prefix is None:
            self.shadow_path = os.path.join(self.path, "shadow")
        else:
            self.shadow_path = os.path.join(shadow_prefix, "shadow")

        for d in (
            self.shadow_path,
            self.aux_path,
            self.iocache_path,
        ):
            os.makedirs(d, exist_ok=True)

        if nolock:
            self.lock = self.noop
            self.unlock = self.noop
        if warn_only:
            self.lock = self.lock_warn_only
            self.unlock = self.noop

        if self.dag is not None:
            self.max_checksum_file_size = (
                self.dag.workflow.dag_settings.max_checksum_file_size
            )
        else:
            self.max_checksum_file_size = 0

    @property
    def path(self) -> Path:
        return Path(self._path)

    @property
    def aux_path(self) -> Path:
        return Path(self._aux_path)

    @abstractmethod
    def _read_record(self, key: str) -> MetadataRecord | None:
        """
        Fetch the metadata record for the given key.

        Args:
            key (str): The unique string identifier for the output file.

        Returns:
            MetadataRecord | None: The deserialized record, or None if it does not exist.
        """
        ...

    @abstractmethod
    def _write_record(self, key: str, record: MetadataRecord) -> None:
        """
        Write or overwrite the metadata record for the given key.

        Args:
            key (str): The unique string identifier for the output file.
            record (MetadataRecord): The complete metadata record to store.
        """
        ...

    @abstractmethod
    def _delete_record(self, key: str) -> bool:
        """
        Delete the metadata record associated with the given key.

        Args:
            key (str): The unique string identifier for the output file.

        Returns:
            bool: True if the record was found and deleted, False if it did not exist.
        """
        ...

    @abstractmethod
    def _mark_incomplete(self, key: str, external_jobid: str | None) -> None:
        """
        Mark a file key as currently incomplete (job has started but not finished).

        Args:
            key (str): The unique string identifier for the output file.
            external_jobid (str | None): The cluster/executor job ID associated with this run.
        """
        ...

    @abstractmethod
    def _get_recorded_starttime(self, key: str) -> float | None:
        """
        Return the starttime recorded when the incomplete marker was created,
        or None if no marker exists.

        Args:
            key (str): The unique string identifier for the output file.
        """
        ...

    @abstractmethod
    def _unmark_incomplete(self, key: str) -> None:
        """
        Remove the incomplete marker for a given file key.

        Args:
            key (str): The unique string identifier for the output file.
        """
        ...

    @abstractmethod
    def _filter_incomplete_keys(self, keys: Iterable[str]) -> set[str]:
        """
        Given a list of file keys, return a subset of those keys that are marked as incomplete.

        Args:
            keys (Iterable[str]): A collection of file keys to check.

        Returns:
            set[str]: The keys from the input iterable that have an active incomplete marker.
        """
        ...

    @abstractmethod
    def _get_external_jobids(self, keys: Iterable[str]) -> set[str]:
        """
        Given a list of file keys, return all unique external job IDs associated with them.

        Args:
            keys (Iterable[str]): A collection of file keys to check.

        Returns:
            set[str]: A set of all non-null external job IDs found for the provided keys.
        """
        ...

    @abstractmethod
    def _read_locks(self) -> Iterable[tuple[str, str]]:
        """
        Retrieve all currently active locks.

        Returns:
            Iterable[tuple[str, str]]: An iterable yielding (lock_type, key) pairs,
                                       where lock_type is 'input' or 'output'.
        """
        ...

    @abstractmethod
    def _write_locks(self, lock_type: str, keys: Iterable[str]) -> None:
        """
        Create locks of a specific type for multiple keys.

        Args:
            lock_type (str): The type of lock ('input' or 'output').
            keys (Iterable[str]): The file keys to lock.
        """
        ...

    @abstractmethod
    def _delete_locks(self) -> None:
        """
        Remove all active locks managed by this persistence instance.
        """
        ...

    @abstractmethod
    def _clear_cache(self) -> None:
        """
        Clear any internal, memory-based caches used by the persistence backend.
        This is called prior to state mutations to ensure data consistency.
        """
        ...

    @abstractmethod
    def _read_detached_run(self) -> DetachedRunRecord | None:
        """Read the active detached-run record, if present."""
        ...

    @abstractmethod
    def _create_detached_run(self, record: DetachedRunRecord) -> None:
        """Create a detached-run record without replacing an existing record."""
        ...

    @abstractmethod
    def _write_detached_run(self, record: DetachedRunRecord) -> None:
        """Replace an existing detached-run record."""
        ...

    @abstractmethod
    def _delete_detached_run(self) -> bool:
        """Delete the active detached-run record, if present."""
        ...

    @abstractmethod
    def _read_detached_jobs(self, epoch: UUID) -> Iterable[DetachedJobRecord]: ...

    @abstractmethod
    def _write_detached_jobs(
        self, epoch: UUID, jobs: Iterable[DetachedJobRecord]
    ) -> None: ...

    @abstractmethod
    def _delete_detached_jobs(self, epoch: UUID) -> None: ...

    @property
    def _owner_path(self):
        return self.path / "detached-run-owner.json"

    @property
    def _detached_backend(self):
        return "file"

    def _backend_controller_lock(self):
        return nullcontext()

    @contextmanager
    def lock_detached_run(self):
        """Serialize controllers across persistence backends in this workdir."""
        if self._controller_thread == threading.get_ident():
            yield
            return
        directory = self.path / "locks"
        directory.mkdir(exist_ok=True)
        lock = directory / "detached-run.lock"
        try:
            lock.touch(exist_ok=False)
        except FileExistsError as e:
            raise snakemake.exceptions.LockException() from e
        self._controller_thread = threading.get_ident()
        try:
            with self._backend_controller_lock():
                yield
        finally:
            self._locked_job_epoch = None
            self._controller_thread = None
            lock.unlink(missing_ok=True)

    def _get_key(self, f: _IOFile) -> str:
        assert isinstance(f, _IOFile)
        return str(f.storage_object.query if f.is_storage else f)

    def legacy_detached_output_key(self, f: _IOFile) -> str:
        return self._get_key(f) if f.is_storage else os.path.abspath(f)

    def detached_output_key(self, f: _IOFile) -> str:
        if f.is_storage:
            return "storage:" + self._get_key(f)
        return local_path_key(f)

    def describe_detached_job(self, job: Any) -> DetachedJobRecord:
        members = job.jobs if job.is_group() else (job,)
        inputs = sorted(
            {self.detached_output_key(f) for member in members for f in member.input}
        )
        return DetachedJobRecord(
            members=sorted(member.uuid() for member in members),
            inputs=inputs,
            input_symlinks=input_symlink_targets(inputs),
            outputs=sorted(
                {
                    self.detached_output_key(f)
                    for member in members
                    for f in member.output
                }
            ),
        )

    def detached_job_provenance(self, job) -> dict[str, DetachedJobProvenance]:
        def serialize(value):
            # A fresh controller can iterate sets in a different order, including
            # sets nested in parameters. Preserve positional and dict order.
            if isinstance(value, (list, tuple, dict, set, frozenset)):
                return pformat(value, width=1, sort_dicts=False)
            return self._serialize_param(value)

        members = job.jobs if job.is_group() else (job,)
        return {
            member.uuid(): DetachedJobProvenance(
                params=[
                    (name, serialized)
                    for name, value in member.params._allitems()
                    if isinstance(serialized := serialize(value), str)
                ],
                shellcmd=member.shellcmd,
                code=self._code(member.rule),
            )
            for member in members
        }

    @property
    def namespace(self) -> str:
        return str(self.path)

    def detached_run(self) -> DetachedRunRecord | None:
        has_owner = self._check_detached_backend()
        while True:
            record = self._read_detached_run()
            manifest = record.manifest if record else None
            if manifest is None or manifest.job_epoch is None:
                break
            jobs = {job.identity: job for job in manifest.jobs}
            for job in self._read_detached_jobs(manifest.job_epoch):
                jobs[job.identity] = job
            # A controller can checkpoint and retire an epoch during this read.
            current = self._read_detached_run()
            if current != record:
                continue
            manifest.jobs = list(jobs.values())
            break
        if record is None and has_owner and self._check_detached_backend():
            raise WorkflowError(
                "The detached execution marker exists but its session is missing. "
                "Verify its jobs with the executor before clearing the marker."
            )
        if record is not None and record.namespace != self.namespace:
            raise WorkflowError(
                "Detached Snakemake execution belongs to persistence namespace "
                f"{record.namespace!r}, not {self.namespace!r}."
            )
        return record

    def _check_detached_backend(self):
        try:
            owner = self._owner_path.read_text()
        except FileNotFoundError:
            # A previous release had no shared marker. Its file and default
            # SQLite stores are discoverable from the workflow directory.
            if not self._uses_default_sqlite and legacy_sqlite_session_active(
                self.path / "metadata.db", self.namespace
            ):
                raise WorkflowError(
                    "A detached execution uses the default SQLite database."
                )
            if self._detached_backend != "file":
                try:
                    header = (self.path / "detached-run.json").read_bytes()
                except FileNotFoundError:
                    pass
                else:
                    if DetachedRunRecord.model_validate_json(header).active:
                        raise WorkflowError(
                            "A detached execution uses file persistence."
                        )
            return False
        try:
            backend = json.loads(owner)
        except ValueError as e:
            raise WorkflowError(
                f"Corrupted detached execution marker {self._owner_path}."
            ) from e
        if backend != self._detached_backend:
            raise WorkflowError(
                "This workflow directory has a detached execution using a different "
                "persistence backend or database. Use its original persistence settings."
            )

        return True

    @contextmanager
    def register_workflow_backend(self):
        """Announce an ordinary controller before checking for detached ownership."""
        directory = self.path / "locks"
        directory.mkdir(exist_ok=True)
        token = (
            directory
            / f"backend-{self._detached_backend.replace(':', '-')}.{uuid4().hex}"
        )
        token.touch(exist_ok=False)
        try:
            self._check_detached_backend()
            yield
        finally:
            token.unlink(missing_ok=True)

    def _release_detached_owner(self):
        self._owner_path.unlink(missing_ok=True)
        sync_directory(self.path)

    def begin_detached_run(
        self, executor: str, message: str | None = None
    ) -> DetachedRunRecord:
        with self.lock_detached_run():
            existing = self.detached_run()
            if existing is not None and existing.active:
                raise WorkflowError(
                    "A detached Snakemake execution is already registered for this "
                    f"workflow directory with executor {existing.executor!r}."
                )

            now = time.time()
            record = DetachedRunRecord(
                created_at=now,
                updated_at=now,
                executor=executor,
                namespace=self.namespace,
                message=message,
                manifest=DetachedRunManifest(job_epoch=uuid4(), started=False),
            )
            # Reserve the backend before publishing any state or submitting a job.
            publish_json(self._owner_path, self._detached_backend)
            # Publish first. A concurrent ordinary run registers before it
            # checks our marker, so at least one controller sees the other.
            own_prefix = f"backend-{self._detached_backend.replace(':', '-')}."
            if any(
                not token.name.startswith(own_prefix)
                for token in (self.path / "locks").glob("backend-*.*")
            ):
                self._release_detached_owner()
                raise WorkflowError(
                    "Another workflow is using a different persistence backend or database."
                )
            if existing is None:
                try:
                    self._create_detached_run(record)
                except Exception:
                    if self._read_detached_run() is None:
                        self._release_detached_owner()
                    raise
            else:
                self._write_detached_run(record)
                if existing.manifest and existing.manifest.job_epoch:
                    self._delete_detached_jobs(existing.manifest.job_epoch)
            return record

    def transition_detached_run(
        self,
        state: DetachedRunState,
        message: str | None = None,
        expected_state: DetachedRunState | None = None,
    ) -> DetachedRunRecord:
        with self.lock_detached_run():
            record = self.detached_run()
            if record is None:
                raise WorkflowError(
                    "No detached Snakemake execution is registered for this workflow "
                    "directory."
                )
            if expected_state is not None and record.state is not expected_state:
                raise WorkflowError(
                    "Cannot transition detached Snakemake execution from state "
                    f"{record.state.value!r}; expected {expected_state.value!r}."
                )
            record.state = state
            record.message = message
            self.save_detached_run(record)
            return record

    def save_detached_run(self, record: DetachedRunRecord) -> None:
        """Persist progress while the controller owns the workflow locks."""
        with self.lock_detached_run():
            self._check_detached_backend()
            previous = self._read_detached_run()
            if previous is None or (
                previous.manifest
                and record.manifest
                and (
                    previous.manifest.run_id != record.manifest.run_id
                    or previous.manifest.job_epoch != record.manifest.job_epoch
                )
            ):
                raise WorkflowError(
                    "The detached execution changed before it could be saved."
                )
            if record.active and not self._owner_path.exists():
                publish_json(self._owner_path, self._detached_backend)
            snapshot = record.model_copy(update={"updated_at": time.time()})
            if record.manifest:
                snapshot.manifest = record.manifest.model_copy(
                    update={"job_epoch": uuid4()}
                )
            self._write_detached_run(snapshot)
            record.updated_at = snapshot.updated_at
            if record.manifest:
                record.manifest.job_epoch = snapshot.manifest.job_epoch
            self._locked_job_epoch = None
            if previous.manifest and previous.manifest.job_epoch:
                self._delete_detached_jobs(previous.manifest.job_epoch)
            if not record.active:
                self._release_detached_owner()

    def save_detached_jobs(
        self, record: DetachedRunRecord, jobs: Iterable[DetachedJobRecord]
    ):
        """Persist only changed jobs while the controller holds the session lock."""
        if self._controller_thread is None:
            raise WorkflowError("Updating detached jobs requires the controller lock.")
        epoch = record.manifest.job_epoch
        if epoch is None:
            raise WorkflowError(
                "Checkpoint the legacy detached session before updating its jobs."
            )
        if self._locked_job_epoch != epoch:
            current = self._read_detached_run()
            if (
                current is None
                or current.manifest is None
                or current.manifest.job_epoch != epoch
            ):
                raise WorkflowError(
                    "The detached session changed before recording job progress."
                )
            self._locked_job_epoch = epoch
        self._write_detached_jobs(epoch, jobs)

    def delete_detached_run(self) -> bool:
        with self.lock_detached_run():
            self._check_detached_backend()
            previous = self._read_detached_run()
            deleted = self._delete_detached_run()
            self._release_detached_owner()
            if previous and previous.manifest and previous.manifest.job_epoch:
                self._delete_detached_jobs(previous.manifest.job_epoch)
            return deleted

    def metadata(self, target: Any) -> MetadataRecord | None:
        return self._read_record(self._get_key(target))

    def cleanup_metadata(self, target: Any) -> bool:
        self._clear_cache()
        key = self._get_key(target)
        self._unmark_incomplete(key)
        return self._delete_record(key)

    def started(self, job: Any, external_jobid: str | None = None) -> None:
        self._clear_cache()
        for f in job.output:
            self._mark_incomplete(self._get_key(f), external_jobid)

    async def finished(self, job: Any) -> None:
        """
        Unmark the outputs of a finished job as incomplete.

        Unless metadata is dropped, the main Snakemake process (or the remote
        executor with immediate submit) also stores a metadata record for each
        output. The input checksums of that record are computed once per job.

        Args:
            job (Any): The finished job.
        """
        self._clear_cache()

        if not self.dag.workflow.execution_settings.keep_metadata:
            for f in job.output:
                self._unmark_incomplete(self._get_key(f))
            return

        if (
            self.dag.workflow.exec_mode == ExecMode.DEFAULT
            or self.dag.workflow.remote_execution_settings.immediate_submit
        ):
            code = self._code(job.rule)
            input_files = self._input(job)
            log = self._log(job)
            params = self._params(job)
            shellcmd = job.shellcmd
            fallback_time = time.time()
            job_hash_val = hash(job)
            # input checksums do not depend on the output file, compute them once
            checksums = (
                {
                    str(infile): await infile.checksum(self.max_checksum_file_size)
                    for infile in job.input
                }
                if job.output
                else {}
            )
            checksums = {k: v for k, v in checksums.items() if v is not None}

            for f in job.output:
                key = self._get_key(f)
                endtime = (
                    (await f.mtime()).local_or_storage()
                    if await f.exists()
                    else fallback_time
                )

                record = self._read_record(key) or MetadataRecord()

                record.starttime = self._get_recorded_starttime(key) or fallback_time

                record.incomplete = False
                record.record_format_version = RECORD_FORMAT_VERSION
                record.rule = job.rule.name
                record.code = code
                record.input = input_files
                record.log = log
                record.params = params
                record.shellcmd = shellcmd
                record.endtime = endtime
                record.job_hash = job_hash_val
                record.input_checksums = checksums
                record.software = (
                    [
                        {"name": software.name, "version": software.version}
                        for software in job.software_env.report_software()
                        if not software.is_secondary
                    ]
                    if job.software_env is not None
                    else None
                )
                record.software_stack_hash = (
                    job.software_env.hash() if job.software_env else None
                )

                self._write_record(key, record)

        for f in job.output:
            self._unmark_incomplete(self._get_key(f))

    async def incomplete(self, job: Any) -> list[Any]:
        keys = [self._get_key(f) for f in job.output]
        marked_incomplete = self._filter_incomplete_keys(keys)

        if not marked_incomplete:
            return []

        async def is_incomplete(f):
            if self._get_key(f) in marked_incomplete and await f.exists():
                return f
            return None

        async with asyncio.TaskGroup() as tg:
            tasks = [tg.create_task(is_incomplete(f)) for f in job.output]

        return [t.result() for t in tasks if t.result() is not None]

    def external_jobids(self, job: Any) -> list[str]:
        keys = [self._get_key(f) for f in job.output]
        return list(self._get_external_jobids(keys))

    @property
    def locked(self) -> bool:
        inputfiles = set(str(f) for f in self.all_inputfiles())
        outputfiles = set(str(f) for f in self.all_outputfiles())

        for lock_type, key in self._read_locks():
            if lock_type == "input" and key in outputfiles:
                return True
            if lock_type == "output" and (key in outputfiles or key in inputfiles):
                return True
        return False

    @contextmanager
    def lock_warn_only(self):
        if self.locked:
            logger.info(
                "Error: Directory cannot be locked. Another Snakemake instance is running."
            )
        yield

    @contextmanager
    def lock(self):
        if self.locked:
            raise snakemake.exceptions.LockException()
        try:
            self._write_locks("input", (str(f) for f in self.all_inputfiles()))
            self._write_locks("output", (str(f) for f in self.all_outputfiles()))
            yield
        finally:
            self.unlock()

    def unlock(self) -> None:
        logger.debug("unlocking")
        self._delete_locks()

    def cleanup_locks(self) -> None:
        self.unlock()

    def deactivate_cache(self) -> None:
        self._clear_cache()

    def cleanup(self, job: Any) -> None:
        for f in job.output:
            self.cleanup_metadata(f)

    def has_metadata(self, job: Any) -> bool:
        return all(self.metadata(path) is not None for path in job.output)

    def has_outdated_metadata(self, job: Any) -> bool:
        return any(
            (m := self.metadata(path)) is not None
            and m.record_format_version < RECORD_FORMAT_VERSION
            for path in job.output
        )

    def rule(self, path: Any) -> str | None:
        return (m := self.metadata(path)) and m.rule

    def input(self, path: Any) -> list[str] | None:
        return (m := self.metadata(path)) and m.input

    def log(self, path: Any) -> list[str] | None:
        return (m := self.metadata(path)) and m.log

    def shellcmd(self, path: Any) -> str | None:
        return (m := self.metadata(path)) and m.shellcmd

    def params(self, path: Any) -> list[Any] | None:
        return (m := self.metadata(path)) and m.params

    def code(self, path: Any) -> str | None:
        return (m := self.metadata(path)) and m.code

    def record_format_version(self, path: Any) -> int | None:
        return (m := self.metadata(path)) and m.record_format_version

    def conda_env(self, path: Any) -> str | None:
        return (m := self.metadata(path)) and m.conda_env

    def container_img_url(self, path: Any) -> str | None:
        return (m := self.metadata(path)) and m.container_img_url

    def software_stack_hash(self, path: Any) -> str | None:
        return (m := self.metadata(path)) and m.software_stack_hash

    def input_checksums(self, job: Any, input_path: Any) -> set[Any]:
        def ensure_algorithm(checksum):
            return (
                checksum
                if checksum is None or ":" in checksum
                else f"sha256:{checksum}"
            )

        return set(
            (
                ensure_algorithm(m.input_checksums.get(input_path))
                if (m := self.metadata(output_path)) and m.input_checksums
                else None
            )
            for output_path in job.output
        )

    def code_changed(self, job: Any, file=None) -> Any:
        return _bool_or_gen(self._code_changed, job, file=file)

    def input_changed(self, job: Any, file=None) -> Any:
        return _bool_or_gen(self._input_changed, job, file=file)

    def software_stack_changed(self, job: Any, file=None) -> Any:
        return _bool_or_gen(self._software_stack_changed, job, file=file)

    def _code_changed(self, job, file=None) -> bool:
        fmt_version = self.record_format_version(file)
        if fmt_version is None or fmt_version < 3:
            return False
        recorded = self.code(file)
        return recorded is not None and recorded != self._code(job.rule)

    def _input_changed(self, job, file=None) -> bool:
        fmt_version = self.record_format_version(file)
        if fmt_version is None or fmt_version < 4:
            return False
        recorded = self.input(file)
        return recorded is not None and recorded != self._input(job)

    def _software_stack_changed(self, job, file=None) -> bool:
        fmt_version = self.record_format_version(file)
        if fmt_version is None or fmt_version < 5:
            # no reliable software stack hash stored (previous storage ignored pin files
            # and aux deploy files of conda envs as well as env modules)
            return False
        recorded = self.software_stack_hash(file)
        current = job.software_env.hash() if job.software_env is not None else None
        return recorded is not None and recorded != current

    def params_changed(self, job: Any, file=None) -> bool | ParamsChange:
        files = [file] if file is not None else job.output
        changes = NO_PARAMS_CHANGE
        new = set(self._params(job))

        for outfile in files:
            fmt_version = self.record_format_version(outfile)
            if fmt_version is None or fmt_version < 6:
                # no reliable params stored (version 4 refactored params storage
                # and version 6 fixed a bug in determination of whether params are
                # derived from e.g. input or output files). If they are,
                # there is the risk to store storage paths here. Derived param
                # changes will also be captured by input changes.
                continue
            recorded = self.params(outfile)
            if recorded is not None:
                old = set(recorded)
                changes |= ParamsChange(
                    only_old=old - new, only_new=new - old, files={outfile}
                )
        return changes

    @lru_cache()
    def _code(self, rule) -> str | None:
        # Scripts and notebooks are triggered by changes in the script mtime.
        # Changes to python and shell rules are triggered by changes in the plain text.
        if rule.shellcmd is not None:
            return rule.shellcmd
        if rule.run_func_src is not None:
            return rule.run_func_src
        return None

    @lru_cache()
    def _input(self, job) -> list[str]:
        def get_paths():
            for f in job.input:
                if f.is_storage:
                    yield f.storage_object.query
                elif is_flagged(f, "pipe"):
                    yield "<pipe>"
                elif is_flagged(f, "service"):
                    yield "<service>"
                else:
                    yield (
                        # get the true path instead of the cache path
                        get_flag_value(f, "sourcecache_entry")
                        if is_flagged(f, "sourcecache_entry")
                        else f
                    )

        return sorted(get_paths())

    @lru_cache()
    def _log(self, job) -> list[str]:
        return sorted(job.log)

    def _serialize_param_builtin(self, value: Any) -> str | object:
        if is_serializable(value):
            return repr(value)
        else:
            return UNREPRESENTABLE

    def _serialize_param_pandas(self, value: Any) -> str | object:
        import pandas as pd

        if isinstance(value, (pd.DataFrame, pd.Series, pd.Index)):
            return repr(pd.util.hash_pandas_object(value).tolist())
        return self._serialize_param_builtin(value)

    @property
    @lru_cache()
    def _serialize_param(self) -> Callable[[Any], str | object]:
        import importlib.util

        if importlib.util.find_spec("pandas") is not None:
            return self._serialize_param_pandas
        else:
            return self._serialize_param_builtin

    @lru_cache()
    def _params(self, job) -> list[Any]:
        return sorted(
            filter(
                lambda p: p is not UNREPRESENTABLE,
                (self._serialize_param(value) for value in job.non_derived_params),
            )
        )

    def all_outputfiles(self):
        from snakemake.jobs import jobfiles

        return jobfiles(self.dag.needrun_jobs(), "output")

    def all_inputfiles(self):
        from snakemake.jobs import jobfiles

        return jobfiles(self.dag.jobs, "input")

    @property
    def _iocache_filename(self):
        return os.path.join(self.iocache_path, "latest.pkl")

    def save_iocache(self) -> None:
        with open(self._iocache_filename, "wb") as handle:
            self.dag.workflow.iocache.save(handle)

    def load_iocache(self) -> None:
        if os.path.exists(self._iocache_filename):
            logger.info("Loading trusted IOCache from latest dry-run.")
            with open(self._iocache_filename, "rb") as handle:
                self.dag.workflow.iocache = IOCache.load(handle)

    def drop_iocache(self) -> None:
        try:
            os.remove(self._iocache_filename)
        except FileNotFoundError:
            pass

    @contextmanager
    def noop(self, *args):
        yield
