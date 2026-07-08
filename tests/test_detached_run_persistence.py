import json
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from snakemake_interface_common.exceptions import WorkflowError

from snakemake.exceptions import LockException
from snakemake.persistence import (
    DetachedJobProvenance,
    DetachedJobRecord,
    DetachedRunState,
    SourceArchiveInfo,
)
from snakemake.persistence.db import DbPersistence
from snakemake.persistence.file import FilePersistence


@pytest.mark.parametrize("persistence_cls", [FilePersistence, DbPersistence])
class TestDetachedRunPersistence:
    def test_create_read_and_delete_detached_run(self, persistence_cls):
        with tempfile.TemporaryDirectory() as tmpdirname:
            persistence = persistence_cls(
                dag=None, path=Path(tmpdirname) / ".snakemake"
            )

            record = persistence.begin_detached_run(
                executor="cluster-generic", message="waiting for attach"
            )

            assert record.state is DetachedRunState.DETACHING
            assert record.executor == "cluster-generic"
            assert record.namespace == str(persistence.path.absolute())
            assert record.message == "waiting for attach"
            assert record.created_at == record.updated_at

            persisted = persistence.detached_run()
            assert persisted is not None
            assert persisted.manifest.run_id == record.manifest.run_id
            assert persisted.executor == "cluster-generic"
            assert persisted.message == "waiting for attach"

            detached = persistence.transition_detached_run(
                DetachedRunState.DETACHED,
                message="ready for attach",
                expected_state=DetachedRunState.DETACHING,
            )
            assert detached.state is DetachedRunState.DETACHED
            assert detached.message == "ready for attach"
            assert detached.updated_at >= detached.created_at

            assert persistence.delete_detached_run()
            assert persistence.detached_run() is None
            assert not persistence.delete_detached_run()

    def test_create_detached_run_rejects_existing_active_record(self, persistence_cls):
        with tempfile.TemporaryDirectory() as tmpdirname:
            persistence = persistence_cls(
                dag=None, path=Path(tmpdirname) / ".snakemake"
            )
            persistence.begin_detached_run(executor="cluster-generic")

            with pytest.raises(WorkflowError, match="already registered"):
                persistence.begin_detached_run(executor="cluster-generic")

    def test_failed_record_can_be_replaced(self, persistence_cls):
        with tempfile.TemporaryDirectory() as tmpdirname:
            persistence = persistence_cls(
                dag=None, path=Path(tmpdirname) / ".snakemake"
            )
            persistence.begin_detached_run(executor="cluster-generic")
            persistence.transition_detached_run(
                DetachedRunState.FAILED,
                message="external job failed",
                expected_state=DetachedRunState.DETACHING,
            )

            replacement = persistence.begin_detached_run(executor="slurm")

            assert replacement.state is DetachedRunState.DETACHING
            assert replacement.executor == "slurm"
            assert replacement.message is None

    def test_transition_rejects_unexpected_state(self, persistence_cls):
        with tempfile.TemporaryDirectory() as tmpdirname:
            persistence = persistence_cls(
                dag=None, path=Path(tmpdirname) / ".snakemake"
            )
            persistence.begin_detached_run(executor="cluster-generic")

            with pytest.raises(WorkflowError, match="expected 'detached'"):
                persistence.transition_detached_run(
                    DetachedRunState.FAILED,
                    expected_state=DetachedRunState.DETACHED,
                )

    def test_concurrent_begin_has_one_winner(self, persistence_cls):
        with tempfile.TemporaryDirectory() as tmpdirname:
            path = Path(tmpdirname) / ".snakemake"
            persistence = [persistence_cls(dag=None, path=path) for _ in range(2)]
            barrier = threading.Barrier(2)

            def begin(index):
                barrier.wait()
                try:
                    persistence[index].begin_detached_run(executor=f"executor-{index}")
                    return True
                except WorkflowError:
                    return False

            with ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(begin, range(2)))

            assert sorted(results) == [False, True]

    def test_ordinary_unlock_preserves_detached_controller_lock(
        self, persistence_cls, tmp_path
    ):
        path = tmp_path / ".snakemake"
        controller = persistence_cls(path=path)
        newcomer = persistence_cls(path=path)

        with controller.lock_detached_run():
            newcomer.unlock()
            with pytest.raises(LockException), newcomer.lock_detached_run():
                pass

        with newcomer.lock_detached_run():
            pass

    def test_persist_job_progress_and_complete_session(self, persistence_cls, tmp_path):
        path = tmp_path / ".snakemake"
        persistence = persistence_cls(dag=None, path=path)
        record = persistence.begin_detached_run(executor="cluster-generic")
        job = DetachedJobRecord(
            members=["job-uuid"],
            inputs=["link"],
            input_symlinks={"link": "target"},
            outputs=["out.txt"],
            provenance={
                "job-uuid": DetachedJobProvenance(
                    params=[("p", "'old'")], shellcmd="echo old", code="echo {params.p}"
                )
            },
        )
        assert not record.manifest.started
        record.manifest.started = True
        record.manifest.jobs.append(job)
        persistence.save_detached_run(record)

        reopened = persistence_cls(dag=None, path=path)
        reserved = reopened.detached_run()
        assert reserved.manifest.run_id == record.manifest.run_id
        assert reserved.manifest.started
        assert reserved.manifest.jobs == [job]
        assert reserved.manifest.owned_input_keys == {"link", "target"}
        assert reserved.manifest.pending_outputs == {"out.txt"}
        assert reserved.manifest.jobs[0].external_jobid is None
        assert reserved.manifest.jobs[0].attempt is None

        reserved.manifest.jobs[0].external_jobid = "42"
        reserved.manifest.jobs[0].attempt = 2
        reserved.manifest.jobs[0].postprocessed = True
        reserved.manifest.source_archive = SourceArchiveInfo("sources.tar.xz", "abc")
        reserved.manifest.jobs_finished = True
        reserved.manifest.success_hook_started = True
        reserved.manifest.completed = True
        reopened.save_detached_run(reserved)
        completed = persistence.detached_run()
        assert completed.completed
        assert not completed.active
        assert completed.manifest.pending_outputs == set()
        assert completed.manifest.jobs[0].external_jobid == "42"
        assert completed.manifest == reserved.manifest
        assert persistence.delete_detached_run()
        assert not persistence.delete_detached_run()


def test_db_reads_legacy_detached_run(tmp_path):
    import sqlite3

    path = tmp_path / ".snakemake"
    path.mkdir()
    with sqlite3.connect(path / "metadata.db") as conn:
        conn.execute(
            "CREATE TABLE snakemake_detached_runs (namespace TEXT PRIMARY KEY, "
            "state TEXT, created_at FLOAT, updated_at FLOAT, executor TEXT, message TEXT)"
        )
        conn.execute(
            "INSERT INTO snakemake_detached_runs VALUES (?, 'DETACHED', 1, 2, 'test', NULL)",
            (str(path),),
        )

    record = DbPersistence(dag=None, path=path).detached_run()
    assert record.state is DetachedRunState.DETACHED
    assert record.manifest is None


def test_file_detached_run_rejects_corrupted_record(tmp_path):
    persistence = FilePersistence(dag=None, path=tmp_path / ".snakemake")
    Path(persistence._detached_run_path).write_text("{")

    with pytest.raises(WorkflowError, match="is corrupted"):
        persistence.detached_run()


def test_file_detached_run_rejects_namespace_mismatch(tmp_path):
    persistence = FilePersistence(dag=None, path=tmp_path / ".snakemake")
    persistence.begin_detached_run(executor="cluster-generic")
    record_path = Path(persistence._detached_run_path)
    record = json.loads(record_path.read_text())
    record["namespace"] = str(tmp_path / "somewhere-else" / ".snakemake")
    record_path.write_text(json.dumps(record))

    with pytest.raises(WorkflowError, match="belongs to persistence namespace"):
        persistence.detached_run()


@pytest.mark.parametrize("backend", [FilePersistence, DbPersistence])
def test_competing_controllers_replace_terminal_session_once(backend, tmp_path):
    path = tmp_path / ".snakemake"
    a, b = (backend(path=path) for _ in range(2))
    a.begin_detached_run("old")
    a.transition_detached_run(DetachedRunState.FAILED)
    barrier = threading.Barrier(2)

    def replace(store):
        barrier.wait()
        try:
            return store.begin_detached_run("new").manifest.run_id
        except WorkflowError:
            return None

    with ThreadPoolExecutor(2) as pool:
        winners = [r for r in pool.map(replace, [a, b]) if r]
    assert winners == [a.detached_run().manifest.run_id]


@pytest.mark.parametrize("backend", [FilePersistence, DbPersistence])
def test_incremental_jobs_survive_reopen_and_checkpoint(backend, tmp_path, monkeypatch):
    path = tmp_path / ".snakemake"
    p = backend(path=path)
    jobs = [
        DetachedJobRecord(members=[str(i)], inputs=[], outputs=[str(i)])
        for i in range(50)
    ]
    with p.lock_detached_run():
        run = p.begin_detached_run("test")
        run.manifest.jobs.extend(jobs)
        with monkeypatch.context() as patch:

            def whole_snapshot(*args):
                pytest.fail("job progress rewrote the session snapshot")

            patch.setattr(p, "_write_detached_run", whole_snapshot)
            p.save_detached_jobs(run, jobs)
            for job in jobs:
                job.external_jobid = job.outputs[0]
                p.save_detached_jobs(run, [job])
        other = backend(path=path)
        assert {j.external_jobid for j in other.detached_run().manifest.jobs} == set(
            map(str, range(50))
        )
        p.save_detached_run(run)
        assert other.detached_run() == run
        p.delete_detached_run()
        assert other.detached_run() is None


@pytest.mark.parametrize("backend", [FilePersistence, DbPersistence])
def test_relative_namespace_survives_chdir(tmp_path, monkeypatch, backend):
    monkeypatch.chdir(tmp_path)
    p = backend(path=Path(".snakemake"))
    with p.lock_detached_run():
        run = p.begin_detached_run("test")
        other = tmp_path / "other"
        other.mkdir()
        monkeypatch.chdir(other)
        assert p.detached_run() == run
    assert not (tmp_path / ".snakemake/locks/detached-run.lock").exists()


def test_backend_switch_and_concurrent_registration(tmp_path):
    path = tmp_path / ".snakemake"
    stores = [
        FilePersistence(path=path),
        DbPersistence(path=path),
        DbPersistence(path=path, db_url=f"sqlite:///{tmp_path / 'other.db'}"),
    ]
    for owner in stores:
        run = owner.begin_detached_run("test")
        for other in stores:
            if other is not owner:
                with pytest.raises(
                    WorkflowError, match="different persistence backend"
                ):
                    other.detached_run()
        assert owner.detached_run() == run
        owner.delete_detached_run()
    with stores[0].register_workflow_backend():
        with pytest.raises(WorkflowError, match="different persistence backend"):
            stores[1].begin_detached_run("test")
    assert stores[1].begin_detached_run("test").active


def test_two_database_upgrades_can_create_detached_tables(tmp_path):
    from sqlalchemy import event
    from sqlalchemy.engine import Engine

    p = DbPersistence(path=tmp_path)
    with p.engine.begin() as conn:
        conn.exec_driver_sql("DROP TABLE snakemake_detached_runs")
        conn.exec_driver_sql("DROP TABLE snakemake_detached_jobs")
    barrier = threading.Barrier(2, timeout=10)

    def synchronize_creates(conn, cursor, statement, *args):
        if statement.lstrip().startswith("CREATE TABLE snakemake_detached_"):
            barrier.wait()

    event.listen(Engine, "before_cursor_execute", synchronize_creates)
    try:
        with ThreadPoolExecutor(2) as pool:
            stores = list(pool.map(lambda _: DbPersistence(path=tmp_path), range(2)))
    finally:
        event.remove(Engine, "before_cursor_execute", synchronize_creates)
    assert all(p.detached_run() is None for p in stores)


def test_file_publication_syncs_directory(tmp_path, monkeypatch):
    from snakemake.persistence import detached

    paths = []
    monkeypatch.setattr(detached, "sync_directory", paths.append)
    p = FilePersistence(path=tmp_path)
    with p.lock_detached_run():
        run = p.begin_detached_run("test")
        assert paths.count(tmp_path) >= 2  # owner and session
        p.save_detached_jobs(
            run, [DetachedJobRecord(members=["j"], inputs=[], outputs=["out"])]
        )
        assert paths[-1] == p._job_directory(run.manifest.job_epoch)


@pytest.mark.parametrize(
    "owner_cls,other_cls",
    [(FilePersistence, DbPersistence), (DbPersistence, FilePersistence)],
)
def test_markerless_legacy_session_is_visible_to_default_backends(
    owner_cls, other_cls, tmp_path
):
    owner, other = owner_cls(path=tmp_path), other_cls(path=tmp_path)
    owner.begin_detached_run("test")
    owner._owner_path.unlink()
    with pytest.raises(WorkflowError, match="detached execution uses"):
        other.begin_detached_run("test")
    assert owner.detached_run().active


def test_missing_session_with_owner_marker_fails_closed(tmp_path):
    p = FilePersistence(path=tmp_path)
    p.begin_detached_run("test")
    p._detached_run_path.unlink()
    with pytest.raises(WorkflowError, match="session is missing"):
        p.detached_run()


def test_database_in_memory_cannot_reserve_workdir(tmp_path):
    p = DbPersistence(path=tmp_path, db_url="sqlite:///:memory:")
    with pytest.raises(WorkflowError, match="persistent database"):
        p.begin_detached_run("test")
    assert not p._owner_path.exists()
