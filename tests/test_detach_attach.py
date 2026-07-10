import json
import os
from contextlib import contextmanager
from functools import partial
from pathlib import Path

import pytest

from snakemake import api, cli
from snakemake.dag import DAG
from snakemake.persistence import DetachedRunState
from snakemake.persistence.db import DbPersistence
from snakemake.persistence.file import FilePersistence
from snakemake.settings.enums import PersistenceBackend
from snakemake.settings import types as settings
from snakemake.storage import StorageRegistry
from snakemake_interface_common.exceptions import ApiError, WorkflowError
from snakemake_interface_executor_plugins.executors.base import (
    AbstractExecutor,
    SubmittedJobInfo,
)
from snakemake_interface_executor_plugins.registry import ExecutorPluginRegistry
from snakemake_interface_executor_plugins.executors.real import RealExecutor
from snakemake_interface_executor_plugins.registry.plugin import Plugin
from snakemake_interface_executor_plugins.settings import CommonSettings

FAKE_EXECUTOR = "fake-detach"
UNSUPPORTED_EXECUTOR = "fake-no-detach"


class FakeDetachExecutor(AbstractExecutor):
    submitted = []
    attached = []
    cancelled = False
    detach_calls = 0
    shutdown_called = False
    attach_behavior = "success"
    persist_jobids = True
    detach_raises = False

    @classmethod
    def reset(cls):
        cls.submitted = []
        cls.attached = []
        cls.cancelled = False
        cls.detach_calls = 0
        cls.shutdown_called = False
        cls.attach_behavior = "success"
        cls.persist_jobids = True
        cls.detach_raises = False

    @staticmethod
    def write_outputs(job):
        jobs = job.jobs if job.is_group() else (job,)
        for member in jobs:
            for output in member.output:
                path = Path(str(output))
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("completed\n")

    def run_job(self, job):
        external_jobid = f"external-{job.jobid}"
        self.__class__.submitted.append(external_jobid)
        if self.__class__.persist_jobids:
            job.register(external_jobid=external_jobid)
        job_info = SubmittedJobInfo(job=job, external_jobid=external_jobid)
        self.report_job_submission(job_info)
        if not self.workflow.execution_settings.detach:
            self.write_outputs(job)
            self.report_job_success(job_info)

    def attach_job(self, job_info: SubmittedJobInfo):
        if self.__class__.attach_behavior == "raise" or (
            self.__class__.attach_behavior == "raise_after_first"
            and self.__class__.attached
        ):
            raise WorkflowError("simulated attach setup failure")
        self.__class__.attached.append(job_info.external_jobid)
        if self.__class__.attach_behavior == "lost_monitor":
            self.workflow.scheduler.executor_error_callback(
                WorkflowError("simulated failure monitoring external jobs")
            )
        elif self.__class__.attach_behavior == "failed":
            self.report_job_error(job_info, msg="simulated external failure")
        else:
            self.write_outputs(job_info.job)
            self.report_job_success(job_info)

    def detach(self):
        self.__class__.detach_calls += 1
        if self.__class__.detach_raises:
            raise WorkflowError("simulated detach failure")

    def shutdown(self):
        self.__class__.shutdown_called = True

    def cancel(self):
        self.__class__.cancelled = True

    def handle_job_success(self, job):
        pass

    def handle_job_error(self, job):
        pass


class UnsupportedDetachExecutor(AbstractExecutor):
    def run_job(self, job):
        pass

    def shutdown(self):
        pass

    def cancel(self):
        pass

    def handle_job_success(self, job):
        pass

    def handle_job_error(self, job):
        pass


@contextmanager
def fake_executor_plugin(executor=FakeDetachExecutor):
    registry = ExecutorPluginRegistry()
    old_plugin = registry.plugins.get(FAKE_EXECUTOR)
    registry.plugins[FAKE_EXECUTOR] = Plugin(
        _name=FAKE_EXECUTOR,
        executor=executor,
        common_settings=CommonSettings(
            non_local_exec=True,
            implies_no_shared_fs=False,
            job_deploy_sources=False,
            auto_deploy_default_storage_provider=False,
        ),
        _executor_settings_cls=None,
    )
    try:
        yield
    finally:
        if old_plugin is None:
            registry.plugins.pop(FAKE_EXECUTOR, None)
        else:
            registry.plugins[FAKE_EXECUTOR] = old_plugin


@contextmanager
def unsupported_executor_plugin():
    registry = ExecutorPluginRegistry()
    old_plugin = registry.plugins.get(UNSUPPORTED_EXECUTOR)
    registry.plugins[UNSUPPORTED_EXECUTOR] = Plugin(
        _name=UNSUPPORTED_EXECUTOR,
        executor=UnsupportedDetachExecutor,
        common_settings=CommonSettings(
            non_local_exec=True,
            implies_no_shared_fs=False,
            job_deploy_sources=False,
            auto_deploy_default_storage_provider=False,
        ),
        _executor_settings_cls=None,
    )
    try:
        yield
    finally:
        if old_plugin is None:
            registry.plugins.pop(UNSUPPORTED_EXECUTOR, None)
        else:
            registry.plugins[UNSUPPORTED_EXECUTOR] = old_plugin


def write_snakefile(workdir: Path):
    (workdir / "Snakefile").write_text("""
rule all:
    output:
        "out.txt"
    shell:
            "echo should-not-run > {output}"
""")


def execute(
    workdir: Path,
    *,
    detach: bool = False,
    attach: bool = False,
    lock: bool = True,
    ignore_incomplete: bool = False,
    force_incomplete: bool = False,
    forceall: bool = False,
    no_hooks: bool = False,
    storage_settings=None,
    executor: str = FAKE_EXECUTOR,
    nodes: int = 1,
    targets=(),
    backend: PersistenceBackend = PersistenceBackend.FILE,
    pseudo_executor: str | None = None,
):
    with api.SnakemakeApi() as snakemake_api:
        workflow_api = snakemake_api.workflow(
            resource_settings=settings.ResourceSettings(cores=1, nodes=nodes),
            snakefile=workdir / "Snakefile",
            workdir=workdir,
            storage_settings=storage_settings,
            workflow_settings=settings.WorkflowSettings(persistence_backend=backend),
        )
        dag_api = workflow_api.dag(
            settings.DAGSettings(
                force_incomplete=force_incomplete,
                targets=set(targets),
                forceall=forceall,
            )
        )
        dag_api.execute_workflow(
            executor=executor,
            pseudo_executor=pseudo_executor,
            execution_settings=settings.ExecutionSettings(
                detach=detach,
                attach=attach,
                lock=lock,
                ignore_incomplete=ignore_incomplete,
                no_hooks=no_hooks,
            ),
        )


def detached_state(workdir: Path):
    record = json.loads((workdir / ".snakemake" / "detached-run.json").read_text())
    return DetachedRunState(record["state"])


@pytest.fixture(params=[PersistenceBackend.FILE, PersistenceBackend.DB])
def backend(request):
    return request.param


def persistence_at(workdir: Path, backend: PersistenceBackend):
    cls = FilePersistence if backend is PersistenceBackend.FILE else DbPersistence
    return cls(path=workdir / ".snakemake")


def test_detach_persists_external_job_and_does_not_cancel(tmp_path):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        execute(tmp_path, detach=True)

    assert FakeDetachExecutor.submitted == ["external-0"]
    assert FakeDetachExecutor.detach_calls == 1
    assert not FakeDetachExecutor.cancelled
    assert (tmp_path / ".snakemake" / "detached-run.json").exists()
    assert detached_state(tmp_path) is DetachedRunState.DETACHED
    assert not (tmp_path / "out.txt").exists()


def test_attach_adopts_external_job_without_resubmitting(tmp_path):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        execute(tmp_path, detach=True)
        execute(tmp_path, attach=True)

    assert FakeDetachExecutor.submitted == ["external-0"]
    assert FakeDetachExecutor.attached == ["external-0"]
    assert (tmp_path / "out.txt").read_text() == "completed\n"
    assert not (tmp_path / ".snakemake" / "detached-run.json").exists()


def run_cli(*args):
    with pytest.raises(SystemExit) as result:
        cli.main(list(args))
    return result.value.code


def test_cli_attach_rejects_deletion_and_can_resume(tmp_path, monkeypatch, backend):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "Snakefile").write_text("""
rule consume:
    input: "in.txt"
    output: "out.txt"
    shell: "cp {input} {output}"

rule prepare:
    output: "in.txt"
    shell: "touch {output}"

rule unrelated:
    output: "other.txt"
    shell: "touch {output}"
""")
    input_file = tmp_path / "in.txt"
    input_file.write_text("input for the remote job\n")
    profile = tmp_path / "profile.yaml"
    profile.write_text(
        f"executor: {FAKE_EXECUTOR}\njobs: 1\ndetach: true\npersistence-backend: {backend}\n"
    )
    args = ["--profile", str(profile)]
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        assert run_cli(*args) == 0
        persistence = persistence_at(tmp_path, backend)
        assert persistence.detached_run().state is DetachedRunState.DETACHED
        assert len(FakeDetachExecutor.submitted) == 1

        assert run_cli(*args, "--attach", "--delete-all-output") == 1
        delete = ["--delete-all-output", "--persistence-backend", str(backend)]
        assert run_cli(*delete, "--dry-run") == 0
        assert run_cli(*delete) == 1
        other = tmp_path / "other.txt"
        other.touch()
        assert run_cli(*delete, "other.txt") == 0
        assert not other.exists()
        assert input_file.read_text() == "input for the remote job\n"
        assert persistence.detached_run().state is DetachedRunState.DETACHED
        assert not FakeDetachExecutor.attached

        assert run_cli(*args, "--attach") == 0

    assert len(FakeDetachExecutor.submitted) == 1
    assert FakeDetachExecutor.attached == FakeDetachExecutor.submitted
    assert (tmp_path / "out.txt").read_text() == "completed\n"
    assert persistence.detached_run() is None


def test_cli_report_after_run_requires_completing_attach(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "Snakefile").write_text("""
rule work:
    output: report("out.txt")
    shell: "touch {output}"
""")
    args = ["--executor", FAKE_EXECUTOR, "--jobs", "1"]
    report_args = ["--report", "report.html", "--report-after-run"]
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        assert run_cli(*args, "--detach", *report_args) == 1
        assert not FakeDetachExecutor.submitted
        assert not (tmp_path / ".snakemake").exists()
        assert not (tmp_path / "report.html").exists()

        assert run_cli(*args, "--detach") == 0
        assert run_cli(*args, "--attach", *report_args) == 0

    assert (tmp_path / "report.html").is_file()
    assert (tmp_path / "out.txt").is_file()


def test_detach_rejects_local_executor(tmp_path):
    write_snakefile(tmp_path)

    with api.SnakemakeApi() as snakemake_api:
        workflow_api = snakemake_api.workflow(
            resource_settings=settings.ResourceSettings(cores=1),
            snakefile=tmp_path / "Snakefile",
            workdir=tmp_path,
        )
        dag_api = workflow_api.dag()
        with pytest.raises(ApiError, match="non-local executor"):
            dag_api.execute_workflow(
                execution_settings=settings.ExecutionSettings(detach=True)
            )


def test_detach_rejects_executor_without_both_hooks(tmp_path):
    write_snakefile(tmp_path)

    with (
        unsupported_executor_plugin(),
        pytest.raises(ApiError, match="does not support experimental detach/attach"),
    ):
        execute(tmp_path, detach=True, executor=UNSUPPORTED_EXECUTOR)


def test_attach_rejects_missing_session(tmp_path):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()

    with (
        fake_executor_plugin(),
        pytest.raises(WorkflowError, match="No detached Snakemake execution"),
    ):
        execute(tmp_path, attach=True)


def test_attach_adopts_job_that_completed_while_detached(tmp_path, backend):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        execute(tmp_path, detach=True, backend=backend)
        (tmp_path / "out.txt").write_text("completed externally\n")
        persistence = persistence_at(tmp_path, backend)
        persistence._unmark_incomplete("out.txt")
        execute(tmp_path, attach=True, backend=backend)

    assert len(FakeDetachExecutor.submitted) == 1
    assert len(FakeDetachExecutor.attached) == 1
    assert persistence.detached_run() is None


def test_attach_adopts_group_as_one_execution_unit(tmp_path):
    (tmp_path / "Snakefile").write_text("""
rule b:
    input: "a.txt"
    output: "b.txt"
    group: "g"
    shell: "cat {input} > {output}"

rule a:
    output: "a.txt"
    group: "g"
    shell: "echo a > {output}"
""")
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        execute(tmp_path, detach=True)
        execute(tmp_path, attach=True)

    assert len(FakeDetachExecutor.submitted) == 1
    assert len(FakeDetachExecutor.attached) == 1
    assert (tmp_path / "a.txt").exists()
    assert (tmp_path / "b.txt").exists()


def test_detach_defers_conventional_local_target_rule(tmp_path):
    (tmp_path / "Snakefile").write_text("""
rule all:
    input: "remote.txt"

rule remote:
    output: "remote.txt"
    shell: "echo should-not-run > {output}"
""")
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        execute(tmp_path, detach=True)
        execute(tmp_path, attach=True)

    assert len(FakeDetachExecutor.submitted) == 1
    assert len(FakeDetachExecutor.attached) == 1
    assert (tmp_path / "remote.txt").exists()


def test_detach_defers_independent_local_job(tmp_path):
    (tmp_path / "Snakefile").write_text("""
localrules: local_job

rule all:
    input: "remote.txt", "local.txt"

rule remote:
    output: "remote.txt"
    shell: "echo should-not-run > {output}"

rule local_job:
    output: "local.txt"
    shell: "echo local > {output}"
""")
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        execute(tmp_path, detach=True)
        assert not (tmp_path / "local.txt").exists()
        execute(tmp_path, attach=True)

    assert (tmp_path / "remote.txt").exists()
    assert (tmp_path / "local.txt").read_text().strip() == "local"


def test_detach_rejects_when_only_local_jobs_are_ready(tmp_path):
    (tmp_path / "Snakefile").write_text("""
localrules: local_job

rule local_job:
    output: "local.txt"
    shell: "echo local > {output}"
""")
    FakeDetachExecutor.reset()

    with (
        fake_executor_plugin(),
        pytest.raises(WorkflowError, match="No runnable non-local jobs"),
    ):
        execute(tmp_path, detach=True)

    assert not (tmp_path / ".snakemake" / "detached-run.json").exists()


def test_attach_completes_jobs_not_submitted_before_detach(tmp_path):
    (tmp_path / "Snakefile").write_text("""
rule all:
    input: "one.txt", "two.txt"

rule one:
    output: "one.txt"
    shell: "echo should-not-run > {output}"

rule two:
    output: "two.txt"
    shell: "echo should-not-run > {output}"
""")
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        execute(tmp_path, detach=True, nodes=1)
        assert len(FakeDetachExecutor.submitted) == 1
        record_path = tmp_path / ".snakemake" / "detached-run.json"
        record = json.loads(record_path.read_text())
        record["state"] = DetachedRunState.DETACHING.value
        record_path.write_text(json.dumps(record))
        execute(tmp_path, attach=True, nodes=1)

    assert len(FakeDetachExecutor.submitted) == 2
    assert len(FakeDetachExecutor.attached) == 1
    assert (tmp_path / "one.txt").exists()
    assert (tmp_path / "two.txt").exists()


def test_attach_failure_persists_terminal_state(tmp_path):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        execute(tmp_path, detach=True)
        FakeDetachExecutor.attach_behavior = "failed"
        with pytest.raises(WorkflowError, match="did not complete successfully"):
            execute(tmp_path, attach=True)
        assert detached_state(tmp_path) is DetachedRunState.FAILED
        with pytest.raises(WorkflowError, match="has already failed"):
            execute(tmp_path, attach=True)

        FakeDetachExecutor.attach_behavior = "success"
        execute(tmp_path, detach=True, force_incomplete=True)
        assert detached_state(tmp_path) is DetachedRunState.DETACHED


def test_attach_setup_failure_leaves_jobs_retryable(tmp_path):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        execute(tmp_path, detach=True)
        FakeDetachExecutor.attach_behavior = "raise"
        with pytest.raises(WorkflowError, match="left running"):
            execute(tmp_path, attach=True)

    assert detached_state(tmp_path) is DetachedRunState.DETACHED
    assert FakeDetachExecutor.detach_calls == 2
    assert not FakeDetachExecutor.cancelled


@pytest.mark.parametrize("rollback_fails", [False, True])
def test_partial_attach_setup_failure_can_be_retried(tmp_path, rollback_fails):
    (tmp_path / "Snakefile").write_text("""
rule all:
    input: "one.txt", "two.txt"

rule one:
    output: "one.txt"
    shell: "echo should-not-run > {output}"

rule two:
    output: "two.txt"
    shell: "echo should-not-run > {output}"
""")
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        execute(tmp_path, detach=True, nodes=2)
        FakeDetachExecutor.attach_behavior = "raise_after_first"
        FakeDetachExecutor.detach_raises = rollback_fails
        with pytest.raises(WorkflowError, match="left running") as failure:
            execute(tmp_path, attach=True, nodes=2)
        if rollback_fails:
            assert "simulated attach setup failure" in str(failure.value)
            assert "simulated detach failure" in str(failure.value)
        assert len(FakeDetachExecutor.attached) == 1
        assert detached_state(tmp_path) is DetachedRunState.DETACHED

        FakeDetachExecutor.attach_behavior = "success"
        FakeDetachExecutor.detach_raises = False
        execute(tmp_path, attach=True, nodes=2)

    assert len(FakeDetachExecutor.submitted) == 2
    assert not FakeDetachExecutor.cancelled
    assert not (tmp_path / ".snakemake" / "detached-run.json").exists()


def test_detach_missing_external_id_cancels_and_preserves_claims(tmp_path):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()
    FakeDetachExecutor.persist_jobids = False

    with (
        fake_executor_plugin(),
        pytest.raises(WorkflowError, match="did not persist external job IDs"),
    ):
        execute(tmp_path, detach=True)

    assert FakeDetachExecutor.cancelled
    assert detached_state(tmp_path) is DetachedRunState.DETACHING
    with fake_executor_plugin():
        with pytest.raises(
            WorkflowError, match="without recording their external job IDs"
        ):
            execute(tmp_path, attach=True)
    assert FakeDetachExecutor.submitted == ["external-0"]
    assert not FakeDetachExecutor.attached


def test_detach_hook_failure_cancels_and_remains_recoverable(tmp_path):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()
    FakeDetachExecutor.detach_raises = True

    with (
        fake_executor_plugin(),
        pytest.raises(WorkflowError, match="simulated detach failure"),
    ):
        execute(tmp_path, detach=True)

    assert FakeDetachExecutor.cancelled
    assert detached_state(tmp_path) is DetachedRunState.DETACHING


def test_attach_rejects_executor_mismatch(tmp_path):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        execute(tmp_path, detach=True)
        record_path = tmp_path / ".snakemake" / "detached-run.json"
        record = json.loads(record_path.read_text())
        record["executor"] = "different-executor"
        record_path.write_text(json.dumps(record))
        with pytest.raises(WorkflowError, match="current executor"):
            execute(tmp_path, attach=True)


def test_attach_rejects_inconsistent_group_external_ids(tmp_path):
    (tmp_path / "Snakefile").write_text("""
rule b:
    input: "a.txt"
    output: "b.txt"
    group: "g"
    shell: "cat {input} > {output}"

rule a:
    output: "a.txt"
    group: "g"
    shell: "echo a > {output}"
""")
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        execute(tmp_path, detach=True)
        persistence = FilePersistence(dag=None, path=tmp_path / ".snakemake")
        persistence._mark_incomplete("a.txt", "different-external-id")
        with pytest.raises(WorkflowError, match="Multiple different external jobids"):
            execute(tmp_path, attach=True)


def test_attach_retry_after_completed_record_could_not_be_deleted(
    tmp_path, backend, monkeypatch
):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()
    persistence = persistence_at(tmp_path, backend)
    cleanups = []
    cleanup = DAG.cleanup_workdir

    def cleanup_workdir(dag):
        cleanups.append(dag.workflow.persistence.detached_run())
        cleanup(dag)

    def fail_delete(persistence):
        raise OSError("simulated delete failure")

    monkeypatch.setattr(DAG, "cleanup_workdir", cleanup_workdir)

    with fake_executor_plugin():
        execute(tmp_path, detach=True, backend=backend)
        with monkeypatch.context() as patch:
            patch.setattr(type(persistence), "delete_detached_run", fail_delete)
            with pytest.raises(OSError, match="simulated delete failure"):
                execute(tmp_path, attach=True, backend=backend)

        assert persistence.detached_run().completed
        execute(tmp_path, attach=True, backend=backend)

    assert len(cleanups) == 1
    assert cleanups[0].manifest.jobs[0].postprocessed
    assert FakeDetachExecutor.submitted == ["external-0"]
    assert FakeDetachExecutor.attached == ["external-0"]
    assert persistence.detached_run() is None


def test_attach_retries_cleanup_after_jobs_were_postprocessed(
    tmp_path, backend, monkeypatch
):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()
    persistence = persistence_at(tmp_path, backend)
    run = partial(execute, tmp_path, forceall=True, backend=backend)

    def fail_cleanup(dag):
        raise OSError("simulated workdir cleanup failure")

    with fake_executor_plugin():
        run(detach=True)
        with monkeypatch.context() as patch:
            patch.setattr(DAG, "cleanup_workdir", fail_cleanup)
            with pytest.raises(OSError, match="simulated workdir cleanup failure"):
                run(attach=True)

        record = persistence.detached_run()
        assert record.active
        assert record.manifest.jobs[0].postprocessed
        run(attach=True)

    assert FakeDetachExecutor.submitted == ["external-0"]
    assert FakeDetachExecutor.attached == ["external-0"]
    assert persistence.detached_run() is None


def test_attach_monitor_failure_preserves_running_job_ownership(tmp_path, backend):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()
    persistence = persistence_at(tmp_path, backend)

    with fake_executor_plugin():
        execute(tmp_path, detach=True, backend=backend)
        FakeDetachExecutor.attach_behavior = "lost_monitor"
        with pytest.raises(WorkflowError):
            execute(tmp_path, attach=True, backend=backend)

        assert persistence.detached_run().active
        with pytest.raises(WorkflowError, match="owned by a detached execution"):
            execute(tmp_path, executor="local", backend=backend)

        FakeDetachExecutor.attach_behavior = "success"
        execute(tmp_path, attach=True, backend=backend)

    assert FakeDetachExecutor.submitted == ["external-0"]
    assert FakeDetachExecutor.attached == ["external-0", "external-0"]
    assert persistence.detached_run() is None


def test_attach_requires_all_outstanding_jobs(tmp_path, backend):
    (tmp_path / "Snakefile").write_text("""
rule all:
    input: "a.txt", "b.txt"

rule a:
    output: "a.txt"
    shell: "touch {output}"

rule b:
    output: "b.txt"
    shell: "touch {output}"
""")
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        execute(tmp_path, detach=True, nodes=2, backend=backend)
        persistence = persistence_at(tmp_path, backend)
        run = persistence.detached_run()
        with pytest.raises(
            WorkflowError, match="does not contain all outstanding.*b.txt"
        ):
            execute(tmp_path, attach=True, targets=["a.txt"], backend=backend)

        assert persistence.detached_run() == run
        assert not FakeDetachExecutor.attached
        execute(tmp_path, attach=True, nodes=2, backend=backend)

    assert len(FakeDetachExecutor.submitted) == 2
    assert set(FakeDetachExecutor.attached) == set(FakeDetachExecutor.submitted)
    assert persistence.detached_run() is None


def test_ordinary_run_protects_detached_outputs_and_allows_unrelated_jobs(
    tmp_path, backend
):
    write_snakefile(tmp_path)
    with (tmp_path / "Snakefile").open("a") as snakefile:
        snakefile.write("""
rule unrelated:
    output: "other.txt"
    shell: "touch {output}"
""")
    FakeDetachExecutor.reset()

    with fake_executor_plugin():
        execute(tmp_path, detach=True, backend=backend)
        persistence = persistence_at(tmp_path, backend)
        run = persistence.detached_run()
        for lock in (True, False):
            with pytest.raises(WorkflowError, match="owned by a detached execution"):
                execute(tmp_path, executor="local", lock=lock, backend=backend)

        assert not (tmp_path / "out.txt").exists()
        execute(tmp_path, executor="local", targets=["other.txt"], backend=backend)
        assert (tmp_path / "other.txt").exists()
        assert persistence.detached_run() == run
        execute(tmp_path, attach=True, backend=backend)

    assert FakeDetachExecutor.submitted == ["external-0"]
    assert FakeDetachExecutor.attached == ["external-0"]
    assert persistence.detached_run() is None


def test_attach_preserves_legacy_run_without_ownership_information(tmp_path):
    write_snakefile(tmp_path)
    persistence = persistence_at(tmp_path, PersistenceBackend.FILE)
    run = persistence.begin_detached_run(executor=FAKE_EXECUTOR)
    run.manifest = None
    persistence.save_detached_run(run)
    with fake_executor_plugin():
        with pytest.raises(WorkflowError, match="predates job ownership tracking"):
            execute(tmp_path, attach=True)

    assert persistence.detached_run() == run


@pytest.mark.parametrize("pseudo_executor", ["dryrun", "touch"])
def test_detach_attach_rejects_pseudo_executor(tmp_path, pseudo_executor):
    write_snakefile(tmp_path)
    with fake_executor_plugin():
        with pytest.raises(
            ApiError, match="cannot be combined with --dry-run or --touch"
        ):
            execute(tmp_path, detach=True, pseudo_executor=pseudo_executor)


@pytest.mark.parametrize(
    "execution_kwargs, message",
    [
        ({"lock": False}, "require workflow directory locking"),
        ({"ignore_incomplete": True}, "cannot be combined"),
        ({"attach": True, "ignore_incomplete": True}, "cannot be combined"),
        ({"attach": True, "force_incomplete": True}, "rerun-incomplete"),
    ],
)
def test_detach_attach_rejects_incompatible_settings(
    tmp_path, execution_kwargs, message
):
    write_snakefile(tmp_path)

    with fake_executor_plugin(), pytest.raises(ApiError, match=message):
        execute(
            tmp_path,
            detach=not execution_kwargs.get("attach", False),
            **execution_kwargs,
        )


def test_detach_and_attach_are_mutually_exclusive(tmp_path):
    write_snakefile(tmp_path)

    with fake_executor_plugin(), pytest.raises(ApiError, match="at the same time"):
        execute(tmp_path, detach=True, attach=True)


def test_detached_inputs_allow_readers_and_block_rebuild(tmp_path, backend):
    (tmp_path / "Snakefile").write_text("""
rule produce:
    output: "input.txt", "stamp"
    shell: "echo replacement > {output[0]} && touch {output[1]}"
rule analyze:
    input: "input.txt"
    output: "result.txt"
    shell: "cp {input} {output}"
rule another_reader:
    input: "input.txt"
    output: "copy.txt"
    shell: "cp {input} {output}"
""")
    (tmp_path / "input.txt").write_text("original")
    (tmp_path / "stamp").touch()
    with fake_executor_plugin():
        execute(tmp_path, detach=True, targets=["result.txt"], backend=backend)
        execute(tmp_path, executor="local", targets=["copy.txt"], backend=backend)
        (tmp_path / "stamp").unlink()
        with pytest.raises(WorkflowError, match="owned by a detached execution"):
            execute(tmp_path, executor="local", targets=["stamp"], backend=backend)
    assert (tmp_path / "input.txt").read_text() == "original"
    assert (tmp_path / "copy.txt").read_text() == "original"


@pytest.mark.parametrize("owner,writer", [("tree", "child"), ("child", "tree")])
def test_detached_directory_conflicts_with_children(tmp_path, backend, owner, writer):
    (tmp_path / "Snakefile").write_text("""
rule tree:
    output: directory("results")
    shell: "mkdir -p {output}"
rule child:
    output: "results/part.txt"
    shell: "echo inside > {output}"
""")
    with fake_executor_plugin():
        execute(tmp_path, detach=True, targets=[owner], backend=backend)
        with pytest.raises(WorkflowError, match="owned by a detached execution"):
            execute(tmp_path, executor="local", targets=[writer], backend=backend)
    assert not (tmp_path / "results/part.txt").exists()


def test_detached_symlink_and_backend_aliases(tmp_path, backend):
    (tmp_path / "results").mkdir()
    (tmp_path / "alias").symlink_to(tmp_path / "results", target_is_directory=True)
    (tmp_path / "Snakefile").write_text("""
rule first:
    output: "results/out"
    shell: "touch {output}"
rule second:
    output: "alias/out"
    shell: "touch {output}"
""")
    other = (
        PersistenceBackend.DB
        if backend == PersistenceBackend.FILE
        else PersistenceBackend.FILE
    )
    with fake_executor_plugin():
        execute(tmp_path, detach=True, targets=["first"], backend=backend)
        with pytest.raises(WorkflowError, match="owned by a detached execution"):
            execute(tmp_path, executor="local", targets=["second"], backend=backend)
        with pytest.raises(WorkflowError, match="different persistence backend"):
            execute(tmp_path, executor="local", targets=["first"], backend=other)
    assert not (tmp_path / "results/out").exists()


def test_attach_resumes_inline_manifest_from_previous_version(tmp_path):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()
    with fake_executor_plugin():
        execute(tmp_path, detach=True)
        header = tmp_path / ".snakemake/detached-run.json"
        data = json.loads(header.read_text())
        data["manifest"].pop("job_epoch")
        data["manifest"].pop("started")
        for job in data["manifest"]["jobs"]:
            job.pop("inputs")
            job.pop("input_symlinks")
            job.pop("provenance")
        header.write_text(json.dumps(data))
        (tmp_path / ".snakemake/detached-run-owner.json").unlink()
        execute(tmp_path, attach=True)
    assert FakeDetachExecutor.attached == FakeDetachExecutor.submitted
    assert not header.exists()


def test_attach_rejects_a_consumer_whose_input_must_be_rebuilt(tmp_path, backend):
    (tmp_path / "Snakefile").write_text("""
rule consume:
    input: "intermediate"
    output: "final"
    shell: "cp {input} {output}"

rule produce:
    input: "raw"
    output: "intermediate"
    shell: "cp {input} {output}"
""")
    raw = tmp_path / "raw"
    intermediate = tmp_path / "intermediate"
    for path in [raw, intermediate]:
        path.write_text("old")
    os.utime(raw, (1, 1))
    os.utime(intermediate, (2, 2))
    FakeDetachExecutor.reset()
    with fake_executor_plugin():
        execute(tmp_path, detach=True, backend=backend)
        raw.write_text("changed")
        with pytest.raises(WorkflowError, match="upstream dependencies"):
            execute(tmp_path, attach=True, backend=backend)
    assert not FakeDetachExecutor.attached
    assert len(FakeDetachExecutor.submitted) == 1
    assert persistence_at(tmp_path, backend).detached_run().active


def test_external_id_write_failure_aborts_real_executor_submission(
    tmp_path, backend, monkeypatch
):
    class ReportingExecutor(FakeDetachExecutor, RealExecutor):
        cores = "all"

        def get_exec_mode(self):
            return settings.ExecMode.REMOTE

        def get_python_executable(self):
            return "python"

        def run_job(self, job):
            self.submitted.append("accepted")
            self.report_job_submission(
                SubmittedJobInfo(job=job, external_jobid="accepted")
            )

    write_snakefile(tmp_path)
    ReportingExecutor.reset()
    persistence = persistence_at(tmp_path, backend)
    cls = type(persistence)
    save = cls.save_detached_jobs

    def fail_id_write(store, run, jobs):
        if any(job.external_jobid for job in jobs):
            raise OSError("storage unavailable")
        save(store, run, jobs)

    monkeypatch.setattr(cls, "save_detached_jobs", fail_id_write)
    with fake_executor_plugin(ReportingExecutor):
        with pytest.raises(
            WorkflowError, match="Failed to persist external job ID 'accepted'"
        ):
            execute(tmp_path, detach=True, backend=backend)
        assert ReportingExecutor.submitted == ["accepted"]
        record = persistence.detached_run()
        assert record.state is DetachedRunState.DETACHING
        assert record.manifest.jobs[0].external_jobid is None
        with pytest.raises(WorkflowError, match="without recording"):
            execute(tmp_path, attach=True, backend=backend)


def test_interrupted_detach_retains_claims_until_attach(tmp_path, backend, monkeypatch):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()
    run = partial(execute, tmp_path, backend=backend)

    def interrupt(executor):
        raise KeyboardInterrupt

    with fake_executor_plugin():
        with monkeypatch.context() as patch:
            patch.setattr(FakeDetachExecutor, "detach", interrupt)
            with pytest.raises(WorkflowError, match="did not complete successfully"):
                run(detach=True)
        assert FakeDetachExecutor.cancelled
        assert persistence_at(tmp_path, backend).detached_run().active
        with pytest.raises(WorkflowError, match="already registered"):
            run(detach=True, force_incomplete=True)
        run(attach=True)
    assert FakeDetachExecutor.submitted == FakeDetachExecutor.attached == ["external-0"]


@pytest.mark.parametrize("failure", ["onstart", "executor"])
def test_setup_failure_releases_empty_detach(tmp_path, backend, monkeypatch, failure):
    write_snakefile(tmp_path)
    FakeDetachExecutor.reset()
    run = partial(execute, tmp_path, backend=backend)
    with fake_executor_plugin():
        with monkeypatch.context() as patch:
            if failure == "executor":

                def fail_init(*args):
                    raise RuntimeError("setup failed")

                patch.setattr(FakeDetachExecutor, "__init__", fail_init)
            else:
                with (tmp_path / "Snakefile").open("a") as snakefile:
                    snakefile.write(
                        '\nonstart:\n    raise RuntimeError("setup failed")\n'
                    )
            with pytest.raises(RuntimeError, match="setup failed"):
                run(detach=True)
        assert not FakeDetachExecutor.submitted
        assert persistence_at(tmp_path, backend).detached_run() is None
        write_snakefile(tmp_path)
        run(detach=True)
    assert len(FakeDetachExecutor.submitted) == 1


def test_attach_recovers_outputless_submission(tmp_path, backend, monkeypatch):
    (tmp_path / "Snakefile").write_text("""
rule notify:
    input: "out.txt"
    shell: "echo sent >> notifications"

rule produce:
    output: "out.txt"
    shell: "touch {output}"
""")
    FakeDetachExecutor.reset()
    run = partial(execute, tmp_path, backend=backend)

    def lose_monitor(executor, job):
        assert job.rule.name == "notify"
        executor.submitted.append("notification")
        job.register(external_jobid="notification")
        executor.report_job_submission(
            SubmittedJobInfo(job=job, external_jobid="notification")
        )
        executor.workflow.scheduler.executor_error_callback(
            WorkflowError("lost monitor")
        )

    with fake_executor_plugin():
        run(detach=True)
        with monkeypatch.context() as patch:
            patch.setattr(FakeDetachExecutor, "run_job", lose_monitor)
            with pytest.raises(WorkflowError, match="did not complete successfully"):
                run(attach=True)
        record = persistence_at(tmp_path, backend).detached_run()
        assert record.active
        (pending,) = [job for job in record.manifest.jobs if not job.postprocessed]
        assert pending.external_jobid == "notification"
        assert not pending.outputs
        run(attach=True)
    assert FakeDetachExecutor.submitted == FakeDetachExecutor.attached


def test_finalizer_failure_preserves_earlier_progress(tmp_path, backend, monkeypatch):
    (tmp_path / "Snakefile").write_text(
        'rule job:\n    output: "{n}.txt"\n    shell: "touch {output}"\n'
    )
    FakeDetachExecutor.reset()
    run = partial(
        execute,
        tmp_path,
        targets=["a.txt", "b.txt"],
        nodes=2,
        forceall=True,
        backend=backend,
    )
    finalized = []

    def fail_second(executor, job):
        finalized.append(str(job.output[0]))
        if len(finalized) == 2:
            raise RuntimeError("second finalizer failed")

    with fake_executor_plugin():
        run(detach=True)
        with monkeypatch.context() as patch:
            patch.setattr(FakeDetachExecutor, "handle_job_success", fail_second)
            with pytest.raises(RuntimeError, match="second finalizer"):
                run(attach=True)
        jobs = persistence_at(tmp_path, backend).detached_run().manifest.jobs
        (completed,) = [job for job in jobs if job.postprocessed]
        assert completed.outputs == [str(tmp_path / finalized[0])]
        (pending,) = [job for job in jobs if not job.postprocessed]
        FakeDetachExecutor.attached.clear()
        run(attach=True)
    assert FakeDetachExecutor.attached == [pending.external_jobid]
    assert len(FakeDetachExecutor.submitted) == 2


def test_attach_restores_attempt_and_retry_limit(tmp_path, backend, monkeypatch):
    (tmp_path / "Snakefile").write_text("""
rule work:
    output: "out.txt"
    retries: 1
    resources: mem_mb=lambda wildcards, attempt: attempt * 100
    shell: "touch {output}"
""")
    FakeDetachExecutor.reset()
    run = partial(execute, tmp_path, backend=backend)
    attempts = []

    def fail_attached_job(executor, info):
        attempts.append((info.job.attempt, info.job.resources.mem_mb))
        executor.report_job_error(info, msg="remote attempt failed")

    def submit_retry(executor, job):
        assert job.attempt == 2
        executor.submitted.append("retry")
        job.register(external_jobid="retry")
        executor.report_job_submission(
            SubmittedJobInfo(job=job, external_jobid="retry")
        )
        executor.workflow.scheduler.executor_error_callback(
            WorkflowError("lost monitor")
        )

    with fake_executor_plugin():
        run(detach=True)
        monkeypatch.setattr(FakeDetachExecutor, "attach_job", fail_attached_job)
        monkeypatch.setattr(FakeDetachExecutor, "run_job", submit_retry)
        with pytest.raises(WorkflowError, match="did not complete successfully"):
            run(attach=True)
        persistence = persistence_at(tmp_path, backend)
        assert persistence.detached_run().manifest.jobs[0].attempt == 2
        with pytest.raises(WorkflowError, match="did not complete successfully"):
            run(attach=True)
        assert persistence.detached_run().state is DetachedRunState.FAILED
    assert attempts == [(1, 100), (2, 200)]
    assert FakeDetachExecutor.submitted == ["external-0", "retry"]


def test_uncertain_success_hook_is_not_replayed(tmp_path, backend, monkeypatch):
    write_snakefile(tmp_path)
    with (tmp_path / "Snakefile").open("a") as snakefile:
        snakefile.write(
            '\nonsuccess:\n    with open("notifications", "a") as f:\n        f.write("sent\\n")\n'
        )
    FakeDetachExecutor.reset()
    persistence = persistence_at(tmp_path, backend)
    cls = type(persistence)
    save = cls.save_detached_run
    run = partial(execute, tmp_path, backend=backend, forceall=True)

    def fail_completion(store, record):
        if record.completed:
            raise OSError("completion write failed")
        save(store, record)

    with fake_executor_plugin():
        run(detach=True)
        with monkeypatch.context() as patch:
            patch.setattr(cls, "save_detached_run", fail_completion)
            with pytest.raises(OSError, match="completion write failed"):
                run(attach=True)
        assert persistence.detached_run().manifest.success_hook_started
        with pytest.raises(WorkflowError, match="--attach --no-hooks"):
            run(attach=True)
        run(attach=True, no_hooks=True)
    assert persistence.detached_run() is None
    assert (tmp_path / "notifications").read_text() == "sent\n"
    assert FakeDetachExecutor.submitted == FakeDetachExecutor.attached == ["external-0"]


def test_detached_source_archive_survives_other_controllers(
    tmp_path, backend, monkeypatch
):
    (tmp_path / "Snakefile").write_text(
        'rule job:\n    output: "{n}.txt"\n    shell: "touch {output}"\n'
    )
    FakeDetachExecutor.reset()
    objects = {}

    class Blob:
        def __init__(self, key):
            self.key = key

        def set_local_path(self, path):
            self.path = path

        async def managed_store(self):
            objects[self.key] = self.path.read_bytes()

        async def managed_exists(self):
            return self.key in objects

        async def managed_remove(self):
            del objects[self.key]

    class Storage:
        object = Blob

    monkeypatch.setattr(
        StorageRegistry, "default_storage_provider", property(lambda self: Storage())
    )
    run = partial(
        execute,
        tmp_path,
        backend=backend,
        storage_settings=settings.StorageSettings(
            shared_fs_usage=settings.SharedFSUsage.all()
            - {settings.SharedFSUsage.SOURCES},
            default_storage_prefix="storage",
        ),
    )
    with fake_executor_plugin():
        run(targets=["a.txt"], detach=True)
        archive = (
            persistence_at(tmp_path, backend).detached_run().manifest.source_archive
        )
        assert set(objects) == {archive.query}
        run(targets=["b.txt"])
        assert set(objects) == {archive.query}
        FakeDetachExecutor.attach_behavior = "lost_monitor"
        with pytest.raises(WorkflowError, match="did not complete successfully"):
            run(targets=["a.txt"], attach=True)
        assert set(objects) == {archive.query}
        FakeDetachExecutor.attach_behavior = "success"

        async def remove_then_disconnect(blob):
            del objects[blob.key]
            raise OSError("lost storage response")

        with monkeypatch.context() as patch:
            patch.setattr(Blob, "managed_remove", remove_then_disconnect)
            with pytest.raises(OSError, match="lost storage response"):
                run(targets=["a.txt"], attach=True)
        assert persistence_at(tmp_path, backend).detached_run().manifest.jobs_finished
        run(targets=["a.txt"], attach=True)
    assert not objects


def test_attach_adopts_completed_job_discovered_by_checkpoint(tmp_path, backend):
    (tmp_path / "Snakefile").write_text("""
from pathlib import Path

def selected(wildcards):
    return Path(checkpoints.choose.get().output[0]).read_text().strip() + ".txt"

localrules: collect
rule collect:
    input: selected
    output: "final"
    shell: "cp {input} {output}"

checkpoint choose:
    output: "selection"
    shell: "echo element > {output}"

rule produce:
    output: "{name}.txt"
    shell: "touch {output}"
""")
    run = partial(execute, tmp_path, backend=backend)
    run(executor="local", targets=["selection"])
    FakeDetachExecutor.reset()
    with fake_executor_plugin():
        run(detach=True)
        (tmp_path / "element.txt").touch()
        persistence_at(tmp_path, backend)._unmark_incomplete("element.txt")
        run(attach=True)

    assert len(FakeDetachExecutor.submitted) == 1
    assert FakeDetachExecutor.attached == FakeDetachExecutor.submitted
    assert (tmp_path / "final").exists()
    assert persistence_at(tmp_path, backend).detached_run() is None


@pytest.mark.parametrize("change", ["params", "shellcmd", "code"])
def test_attach_checks_submitted_provenance(tmp_path, backend, change):
    snakefile = tmp_path / "Snakefile"
    source = """
from pathlib import Path
message = Path("message").read_text()
rule work:
    output: "out"
    params: model=lambda wc: Path("version").read_text()
    shell: "echo {message} > {output}"
"""
    snakefile.write_text(source)
    version = tmp_path / "version"
    version.write_text("old")
    message = tmp_path / "message"
    message.write_text("original")
    FakeDetachExecutor.reset()
    run = partial(execute, tmp_path, backend=backend)
    persistence = persistence_at(tmp_path, backend)
    with fake_executor_plugin():
        run(detach=True)
        (tmp_path / "out").write_text("original")
        persistence._unmark_incomplete("out")
        if change == "params":
            version.write_text("new")
        elif change == "shellcmd":
            message.write_text("changed")
        else:
            # Change the rule source while keeping the expanded command identical.
            snakefile.write_text(source.replace("{message}", "original"))
        with pytest.raises(WorkflowError, match="provenance"):
            run(attach=True)
        assert persistence.detached_run().active
        assert (tmp_path / "out").read_text() == "original"
        assert not FakeDetachExecutor.attached

        version.write_text("old")
        message.write_text("original")
        snakefile.write_text(source)
        run(attach=True)
    assert len(FakeDetachExecutor.submitted) == 1
    assert FakeDetachExecutor.attached == FakeDetachExecutor.submitted
    metadata = persistence._read_record("out")
    assert metadata.params == ["'old'"]
    assert metadata.shellcmd == "echo original > out"


def test_attach_accepts_equal_set_parameters(tmp_path, backend):
    (tmp_path / "Snakefile").write_text("""
import sys
from pathlib import Path

def model(wc):
    # Colliding hashes give the same set a different iteration order here.
    indexes = map(int, Path("order").read_text().split())
    return {"values": {i * sys.hash_info.modulus for i in indexes}}

rule work:
    output: "out"
    params: model=model
    shell: "touch {output}"
""")
    order = tmp_path / "order"
    run = partial(execute, tmp_path, backend=backend)
    FakeDetachExecutor.reset()
    with fake_executor_plugin():
        order.write_text("1 2 3 4 5 6")
        run(detach=True)
        order.write_text("6 5 4 3 2 1")
        run(attach=True)
    assert FakeDetachExecutor.attached == FakeDetachExecutor.submitted


def test_ordinary_reader_keeps_detached_temp_input(tmp_path, backend):
    (tmp_path / "Snakefile").write_text("""
rule pending:
    input: "shared"
    output: "out"
    shell: "cp {input} {output}"

rule reader:
    input: "shared"
    output: "other"
    shell: "cp {input} {output}"

rule prepare:
    output: temp("shared")
    shell: "echo input > {output}"
""")
    shared = tmp_path / "shared"
    shared.write_text("input")
    run = partial(execute, tmp_path, backend=backend)
    FakeDetachExecutor.reset()
    with fake_executor_plugin():
        run(detach=True)
        run(executor="local", targets=["reader"])
        assert (tmp_path / "other").read_text() == "input"
        assert shared.read_text() == "input"
        run(attach=True)
    assert not shared.exists()


def test_detached_input_symlink_protects_referent(tmp_path, backend):
    (tmp_path / "Snakefile").write_text("""
rule reader:
    input: "alias"
    output: "out"
    shell: "cp {input} {output}"

rule writer:
    output: "data"
    shell: "echo replaced > {output}"
""")
    data = tmp_path / "data"
    data.write_text("original")
    link = tmp_path / "alias"
    link.symlink_to(data)
    run = partial(execute, tmp_path, backend=backend)
    FakeDetachExecutor.reset()
    with fake_executor_plugin():
        run(detach=True)
        with pytest.raises(WorkflowError, match="owned by a detached execution"):
            run(executor="local", forceall=True, targets=["writer"])
        assert data.read_text() == "original"
        other = tmp_path / "other"
        other.touch()
        link.unlink()
        link.symlink_to(other)
        with pytest.raises(WorkflowError, match="different inputs"):
            run(attach=True)
        assert not FakeDetachExecutor.attached
        link.unlink()
        link.symlink_to(data)
        run(attach=True)


@pytest.mark.parametrize("only_temp", [False, True])
def test_delete_output_preflights_detached_inputs(tmp_path, backend, only_temp):
    (tmp_path / "Snakefile").write_text("""
rule pending:
    input: "shared"
    output: "out"
    shell: "cp {input} {output}"
rule prepare:
    output: temp("unrelated"), temp("shared")
    shell: "touch {output}"
""")
    for name in ["unrelated", "shared"]:
        (tmp_path / name).write_text(name)
    FakeDetachExecutor.reset()
    with fake_executor_plugin():
        execute(tmp_path, detach=True, backend=backend)
    with api.SnakemakeApi() as snakemake_api:
        workflow_api = snakemake_api.workflow(
            resource_settings=settings.ResourceSettings(cores=1),
            snakefile=tmp_path / "Snakefile",
            workdir=tmp_path,
            workflow_settings=settings.WorkflowSettings(persistence_backend=backend),
        )
        dag = workflow_api.dag(settings.DAGSettings(targets={"prepare"}))
        dag.delete_output(only_temp=only_temp, dryrun=True)
        with pytest.raises(WorkflowError, match="owned by a detached execution"):
            dag.delete_output(only_temp=only_temp)
    for name in ["unrelated", "shared"]:
        assert (tmp_path / name).read_text() == name
    with fake_executor_plugin():
        execute(tmp_path, attach=True, backend=backend)


@pytest.mark.parametrize("no_hooks_on_detach", [False, True])
def test_onstart_runs_once_across_attach_retries(tmp_path, backend, no_hooks_on_detach):
    write_snakefile(tmp_path)
    with (tmp_path / "Snakefile").open("a") as snakefile:
        snakefile.write("""
onstart:
    with open("events", "a") as f:
        print("start", file=f)
onsuccess:
    with open("events", "a") as f:
        print("success", file=f)
""")
    FakeDetachExecutor.reset()
    run = partial(execute, tmp_path, backend=backend)
    with fake_executor_plugin():
        run(detach=True, no_hooks=no_hooks_on_detach)
        FakeDetachExecutor.attach_behavior = "raise"
        with pytest.raises(WorkflowError, match="Failed to attach"):
            run(attach=True)
        FakeDetachExecutor.attach_behavior = "success"
        run(attach=True)
    expected = ["success"] if no_hooks_on_detach else ["start", "success"]
    assert (tmp_path / "events").read_text().splitlines() == expected
