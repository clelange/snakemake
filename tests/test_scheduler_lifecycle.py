import threading
from types import SimpleNamespace

import pytest
from snakemake_interface_executor_plugins.settings import SharedFSUsage

from snakemake.api import SnakemakeApi
from snakemake.dag import DAG
from snakemake.scheduling.job_scheduler import JobScheduler, ScheduleResult
from snakemake.settings.types import ResourceSettings, StorageSettings
from snakemake.workflow import Workflow


class DummyExecutor:
    def __init__(self):
        self.shutdown_called = False

    def shutdown(self):
        self.shutdown_called = True


@pytest.mark.parametrize(
    ("has_errors", "expected"),
    [
        (False, ScheduleResult.SUCCESS),
        (True, ScheduleResult.FAILED),
    ],
)
def test_scheduler_returns_explicit_result(has_errors, expected):
    dag = SimpleNamespace(
        queue_input_jobs=False,
        ready_jobs=(),
        has_unfinished_queue_input_jobs=lambda: False,
        needrun_jobs=lambda: (),
        finished=lambda job: False,
    )
    scheduler = JobScheduler.__new__(JobScheduler)
    scheduler.workflow = SimpleNamespace(
        dag=dag,
        execution_settings=SimpleNamespace(attach=False, detach=False),
        remote_execution_settings=SimpleNamespace(immediate_submit=False),
    )
    scheduler._open_jobs = threading.Semaphore(1)
    scheduler._lock = threading.Lock()
    scheduler._finish_jobs = lambda: None
    scheduler._error_jobs = lambda: None
    scheduler.running = set()
    scheduler.failed = set()
    scheduler._errors = has_errors
    scheduler._executor_error = None
    scheduler._user_kill = None
    scheduler.keepgoing = False
    scheduler._executor = DummyExecutor()

    result = scheduler.schedule()

    assert result is expected
    assert scheduler._executor.shutdown_called


def test_detached_workflow_preserves_running_job_files(tmp_path, mocker):
    snakefile = tmp_path / "Snakefile"
    snakefile.write_text(
        'rule job:\n    output: "pending/result.txt"\n    shell: "touch {output}"\n'
    )
    pending = tmp_path / "pending"
    pending.mkdir()

    scheduler = mocker.patch("snakemake.workflow.JobScheduler", autospec=True)
    scheduler.return_value.schedule.return_value = ScheduleResult.DETACHED
    upload_sources = mocker.patch.object(Workflow, "upload_sources")
    cleanup_archive = mocker.patch.object(Workflow, "cleanup_source_archive")
    store_outputs = mocker.patch.object(DAG, "store_storage_outputs")
    cleanup_storage = mocker.patch.object(DAG, "cleanup_storage_objects")

    with SnakemakeApi(from_cli=True) as api:
        workflow = api.workflow(
            snakefile=snakefile,
            workdir=tmp_path,
            resource_settings=ResourceSettings(cores=1, nodes=1),
            storage_settings=StorageSettings(
                shared_fs_usage=SharedFSUsage.all() - {SharedFSUsage.SOURCES}
            ),
        )
        workflow.dag().execute_workflow(executor="cluster-generic")

    upload_sources.assert_called_once()
    scheduler.return_value.schedule.assert_called_once()
    assert pending.is_dir()
    cleanup_archive.assert_not_called()
    store_outputs.assert_not_called()
    cleanup_storage.assert_not_called()
