__authors__ = ["K.D. Murray"]
__copyright__ = "Copyright 2024, Johannes Köster"
__email__ = "johannes.koester@uni-due.de"
__license__ = "MIT"


import pytest

from snakemake.exceptions import CliException, CliParserError, WorkflowError
from snakemake.settings.types import Batch, MaxJobsPerTimespan


def test_parse_batch():
    from snakemake.cli import parse_batch

    assert parse_batch("aggregate=1/2") == Batch("aggregate", 1, 2)


@pytest.mark.parametrize(
    "arg,max_jobs,timespan",
    [
        ("100/1s", 100, 1),
        ("50/1m", 50, 60),
        ("10/2h", 10, 7200),
        ("100/1ms", 100, 0.001),
        ("0.5/1s", 1, 2),
        ("2.5/1m", 5, 120),
    ],
)
def test_parse_max_jobs_per_timespan(arg, max_jobs, timespan):
    limit = MaxJobsPerTimespan.parse_choice(arg)
    assert limit.max_jobs == max_jobs
    assert isinstance(limit.max_jobs, int)
    assert limit.timespan == pytest.approx(timespan)


@pytest.mark.parametrize("arg", ["1/1x", "1/1msx", "1/s", "a/1s", ".5/1s", "1/1s "])
def test_parse_max_jobs_per_timespan_invalid(arg):
    with pytest.raises(WorkflowError):
        MaxJobsPerTimespan.parse_choice(arg)


@pytest.mark.parametrize(
    ("flag", "attribute"), [("--detach", "detach"), ("--attach", "attach")]
)
def test_parse_detach_attach(flag, attribute):
    from snakemake.cli import get_argument_parser

    args = get_argument_parser().parse_args([flag])

    assert getattr(args, attribute)


def test_detach_attach_are_mutually_exclusive_in_cli():
    from snakemake.cli import get_argument_parser

    with pytest.raises(CliParserError, match="argument --attach"):
        get_argument_parser().parse_args(["--detach", "--attach"])


@pytest.mark.parametrize(
    ("default", "override"), [("detach", "attach"), ("attach", "detach")]
)
def test_cli_overrides_detach_attach_profile(tmp_path, default, override):
    from snakemake.cli import parse_args

    profile = tmp_path / "profile.yaml"
    profile.write_text(f"{default}: true\n")
    _, args = parse_args(["--profile", str(profile), f"--{override}"])

    assert getattr(args, override)
    assert not getattr(args, default)


@pytest.mark.parametrize(
    ("mode", "options"),
    [
        ("--attach", ["--unlock"]),
        ("--detach", ["--dag"]),
        ("--attach", ["--list-rules"]),
        ("--detach", ["--deploy-sources", "archive", "checksum"]),
        ("--attach", ["--report"]),
        ("--detach", ["--reporter", "html"]),
    ],
)
def test_detach_attach_reject_standalone_commands(tmp_path, monkeypatch, mode, options):
    from snakemake.cli import args_to_api, parse_args

    monkeypatch.chdir(tmp_path)
    parser, args = parse_args([mode, *options])
    with pytest.raises(
        CliException, match=f"{mode} cannot be combined with {options[0]}"
    ):
        args_to_api(args, parser)

    assert not (tmp_path / ".snakemake").exists()


def test_detach_attach_are_marked_experimental_in_help():
    from snakemake.cli import get_argument_parser

    help_text = get_argument_parser().format_help()

    assert "--detach" in help_text
    assert "--attach" in help_text
    assert help_text.count("Experimental:") >= 2
