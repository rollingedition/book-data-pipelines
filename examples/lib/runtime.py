"""Settings every example applies before its first run: work files outside the book, quiet output, telemetry off.

An example starts with `from lib import runtime`, then `runtime.apply(runtime.scratch("name"))`. The book folder may
be read-only, so nothing is written beside the examples. Each run gets its own empty folder, so several examples
can run at once without sharing a database.
"""
import os
import tempfile
import warnings
from pathlib import Path


def scratch(name):
    """A new, empty work folder for one run, in the system's temporary folder."""
    return Path(tempfile.mkdtemp(prefix=f"data-pipelines-{name}-"))


def apply(work, threads=4):
    """Point HOME, the caches, the temporary folder and Dagster's home at `work`, and switch telemetry off.

    The libraries are imported first, so warnings they raise while loading are not turned into errors. After that
    every warning is an error, so a deprecated call fails the example instead of printing a note."""
    import dbt.runner  # noqa: F401  (imported before the warning filter is set)
    import duckdb  # noqa: F401
    import polars  # noqa: F401

    work = Path(work)
    for sub in ("home/.cache", "tmp", "dagster"):
        (work / sub).mkdir(parents=True, exist_ok=True)
    # Dagster reads this setting from a file in its home, and sends usage data when the file doesn't say otherwise.
    (work / "dagster" / "dagster.yaml").write_text("telemetry:\n  enabled: false\n")
    os.environ.update({
        "HOME": str(work / "home"),
        "XDG_CACHE_HOME": str(work / "home" / ".cache"),
        "TMPDIR": str(work / "tmp"),
        "DAGSTER_HOME": str(work / "dagster"),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "False",   # dbt: no usage statistics
        "RUNTIME__TELEMETRY_ENABLED": "false",        # dlt
        "POLARS_MAX_THREADS": str(threads),
        "PIPELINE_THREADS": str(threads),             # read by the dbt profile
    })
    warnings.simplefilter("error")
    # dagster-dbt 0.29.35 warns that AssetExecutionContext.op is deprecated. The book's Dagster code uses the
    # context the way the library documents, and the warning names a call the book does not make, so it is
    # filtered by its message. Every other warning stays an error.
    warnings.filterwarnings("ignore", message=".*AssetExecutionContext.op.*", category=DeprecationWarning)
    return work
