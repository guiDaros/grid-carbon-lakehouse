"""The hourly DAG, read as source: Airflow is not installed here (specs/006, AC-17, AC-25).

That it imports and behaves in Airflow is checked in the image (`airflow dags list-import-errors`
and the demo).
"""

import ast
from datetime import timedelta
from pathlib import Path

DAG_FILE = Path(__file__).parents[2] / "orchestration/airflow/dags/gridcarbon_hourly.py"


def tree() -> ast.Module:
    return ast.parse(DAG_FILE.read_text(encoding="utf-8"))


def calls(name: str) -> list[dict[str, ast.expr]]:
    """The keyword arguments of every call to `name`."""
    return [
        {keyword.arg: keyword.value for keyword in node.keywords if keyword.arg}
        for node in ast.walk(tree())
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == name
    ]


def literals(arguments: dict[str, ast.expr]) -> dict[str, object]:
    return {
        name: ast.literal_eval(value)
        for name, value in arguments.items()
        if name != "execution_timeout"
    }


def test_the_dag_is_hourly_without_catchup_and_runs_one_at_a_time() -> None:
    (dag,) = calls("DAG")

    assert literals(dag) == {
        "dag_id": "gridcarbon_hourly",
        "schedule": "17 * * * *",
        "catchup": False,
        "max_active_runs": 1,
    }


def test_its_one_task_calls_the_cli_and_skips_on_a_held_lock() -> None:
    (task,) = calls("BashOperator")
    (timeout,) = calls("timedelta")

    assert literals(task) == {
        "task_id": "run_hourly",
        "bash_command": "/opt/gridcarbon/bin/gridcarbon run hourly",
        "skip_on_exit_code": [3],
        "retries": 0,
    }
    execution_timeout = task["execution_timeout"]
    assert isinstance(execution_timeout, ast.Call)
    assert timedelta(**literals(timeout)) < timedelta(hours=1)  # type: ignore[arg-type]


def test_the_dag_holds_no_logic() -> None:
    module = tree()

    imported = {node.module for node in ast.walk(module) if isinstance(node, ast.ImportFrom)}
    assert imported == {"datetime", "airflow.providers.standard.operators.bash", "airflow.sdk"}
    assert not [node for node in ast.walk(module) if isinstance(node, ast.Import)]
    forbidden = (ast.FunctionDef, ast.AsyncFunctionDef, ast.If, ast.For, ast.While, ast.Try)
    assert not [node for node in ast.walk(module) if isinstance(node, forbidden)]


def test_compose_never_reads_an_env_file() -> None:
    compose = (DAG_FILE.parents[3] / "docker-compose.yml").read_text(encoding="utf-8")
    settings = [line.strip() for line in compose.splitlines() if not line.strip().startswith("#")]

    assert not [line for line in settings if line.startswith("env_file")]
    for name in ("EIA_API_KEY", "ENTSOE_API_TOKEN", "GRIDCARBON_ALERT_WEBHOOK_URL"):
        assert f"{name}: ${{{name}:-}}" in settings
