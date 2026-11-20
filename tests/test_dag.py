"""airflow/dags: both DAGs (PySpark + Java) - structure, initial-load branch and full_reload parameter."""
from pathlib import Path

import pytest

pytest.importorskip("airflow")
from airflow.models import DagBag  # noqa: E402
from airflow.utils.trigger_rule import TriggerRule  # noqa: E402

import airflow_dag_opencellid  # noqa: E402
import airflow_dag_opencellid_java  # noqa: E402
import opencellid_pipeline as pipeline  # noqa: E402

DAGS = {"opencellid": airflow_dag_opencellid.dag, "opencellid_java": airflow_dag_opencellid_java.dag}
both = pytest.mark.parametrize("dag", DAGS.values(), ids=DAGS.keys())


def test_dag_folder_loads_without_errors():
    bag = DagBag(dag_folder=str(Path(pipeline.__file__).parent), include_examples=False)
    assert bag.import_errors == {}
    assert set(DAGS) <= set(bag.dags)


@both
def test_task_chain(dag):
    down = {t.task_id: sorted(t.downstream_task_ids) for t in dag.tasks}
    assert down == {
        "hive_ddl": ["check_baseline"],
        "check_baseline": ["download_diff", "download_full"],
        "download_full": ["raw_ingest_full"],
        "raw_ingest_full": ["download_diff"],
        "download_diff": ["raw_ingest_diff"],
        "raw_ingest_diff": ["raw_to_final"],
        "raw_to_final": ["hive_final_partitions"],
        "hive_final_partitions": ["final_to_mongo"],
        "final_to_mongo": [],
    }
    # must still run when the full-load branch was skipped
    assert dag.get_task("download_diff").trigger_rule == TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS


def test_python_dag_is_daily_java_dag_is_manual():
    assert DAGS["opencellid"].schedule_interval == "0 6 * * *"
    assert DAGS["opencellid_java"].schedule_interval is None
    for dag in DAGS.values():
        assert dag.max_active_runs == 1
        assert dag.params["full_reload"] is False


def test_spark_steps():
    def cmd(dag_id, task_id):
        return DAGS[dag_id].get_task(task_id).bash_command

    assert cmd("opencellid", "raw_to_final").endswith("/opt/airflow/spark_jobs/raw_to_final.py")
    assert cmd("opencellid", "final_to_mongo").endswith("/opt/airflow/spark_jobs/final_to_mongo.py")
    assert "--class de.dhbw.opencellid.RawToFinal " in cmd("opencellid_java", "raw_to_final")
    assert "--class de.dhbw.opencellid.FinalToMongo " in cmd("opencellid_java", "final_to_mongo")
    for dag_id in DAGS:  # same resources -> comparable runtimes
        assert "local[2]" in cmd(dag_id, "raw_to_final")
        assert "local[4]" in cmd(dag_id, "final_to_mongo")


def test_has_full_baseline():
    assert pipeline.has_full_baseline(["radio=GSM/batch=diff-2026-11-18", "radio=LTE/batch=full-2026-11-09"])
    assert not pipeline.has_full_baseline(["radio=GSM/batch=diff-2026-11-18"])
    assert not pipeline.has_full_baseline([])


@both
@pytest.mark.parametrize("partitions, full_reload, expected", [
    ([], False, "download_full"),                                   # first run ever -> initial load
    (["radio=GSM/batch=diff-2026-11-18"], False, "download_full"),  # diffs but no baseline
    (["radio=GSM/batch=full-2026-11-09"], False, "download_diff"),  # normal daily run
    (["radio=GSM/batch=full-2026-11-09"], True, "download_full"),   # forced fresh baseline
])
def test_check_baseline_branch(monkeypatch, dag, partitions, full_reload, expected):
    monkeypatch.setattr(pipeline, "raw_partitions", lambda: partitions)
    branch = dag.get_task("check_baseline").python_callable
    assert branch(params={"full_reload": full_reload}) == expected


@both
@pytest.mark.parametrize("full_reload, forced", [(False, False), (True, True)])
def test_full_reload_forces_a_new_download(dag, full_reload, forced):
    task = dag.get_task("download_full")
    cmd = task.render_template(task.bash_command, {"params": {"full_reload": full_reload}})
    assert ("--force" in cmd) is forced


@both
def test_full_batch_is_named_after_the_download_date(dag):
    cmd = dag.get_task("raw_ingest_full").bash_command
    assert "--var batch=full-$(date -u -r /data/cell_towers.csv.gz +%F)" in cmd
