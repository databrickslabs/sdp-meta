"""Rendered demo configs must use ignored output paths, not tracked examples."""

from pathlib import Path
import subprocess
from types import SimpleNamespace

import pytest

from demo.launch_row_filter_demo import SDPMETARowFilterDemo
from demo.launch_silver_fanout_demo import SDPMETASilverFanoutDemo
from demo.launch_dqx_demo import SDPMETADQXDemo


@pytest.mark.parametrize("file_format", ["json", "yaml"])
@pytest.mark.parametrize(
    "runner_class,stem",
    [
        (SDPMETARowFilterDemo, "row_filter"),
        (SDPMETASilverFanoutDemo, "silver_fanout"),
        (SDPMETADQXDemo, "dqx"),
    ],
)
def test_demo_rendered_configs_use_ignored_onboarding_names(runner_class, stem, file_format):
    runner = runner_class.__new__(runner_class)
    runner.wsi = SimpleNamespace(_my_username="tester@example.com")
    runner.args = {"uc_catalog_name": "demo_catalog", "onboarding_file_format": file_format}
    conf = runner.init_runner_conf()
    directory, suffix = ("yml", "yml") if file_format == "yaml" else ("json", "json")
    assert conf.onboarding_file_path == f"demo/conf/{directory}/onboarding_{stem}.{suffix}"
    template = conf.quality_dqx_template if stem == "dqx" else conf.cloudfiles_template
    assert Path(template).exists()
    paths = [conf.onboarding_file_path]
    if runner_class in (SDPMETARowFilterDemo, SDPMETADQXDemo):
        assert conf.onboarding_A2_file_path == (
            f"demo/conf/{directory}/onboarding_{stem}_A2.{suffix}"
        )
        paths.append(conf.onboarding_A2_file_path)
    for path in paths:
        assert subprocess.run(
            ["git", "check-ignore", "--no-index", "-q", path], check=False
        ).returncode == 0
