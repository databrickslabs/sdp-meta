from unittest.mock import patch

import pytest

from demo.launch_dab_template_demo import (
    SCENARIOS,
    _run_recipe,
    stage_add_independent_pipeline,
)


@pytest.mark.parametrize(
    "scenario_name,recipe_name,accepts_profile",
    [
        ("kafka", "from_topics.py", False),
        ("eventhub", "from_topics.py", False),
        ("cloudfiles", "from_volume.py", True),
        ("delta", "from_uc.py", True),
    ],
)
def test_only_workspace_recipes_receive_profile(
    tmp_path, scenario_name, recipe_name, accepts_profile
):
    recipes = tmp_path / "recipes"
    recipes.mkdir()
    (recipes / recipe_name).write_text("# recipe")
    with patch("demo.launch_dab_template_demo.subprocess.run") as run:
        run.return_value.returncode = 0
        assert _run_recipe(
            SCENARIOS[scenario_name],
            tmp_path,
            apply=False,
            uc_catalog_name="demo_catalog",
            profile="fevm",
        ) == 0
    command = run.call_args.args[0]
    assert ("--profile" in command) is accepts_profile
    if accepts_profile:
        assert command[command.index("--profile") + 1] == "fevm"


def test_secondary_flow_is_registered_before_pipeline(tmp_path):
    calls = []
    with (
        patch(
            "demo.launch_dab_template_demo.bundle_add_flow",
            side_effect=lambda command: calls.append("flow") or 0,
        ),
        patch(
            "demo.launch_dab_template_demo.bundle_add_pipeline",
            side_effect=lambda command: calls.append("pipeline") or 0,
        ),
    ):
        stage_add_independent_pipeline(
            SCENARIOS["multi_pipeline_cloudfiles"],
            tmp_path,
            uc_schema="demo_schema",
            demo_data_volume_path="/Volumes/demo_catalog/demo_schema/files",
        )
    assert calls == ["flow", "pipeline"]
