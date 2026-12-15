import pytest

from databricks.labs.sdp_meta.gold_bundle_config import bundle_relative_path, load_gold_bundle_config


def _write(root, relative, text):
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def test_combines_resources_targets_and_sync_without_mutating_input(tmp_path):
    root = {
        "bundle": {"name": "gold"},
        "include": ["fragments/*.y*ml", "fragments/a.yml", "overrides.json"],
        "resources": {"jobs": {"pipelines": {"tasks": [
            {"task_key": "gold", "pipeline_task": {"pipeline_id": "${resources.pipelines.gold.id}"}},
        ]}}},
        "targets": {"prod": {"variables": {"gold_models_path": "root"}}},
        "sync": {"include": ["root/**"], "exclude": ["root/ignored/**"]},
    }
    _write(tmp_path, "fragments/b.yaml", """
resources:
  pipelines:
    gold:
      name: b
targets:
  prod:
    resources:
      jobs:
        pipelines:
          tasks:
            - task_key: gold
              timeout_seconds: 45
            - task_key: monitor
              depends_on:
                - task_key: gold
    sync:
      exclude: [prod/ignored/**]
sync:
  include: [b/**]
""")
    _write(tmp_path, "fragments/a.yml", """
resources:
  jobs:
    pipelines:
      tasks:
        - task_key: gold
          pipeline_task:
            full_refresh: true
        - task_key: silver
  pipelines:
    gold:
      name: a
      libraries:
        - glob:
            include: models/**
variables:
  gold_models_path:
    default: models
targets:
  prod:
    variables:
      gold_models_path:
        default: prod/models
    resources:
      jobs:
        pipelines:
          tasks:
            - task_key: gold
              max_retries: 1
    sync:
      include: [prod/**]
sync:
  include: [a/**]
""")
    _write(tmp_path, "overrides.json", """
{"targets": {"prod": {"resources": {"pipelines": {"gold": {"name": "prod"}}}}},
 "sync": {"paths": ["."]}}
""")
    _write(tmp_path, "unrelated.yml", "tasks: [broken")

    merged = load_gold_bundle_config(tmp_path, root)
    assert merged["resources"]["pipelines"]["gold"] == {
        "name": "b",
        "libraries": [{"glob": {"include": "models/**"}}],
    }
    tasks = merged["resources"]["jobs"]["pipelines"]["tasks"]
    assert tasks == [
        {"task_key": "gold", "pipeline_task": {
            "pipeline_id": "${resources.pipelines.gold.id}", "full_refresh": True,
        }},
        {"task_key": "silver"},
    ]
    assert merged["variables"]["gold_models_path"]["default"] == "models"
    prod = merged["targets"]["prod"]
    assert prod["variables"]["gold_models_path"]["default"] == "prod/models"
    assert prod["resources"]["pipelines"]["gold"]["name"] == "prod"
    assert prod["resources"]["jobs"]["pipelines"]["tasks"] == [
        {"task_key": "gold", "max_retries": 1, "timeout_seconds": 45},
        {"task_key": "monitor", "depends_on": [{"task_key": "gold"}]},
    ]
    assert prod["sync"] == {"include": ["prod/**"], "exclude": ["prod/ignored/**"]}
    assert merged["sync"] == {
        "include": ["root/**", "a/**", "b/**"],
        "exclude": ["root/ignored/**"],
        "paths": ["."],
    }

    assert root["sync"]["include"] == ["root/**"]
    assert root["targets"]["prod"]["variables"]["gold_models_path"] == "root"
    assert "full_refresh" not in root["resources"]["jobs"]["pipelines"]["tasks"][0]["pipeline_task"]
    merged["bundle"]["name"] = "changed"
    assert root["bundle"]["name"] == "gold"


def test_only_root_includes_are_expanded(tmp_path):
    _write(tmp_path, "databricks.yml", "invalid: [")
    _write(tmp_path, "config/included.yml", "include: [not-there.yml]\nvariables: {main: {default: true}}")
    _write(tmp_path, "config/not-loaded.yml", "invalid: [")
    _write(tmp_path, "config/nested/deeper/not-loaded.yml", "invalid: [")
    _write(tmp_path, "config/nested/loaded.yml", "variables: {nested: {default: true}}")
    root = {"include": ["*.yml", "config/included.yml", "config/**/*.yml", "optional/*.yaml"]}

    assert load_gold_bundle_config(tmp_path, root) == {
        **root,
        "variables": {"main": {"default": True}, "nested": {"default": True}},
    }


def test_includes_follow_pattern_order_and_filepath_glob_rules(tmp_path):
    _write(tmp_path, "parts/.a.yml", "bundle: {name: hidden}")
    _write(tmp_path, "parts/b.yml", "bundle: {name: b}")
    _write(tmp_path, "parts/c.yml", "bundle: {name: c}")
    root = {"include": ["parts/c.yml", "parts/[^c]*.yml"]}

    assert load_gold_bundle_config(tmp_path, root)["bundle"]["name"] == "b"
    assert load_gold_bundle_config(tmp_path, {"include": ["parts/.*.yml"]})["bundle"]["name"] == "hidden"


def test_yaml_anchor_overrides_are_not_duplicate_keys(tmp_path):
    _write(tmp_path, "anchors.yml", """
defaults: &defaults {name: one}
overrides: &overrides {<<: *defaults, name: two}
resources:
  pipelines:
    gold:
      <<: *overrides
      continuous: false
""")

    result = load_gold_bundle_config(tmp_path, {"include": ["anchors.yml"]})
    assert result["resources"]["pipelines"]["gold"] == {"name": "two", "continuous": False}


def test_yaml_12_names_are_not_coerced_to_booleans(tmp_path):
    _write(tmp_path, "names.yml", "resources: {jobs: {no: {tasks: [{task_key: on}]}}}")

    doc = load_gold_bundle_config(tmp_path, {"include": ["names.yml"]})
    assert doc["resources"]["jobs"] == {"no": {"tasks": [{"task_key": "on"}]}}


@pytest.mark.parametrize(("include", "message"), [
    ("absent.yml", "does not match any files"),
    ("absent/[.yml", "invalid glob"),
    ("../outside.yml", "within the bundle directory"),
    ("/absolute.yml", "relative path"),
    ("README.md", "must be a YAML or JSON file"),
])
def test_invalid_include_pattern(tmp_path, include, message):
    _write(tmp_path, "README.md", "text")
    with pytest.raises(ValueError, match=message):
        load_gold_bundle_config(tmp_path, {"include": [include]})


def test_symlink_include_cannot_escape_bundle(tmp_path):
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    outside = _write(tmp_path, "outside.yml", "variables: {}")
    (bundle / "link.yml").symlink_to(outside)

    with pytest.raises(ValueError, match="link.yml escapes the bundle directory"):
        load_gold_bundle_config(bundle, {"include": ["*.yml"]})


def test_staged_include_through_symlink_uses_new_text_and_include_location(tmp_path):
    source = _write(tmp_path, "original.yml", "sync: {include: [old]}")
    link = tmp_path / "resources/alias.yml"
    link.parent.mkdir()
    link.symlink_to(source)

    doc = load_gold_bundle_config(
        tmp_path, {"include": ["resources/*.yml"]}, staged={source: "sync: {include: [new]}"},
    )
    assert bundle_relative_path(doc["sync"]["include"][0]) == "resources/new"
    assert source.read_text() == "sync: {include: [old]}"


@pytest.mark.parametrize(("content", "message"), [
    ("resources: [", "could not read included configuration"),
    ("[]", "expected a mapping"),
    ("sync: {include: ignored/**}", r"sync.include: expected a list"),
    ("targets: {prod: false}", r"targets.prod: expected a mapping"),
    ("targets: {prod: {variables: []}}", r"targets.prod.variables: expected a mapping"),
    ("resources: {jobs: {pipelines: {tasks: [{task_key: gold}, {task_key: gold}]}}}",
     r"tasks\[1\]: duplicate task_key 'gold'"),
    ("resources: {jobs: {pipelines: {tasks: [{missing: gold}]}}}",
     r"tasks\[0\]: expected a non-empty task_key"),
    ("resources: {jobs: {}, jobs: {}}", "duplicate key 'jobs'"),
    ("loop: &loop {again: *loop}", "recursive YAML alias"),
])
def test_malformed_include_names_source_and_error(tmp_path, content, message):
    _write(tmp_path, "bad.yml", content)
    with pytest.raises(ValueError, match=rf"(?s)bad\.yml.*{message}"):
        load_gold_bundle_config(tmp_path, {"include": ["bad.yml"]})


def test_merge_failure_names_conflicting_field(tmp_path):
    _write(tmp_path, "include.yml", "resources: {pipelines: {gold: {configuration: []}}}")
    root = {
        "include": ["include.yml"],
        "resources": {"pipelines": {"gold": {"configuration": {"target": "main"}}}},
    }
    with pytest.raises(ValueError, match=r"include.yml: resources.pipelines.gold.configuration: cannot merge"):
        load_gold_bundle_config(tmp_path, root)


def test_malformed_root_names_root_and_field(tmp_path):
    with pytest.raises(ValueError, match=r"databricks.yml.include: expected a list"):
        load_gold_bundle_config(tmp_path, {"include": "resources/*.yml"})


def test_unrelated_job_tasks_may_be_complex_variable_references(tmp_path):
    _write(tmp_path, "jobs.yml", """
resources:
  jobs:
    extra:
      tasks: ${var.custom_tasks}
targets:
  dev:
    resources:
      jobs:
        extra:
          tasks: ${var.dev_custom_tasks}
""")
    root = {
        "include": ["jobs.yml"],
        "resources": {"jobs": {"extra": {"tasks": [{"task_key": "custom"}]}}},
        "targets": {"dev": {"resources": {"jobs": {"extra": {"tasks": [{"task_key": "custom"}]}}}}},
    }
    doc = load_gold_bundle_config(tmp_path, root)
    assert doc["resources"]["jobs"]["extra"]["tasks"] == "${var.custom_tasks}"
    assert doc["targets"]["dev"]["resources"]["jobs"]["extra"]["tasks"] == "${var.dev_custom_tasks}"
