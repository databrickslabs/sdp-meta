"""Gold delivery checks mirror the relevant bundle sync filters locally."""

import pytest

from databricks.labs.sdp_meta.gold_bundle_config import load_gold_bundle_config
from databricks.labs.sdp_meta.gold_sync import gold_sync_filter, gold_sync_rules


def test_sync_patterns_expand_nested_variables_and_reject_unresolved_contexts(tmp_path):
    variables = {"model_dir": "gold/${var.subdir}", "subdir": "models", "loop": "${var.loop}"}
    config = {"sync": {"include": ["${var.model_dir}/*.sql"]}}
    rules = gold_sync_rules(tmp_path, config, {}, resolve_variable=variables.get)
    assert rules.include == ("gold/models/*.sql",)
    assert not rules.exclude
    for pattern, message in (
        ("${var.loop}/**", "cyclic variable reference"),
        ("${workspace.file_path}/**", "unresolved substitution"),
        ("${var.open/**", "invalid substitution"),
    ):
        with pytest.raises(ValueError, match=message):
            gold_sync_rules(tmp_path, config, {"sync": {"exclude": [pattern]}}, resolve_variable=variables.get)


def test_target_rules_and_gitignore_precedence(tmp_path):
    models = tmp_path / "gold/models"
    models.mkdir(parents=True)
    (tmp_path / ".gitignore").write_text("*.sql\n!published.sql\n")
    (models / ".gitignore").write_text("!draft.sql\n")
    ordinary = gold_sync_filter(tmp_path, {}, {})
    assert not ordinary(models / "published.sql")
    # Native sync evaluates each ignore file independently.
    assert ordinary(models / "draft.sql")
    filtered = gold_sync_filter(
        tmp_path, {"sync": {"include": ["gold/models/**"]}},
        {"sync": {"exclude": ["**/draft.sql"]}},
    )
    assert not filtered(models / "published.sql")
    assert filtered(models / "draft.sql")


def test_repository_ignore_and_bundle_include(tmp_path):
    (tmp_path / ".git").mkdir()
    (tmp_path / ".gitignore").write_text("/scratch/\n")
    root = tmp_path / "scratch/bundle"
    models = root / "gold/models"
    models.mkdir(parents=True)
    (root / ".gitignore").write_text("!published.sql\n")
    path = models / "published.sql"
    assert gold_sync_filter(root, {}, {})(path)
    assert not gold_sync_filter(root, {"sync": {"include": ["gold/models/*.sql"]}}, {})(path)


def test_repository_exclude_uses_checkout_scope_and_independent_ignore_files(tmp_path):
    models = tmp_path / "project/bundle/gold/models"
    models.mkdir(parents=True)
    root = tmp_path / "project/bundle"
    info = tmp_path / ".git/info"
    info.mkdir(parents=True)
    (info / "exclude").write_text(
        "/project/bundle/gold/models/*.sql\n"
        "!/project/bundle/gold/models/published.sql\n"
        "!/project/bundle/gold/models/nested.sql\n"
        "!wrong-scope.sql\n"
        "/gold/models/wrong-scope.sql\n"
    )
    (tmp_path / ".gitignore").write_text("!draft.sql\n")
    (models / ".gitignore").write_text("!draft.sql\nnested.sql\n")
    ordinary = gold_sync_filter(root, {}, {})
    assert ordinary(models / "draft.sql")
    assert ordinary(models / "nested.sql")
    assert not ordinary(models / "published.sql")
    assert not ordinary(models / "wrong-scope.sql")

    included = {"sync": {"include": ["gold/models/*.sql"]}}
    removed = {"sync": {"exclude": ["gold/models/draft.sql"]}}
    assert not gold_sync_filter(root, included, {})(models / "draft.sql")
    assert gold_sync_filter(root, included, removed)(models / "draft.sql")


def test_repository_excluded_directory_is_skipped_during_sync_walk(tmp_path):
    info = tmp_path / ".git/info"
    info.mkdir(parents=True)
    (info / "exclude").write_text("/gold/private/\n!/gold/private/published.sql\n")
    models = tmp_path / "gold/private"
    models.mkdir(parents=True)
    (models / ".gitignore").write_text("!published.sql\n")
    assert gold_sync_filter(tmp_path, {}, {})(models / "published.sql")


def test_linked_worktree_uses_common_metadata_for_repository_exclude(tmp_path):
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    common = tmp_path / "main/.git"
    worktree_git = common / "worktrees/checkout"
    (worktree_git / "info").mkdir(parents=True)
    (common / "info").mkdir()
    (checkout / ".git").write_text("gitdir: ../main/.git/worktrees/checkout\n")
    (worktree_git / "commondir").write_text("../..\n")
    (worktree_git / "info/exclude").write_text("published.sql\n")
    (common / "info/exclude").write_text("/bundle/gold/models/draft.sql\n")

    root = checkout / "bundle"
    models = root / "gold/models"
    models.mkdir(parents=True)
    ordinary = gold_sync_filter(root, {}, {})
    assert ordinary(models / "draft.sql")
    assert not ordinary(models / "published.sql")


def test_offline_gold_validation_rejects_repository_excluded_model(tmp_path):
    from databricks.labs.sdp_meta.bundle import _sdp_meta_sanity_checks
    from databricks.labs.sdp_meta.gold_bundle import init_gold_bundle
    from databricks.labs.sdp_meta.gold_model_spec import init_gold_model_spec

    assert init_gold_bundle(tmp_path, name="sales", catalog="analytics", schema="gold_dev") == 0
    root = tmp_path / "sales"
    init_gold_model_spec(root, name="sales", grain=["id"], uc_inputs=["curated.sales.orders"], mode="bring_your_own")
    (root / "gold/models/sales.sql").write_text(
        "CREATE OR REFRESH MATERIALIZED VIEW sales AS SELECT id FROM curated.sales.orders\n"
    )
    info = tmp_path / ".git/info"
    info.mkdir(parents=True)
    (info / "exclude").write_text("/sales/gold/models/sales.sql\n")

    errors = _sdp_meta_sanity_checks(root, target="dev")
    assert any("sales.sql" in error and "excluded from bundle sync" in error for error in errors), errors
    (root / "resources/sync.yml").write_text("sync:\n  include: [../gold/models/sales.sql]\n")
    assert _sdp_meta_sanity_checks(root, target="dev") == []


def test_sync_paths_use_declaring_file_and_can_expand_sync_root(tmp_path):
    root = tmp_path / "bundle"
    nested = root / "resources/nested"
    nested.mkdir(parents=True)
    (nested / "sync.yml").write_text("""
sync:
  paths: [../../../shared]
targets:
  dev:
    sync:
      paths: [../../gold/models]
      exclude: [../../gold/models/draft.sql]
""")
    config = load_gold_bundle_config(root, {"include": ["resources/nested/*.yml"]})
    model = root / "gold/models/published.sql"
    rules = gold_sync_filter(root, config, config["targets"]["dev"])
    assert not rules(model)
    assert rules(model.with_name("draft.sql"))
    assert gold_sync_filter(root, config, {})(model)
    # Explicit includes are unioned with files discovered under sync.paths.
    config["sync"]["include"] = ["gold/models/*.sql"]
    assert not gold_sync_filter(root, config, {})(model)


@pytest.mark.parametrize("base, target, excluded", [
    ({}, {}, False),
    ({"paths": None}, {}, False),
    ({}, {"paths": None}, False),
    ({"paths": None}, {"paths": []}, True),
    ({"paths": []}, {"paths": None}, True),
])
def test_null_sync_paths_default_to_bundle_root_but_empty_paths_do_not(tmp_path, base, target, excluded):
    model = tmp_path / "gold/models/model.sql"
    assert gold_sync_filter(tmp_path, {"sync": base}, {"sync": target})(model) is excluded


def test_sync_patterns_expand_effective_bundle_target_inside_variable(tmp_path):
    config = {"sync": {"include": ["${var.model_dir}/*.sql"], "exclude": ["gold/${bundle.target}/draft.sql"]}}
    variables = {"model_dir": "gold/${bundle.target}"}
    rules = gold_sync_rules(tmp_path, config, {}, resolve_variable=variables.get, bundle_target="prod")
    assert rules.include == ("gold/prod/*.sql",)
    assert rules.exclude == ("gold/prod/draft.sql",)
