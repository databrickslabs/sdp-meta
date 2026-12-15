#### Run Integration Tests
1. Install [Databricks CLI](https://docs.databricks.com/dev-tools/cli/index.html)
    - Once you install Databricks CLI, authenticate your current machine to a Databricks Workspace:

    ```commandline
    databricks auth login --host WORKSPACE_HOST
    ```

2. Clone sdp-meta:
    ```commandline
    git clone https://github.com/databrickslabs/sdp-meta.git
    ```

3. Navigate to project directory:
    ```commandline
    cd sdp-meta
    ```

4. Create Python virtual environment:
    ```commandline
    python -m venv .venv
    ```

5. Activate virtual environment:
    ```commandline
    source .venv/bin/activate
    ```

6. Install required packages:
    ```commandline
    # Core requirements
    pip install "PyYAML>=6.0" setuptools databricks-sdk
    
    # Development requirements
    pip install delta-spark==3.0.0 pyspark==3.5.5 pytest>=7.0.0 coverage>=7.0.0
    
    # Integration test requirements
    pip install "typer[all]==0.6.1"
    ```

7. Set environment variables:
    ```commandline
    sdp_meta_home=$(pwd)
    export PYTHONPATH=$sdp_meta_home
    ```

9. Run integration test against cloudfile or eventhub or kafka using below options. To use the Databricks profile configured using CLI then pass ```--profile <profile-name>``` to below command otherwise provide workspace url and token in command line. You will also need to provide a Unity Catalog catalog for which the schemas, tables, and files will be created in.

    By default the runner uses the **JSON** onboarding spec. To run the same test against the **YAML** onboarding spec instead, add ```--onboarding_file_format=yaml``` to any of the commands below. Either format produces equivalent test runs — the runner reads the YAML template, substitutes runtime placeholders, writes the rendered `onboarding.yml`, and feeds it through `OnboardDataflowspec` (which converts to a driver-local temp JSON before handing to Spark). See the **Onboarding file format (JSON or YAML)** section at the bottom of this README for full details.

    - 9a. Run the command for  **cloudfiles**
        ```commandline
        python integration_tests/run_integration_tests.py  --source=cloudfiles --uc_catalog_name=<<uc catalog name>> --profile=<<DEFAULT>>
        ```

      Same test, **YAML onboarding**:
        ```commandline
        python integration_tests/run_integration_tests.py --source=cloudfiles --uc_catalog_name=<<uc catalog name>> --onboarding_file_format=yaml --profile=<<DEFAULT>>
        ```

      The cloudfiles scenario also covers Delta sinks for **both Bronze and
      Silver** (issue [#542](https://github.com/databrickslabs/sdp-meta/issues/542)).
      Each layer writes the same `id` projection to a table destination,
      a `path` destination, and a second table whose saved spec uses legacy
      lowercase `tablename`. The raw JSON and YAML templates mix `tableName`,
      `tablename`, `TableName`, and `TABLENAME` to exercise normalization during
      onboarding. The pre-pipeline setup creates the destination
      tables and seeds that historical JSON spelling directly into the saved
      customer specs after onboarding. The affected specs are not re-onboarded.
      The validator requires non-empty, identical output including duplicate
      multiplicities, and checks that the saved legacy key was not rewritten.
      JSON and YAML templates exercise the same scenario.
      The existing row-filter UDF retains its `is_account_group_member('admins')`
      predicate. The validator saves its CSV report before failing the task on
      new Delta sink validation failures; existing non-sink `Failed!` logs keep
      their prior report-only behavior.

      This intentionally does not run the old wheel with the broken sink:
      historically onboarding succeeded, but Lakeflow could not consume the
      lowercase option. Instead, it reproduces the old persisted payload and
      executes it with the fixed wheel. The separate two-wheel upgrade runner
      below also onboards an isolated lowercase sink fixture with the actual
      SOURCE wheel, provisions its destination, and executes the unchanged
      saved spec only with TARGET. It compares table/path sink outputs with
      the input and checks that the saved options remain byte-for-byte unchanged.
      Only the exact new shared cloudfiles sink fixtures are excluded from that
      runner's baseline pipelines; historical and custom sinks are preserved.

      Local backward-compatibility and demo checks (no workspace required):
      ```commandline
      .venv/bin/python -m pytest tests/test_delta_sink_options.py tests/test_delta_sink_integration.py tests/test_interactive_sink_demo.py tests/test_pipeline_writers.py -q
      ```
      The persisted-spec test uses real local Delta spec tables for both layers,
      reloads them twice through the production read path, verifies canonical
      options reach the mocked `create_sink`, and checks that neither the
      persisted payload nor the Delta table version changed during those reads.
      Real Lakeflow writes are covered by the workspace cloudfiles scenario
      and interactive Stage 10, not by the local mocked sink API.

    - 9b. Run the command for **eventhub**
        ```commandline
        python integration_tests/run_integration_tests.py --uc_catalog_name=<<uc catalog name>> --source=eventhub --dltmeta_sink1=iot --eventhub_secrets_scope_name=eventhubs_creds --eventhub_namespace=int_test-standard --eventhub_port=9093 --eventhub_producer_accesskey_name=producer --eventhub_consumer_accesskey_name=consumer  --eventhub_name_append_flow=test_append_flow --eventhub_accesskey_secret_name=test_secret_name --profile=<<DEFAULT>>
        ```
    Prerequisites for eventhub integration tests:
    1. Running eventhub instance
    2. Create databricks secrets scope for eventhub keys:
       ```commandline
       databricks secrets create-scope eventhubs_creds
       ```
    3. Create databricks secrets to store producer and consumer keys using the scope created in step 2

    Required arguments for EventHubs integration test:
    1. `--eventhub_name` : Your eventhub topic
    2. `--eventhub_namespace` : Eventhub namespace
    3. `--eventhub_port` : Eventhub port
    4. `--eventhub_secrets_scope_name` : Databricks secret scope name
    5. `--eventhub_producer_accesskey_name` : Eventhub producer access key name
    6. `--eventhub_consumer_accesskey_name` : Eventhub access key name


    - 9c. Run the command for **kafka**
        ```commandline
        python integration_tests/run_integration_tests.py --uc_catalog_name=<<uc catalog name>>  --source=kafka --kafka_source_topic=sdp-meta-integration-test --kafka_sink_topic=sdp-meta_inttest_topic --kafka_source_broker=host:9092 --profile=<<DEFAULT>>
        ```
    Optional secret configuration:
    ```commandline
    --kafka_source_servers_secrets_scope_name=<<scope_name>> --kafka_source_servers_secrets_scope_key=<<scope_key>>
    --kafka_sink_servers_secret_scope_name=<<scope_name>> --kafka_sink_servers_secret_scope_key=<<scope_key>>
    ```

    Prerequisites for kafka integration tests:
    1. Running kafka instance

    Required arguments for kafka integration test:
    1. `--kafka_topic` : Your kafka topic name
    2. `--kafka_broker` : Kafka broker address
    
    - 9d. Run the command for **snapshot**
        ```commandline
        python integration_tests/run_integration_tests.py --source=snapshot --uc_catalog_name=<<uc catalog name>> --profile=<<DEFAULT>>
        ```

    - 9e. Run the command for **multi_source_cdc** (issue [#294](https://github.com/databrickslabs/sdp-meta/issues/294))
        ```commandline
        python integration_tests/run_integration_tests.py --source=multi_source_cdc --uc_catalog_name=<<uc catalog name>> --profile=<<DEFAULT>>
        ```

        Same test, **YAML onboarding**:
        ```commandline
        python integration_tests/run_integration_tests.py --source=multi_source_cdc --uc_catalog_name=<<uc catalog name>> --onboarding_file_format=yaml --profile=<<DEFAULT>>
        ```

        End-to-end checks for the multi-source AUTO CDC code path. Seeds three regional bronze CDC tables (`customers_us_cdc`, `customers_eu_cdc`, `customers_apac_cdc`) — each with a different source column shape on purpose (US: `id`/`firstname`/`operation`; EU: `customer_id`/`given_name`/`change_type`; APAC: `cust_id`/`fname`/`op`) — then runs a single silver pipeline that merges all three into one unified `customers` SCD-1 table via `silver_cdc_apply_changes_flows` with per-flow `select_exp` normalization. The validator asserts per-region bronze counts, the silver live-row total, the per-region silver breakdown (proves each per-flow `select_exp` actually ran), and the exact surviving `customer_id` set.

        The workflow is a minimal 3-task fan-in: `setup_sdp_meta_pipeline_spec → sdp-meta-pipeline → validate_results` (no A2 incremental step, no publish-events step). The `sdp-meta-pipeline` task runs **one** combined Lakeflow Spark Declarative Pipeline configured with `layer=bronze_silver` (groups `bronze.group=A1` and `silver.group=A1`), so all three regional bronze CDC tables AND the unified silver multi-source AUTO CDC merge execute inside a single observable DLT flow graph — matching Stage 11 of the interactive demo notebook and the standalone `demo/launch_multi_source_cdc_demo.py`. Seed data lives under [`integration_tests/resources/data/multi_source_cdc/`](resources/data/multi_source_cdc/) and the onboarding template is [`integration_tests/conf/json/multi-source-cdc-onboarding.template`](conf/json/multi-source-cdc-onboarding.template) (YAML sibling: [`conf/yml/multi-source-cdc-onboarding.template.yml`](conf/yml/multi-source-cdc-onboarding.template.yml)).

    - 9f. Run the dedicated **Release A native quality** scenario
        ```commandline
        python integration_tests/run_integration_tests.py --source=quality --uc_catalog_name=<<uc catalog name>> --profile=<<DEFAULT>>
        ```

      Add `--onboarding_file_format=yaml` to exercise the equivalent YAML onboarding and rules. This scenario onboards a non-null Lakeflow `qualityConfig`, processes a deterministic eight-row input (five main, three quarantine, including `NULL` and multi-rule failures), runs the same serverless pipeline a second time to prove idempotency, and validates exact row keys plus ordered `_errors` diagnostics. It also checks native expectation failure counts when the workspace exposes pipeline event-log metrics to the workflow identity; lack of event-log access is recorded in the result artifact while content and diagnostic assertions remain mandatory.

    - 9g. Run the built-in **DQX quality** scenario
        ```commandline
        python integration_tests/run_integration_tests.py --source=quality_dqx --uc_catalog_name=<<uc catalog name>> --profile=<<DEFAULT>>
        ```

      This scenario exercises both DQX output modes in one pipeline. Four feeds (customers, transactions, stores, and products) retain split main/quarantine outputs. A second customer flow omits quarantine configuration and verifies that all rows and diagnostics are retained in a single annotated table. Validation also checks warning-only overlap, persisted snapshots, and second-update stability.

      The integration runner pins DQX `0.16.0` for regression coverage in both JSON and YAML runs. Use the [standalone DQX demo](../demo/README.md#standalone-dqx-demo) to exercise DQX `0.17.2`.

    > **Tip:** any of the seven sources (`cloudfiles`, `eventhub`, `kafka`, `snapshot`, `quality`, `quality_dqx`, `multi_source_cdc`) accepts ```--onboarding_file_format=yaml``` to run the same test against the YAML onboarding spec.


10. Once finished integration output file will be copied locally to
```integration-test-output_<run_id>.txt```

11. Output of a successful run should have the following in the file
```
,0
0,Completed Bronze Lakeflow Spark Declarative Pipeline.
1,Completed Silver Lakeflow Spark Declarative Pipeline.
2,Validating Lakeflow Spark Declarative Pipeline Bronze and Silver Table Counts...
3,Validating Counts for Table bronze_7d1d3ccc9e144a85b07c23110ea50133.transactions.
4,Expected: 10002 Actual: 10002. Passed!
5,Validating Counts for Table bronze_7d1d3ccc9e144a85b07c23110ea50133.transactions_quarantine.
6,Expected: 7 Actual: 7. Passed!
7,Validating Counts for Table bronze_7d1d3ccc9e144a85b07c23110ea50133.customers.
8,Expected: 98928 Actual: 98928. Passed!
9,Validating Counts for Table bronze_7d1d3ccc9e144a85b07c23110ea50133.customers_quarantine.
10,Expected: 1077 Actual: 1077. Passed!
11,Validating Counts for Table silver_7d1d3ccc9e144a85b07c23110ea50133.transactions.
12,Expected: 8759 Actual: 8759. Passed!
13,Validating Counts for Table silver_7d1d3ccc9e144a85b07c23110ea50133.customers.
14,Expected: 87256 Actual: 87256. Passed!
```

---

## Backward-compatibility upgrade test (any source → any target)

`integration_tests/run_backward_compat_tests.py` is a separate orchestrator that proves a customer's existing pipeline can be migrated from `--source_version` to `--target_version` without re-onboarding, changing pipeline IDs, or resetting checkpoints. Phase 2 explicitly replaces legacy runner/configuration surfaces with their canonical SDP-META equivalents.

The test runs in **two phases against the same DLT pipelines**:

| Phase | Wheel install spec | What runs |
|---|---|---|
| 1 | SOURCE main wheel only | onboard A1 → bronze A1 → silver → onboard A2 → bronze A2 → silver → validate Phase 1 row counts and persist them |
| 2 | TARGET main wheel with canonical runner, `sdp_meta_whl`, imports, and task package metadata | when the install surface changes, migrate the existing onboarding task to environment version 2 → migrate pipeline definitions in place → drop a small incremental seed batch → bronze → silver → validate preserved/growing data, unchanged pipeline IDs/checkpoints, and SOURCE-persisted dataflowspec compatibility → smoke-test A1 with `overwrite=False` (the append-onboarding path performs this check itself) |

### Version profiles

Two version-line profiles ship in [`integration_tests/version_profiles.py`](version_profiles.py):

| Profile | Refs it owns | Distribution | Pipeline-config key | Runner notebook | Cross-namespace compatibility |
|---|---|---|---|---|---|
| `legacy` | `v0.0.1` … `v0.0.10` | `dlt_meta` | `dlt_meta_whl` | imports `from src.*` | Historical Phase 1 input only |
| `current` | `v0.1`+, `main`, `feature/sdp-meta` | `databricks_labs_sdp_meta` | `sdp_meta_whl` | canonical imports | Canonical source or target shape; v0.1.x wheels may also contain compatibility shims |

Phase 1 intentionally preserves the selected source profile. Phase 2 always updates the existing pipelines to the target profile's canonical runner and single wheel install. The harness tests migration, not continued availability of the removed compatibility shim.

Profiles are resolved from each git ref by prefix match; pass `--source_profile=<name>` / `--target_profile=<name>` to force resolution for custom branches the registry doesn't recognize.

### Install modes

`--install_mode` picks how each wheel reaches the cluster:

- **`local` (default)** — build wheels via [`integration_tests/wheel_builder.py`](wheel_builder.py) (which uses `git worktree` + `python setup.py bdist_wheel` against the source/target refs), upload them to the per-run UC volume, and reference UC volume paths in both `JobEnvironment.dependencies` and the runner notebook's `%pip install`. This matches what real customers do (install a pre-built artifact); does NOT require workspace egress to GitHub.
- **`git`** — skip the local build entirely. `JobEnvironment.dependencies` and `%pip install` resolve `git+https://github.com/databrickslabs/sdp-meta.git@<ref>` directly. Faster local iteration. The cluster MUST have egress to `--git_repo_url`.
- **`pypi`** — post-release verification. No build or upload: the canonical target installs `databricks-labs-sdp-meta==<target_package_version>` from the live PyPI index. Versions derive from tags with the `v` stripped, or can be pinned with the package-version flags. Requires cluster egress to the workspace PyPI proxy.

### Choosing a scenario

| Scenario | Flags | Phase 1 installs | Phase 2 installs |
|---|---|---|---|
| Pre-release, iterate on uncommitted code | `--install_mode=local --build_target_from_worktree` | wheel built from `--source_version` tag | wheel built from working tree |
| Post-release smoke test | `--install_mode=pypi` | source release from live PyPI | `databricks-labs-sdp-meta==<target ver>` from live PyPI |
| Branch iteration, no builds | `--install_mode=git` | `git+repo@<source ref>` | `git+repo@<target ref>` |

Recommended release workflow: run the local canonical-wheel scenario before
tagging, then `pypi` immediately after publishing.

### Iterating on uncommitted target-side changes — `--build_target_from_worktree`

While developing target-side changes on a feature branch, pass
`--build_target_from_worktree` (requires `--install_mode=local`) to build the
TARGET main wheel from your local working tree instead of from the git ref:

```commandline
python integration_tests/run_backward_compat_tests.py \
    --uc_catalog_name=<<uc catalog name>> \
    --build_target_from_worktree \
    --profile=<<DEFAULT>>
```

The SOURCE wheel still comes from `--source_version` (for example,
`v0.0.10`) and has nothing to do with local edits. Only the TARGET side
honours the working tree.

Use ONLY for development. Production runs should pin a real git ref so the test artifact is reproducible from version control.

### Common upgrade scenarios

```commandline
# Default: v0.0.10 -> main (pre-release canonical target).
python integration_tests/run_backward_compat_tests.py \
    --uc_catalog_name=<<uc catalog name>> \
    --profile=<<DEFAULT>>

# `main` is intentionally a moving pre-release default. For reproducible
# results, pass an immutable target tag or SHA. Before v0.2.0 is tagged, use
# --build_target_from_worktree to test uncommitted local target changes.

# Direct v0.0.10 -> v0.2.0 from the working tree. Leave
# --phase2_append_onboarding off to test the original spec tables as-is.
python integration_tests/run_backward_compat_tests.py \
    --uc_catalog_name="<uc catalog name>" \
    --profile="<workspace profile>" \
    --source_version=refs/tags/v0.0.10 --source_profile=legacy \
    --target_version=v0.2.0 --install_mode=local \
    --build_target_from_worktree --phase_timeout_min=40

# v0.1.1 -> the v0.2.0 candidate from the working tree. Do not pass
# --phase2_append_onboarding: prove the original spec tables work unchanged.
python integration_tests/run_backward_compat_tests.py \
    --uc_catalog_name=<<uc catalog name>> \
    --source_version=refs/tags/v0.1.1 --source_profile=current \
    --target_version=v0.2.0 --build_target_from_worktree \
    --profile=<<DEFAULT>>

# Legacy publishing mode on pipeline-managed standard compute. This creates
# pipelines with `target=` and `serverless=False`, then upgrades their wheel
# in place while retaining the legacy publishing mode.
python integration_tests/run_backward_compat_tests.py \
    --uc_catalog_name=<<uc catalog name>> \
    --pipeline_mode=standard_legacy \
    --pipeline_num_workers=2 \
    --profile=<<DEFAULT>>

# Same scenario, but install wheels via git+https instead of local build:
python integration_tests/run_backward_compat_tests.py \
    --uc_catalog_name=<<uc catalog name>> \
    --install_mode=git \
    --profile=<<DEFAULT>>

# Issue #460: after the wheel swap, append-onboard twice with the target
# wheel and verify the physical v0.0.10 UC spec tables evolve idempotently.
python integration_tests/run_backward_compat_tests.py \
    --uc_catalog_name=<<uc catalog name>> \
    --source_version=v0.0.10 \
    --target_version=issue_460 \
    --target_profile=current \
    --build_target_from_worktree \
    --phase2_append_onboarding \
    --profile=<<DEFAULT>>

# Post-release smoke test from the live PyPI index.
python integration_tests/run_backward_compat_tests.py \
    --uc_catalog_name=<<uc catalog name>> \
    --install_mode=pypi \
    --source_version=v0.0.10 \
    --target_version=v0.2.0 \
    --profile=<<DEFAULT>>

# Current release pair (post-shim → post-shim, e.g. v0.2.0 → a later release).
# Same one-wheel/one-key contract — the namespace does not change,
# so no compat shim is needed in the wheel either way.
python integration_tests/run_backward_compat_tests.py \
    --uc_catalog_name=<<uc catalog name>> \
    --source_version=v0.2.0 \
    --target_version=<later-version> \
    --profile=<<DEFAULT>>

# Custom branches with explicit profile pins (used when the branch
# name doesn't match a registered prefix). Source ≠ target so the test
# exercises the historical-source migration path:
python integration_tests/run_backward_compat_tests.py \
    --uc_catalog_name=<<uc catalog name>> \
    --source_version=v0.0.10            --source_profile=legacy \
    --target_version=feature/remove-shims --target_profile=current \
    --profile=<<DEFAULT>>

# Skip cleanup on success/failure so the run state is debuggable;
# add --cleanup to wipe pipelines/jobs/schemas/volumes when done.
python integration_tests/run_backward_compat_tests.py \
    --uc_catalog_name=<<uc catalog name>> --cleanup --profile=<<DEFAULT>>
```

### Pipeline execution modes

`--pipeline_mode` controls both pipeline compute and the publishing-mode
contract under test:

- `serverless_dpm` (default) creates serverless pipelines with `schema=`.
  This is the existing default-publishing-mode upgrade test.
- `standard_legacy` creates pipeline-managed standard compute with
  `serverless=False`, `target=`, and a default `PipelineCluster`. It requires
  `--pipeline_num_workers` (at least `1`) and verifies the legacy publishing
  mode after pipeline creation and after the Phase 2 wheel swap.

`standard_legacy` is intentionally not an existing all-purpose cluster ID:
Lakeflow Declarative Pipelines creates and manages its standard compute from
the supplied worker count. Use a UC-enabled workspace whose policy permits
standard pipeline compute and whose identity can create schemas, volumes, and
pipelines in `--uc_catalog_name`. Start with two workers; increase the count
only when the input size or your workspace policy requires it.

The test retains pipeline IDs and checkpoints while migrating the runner,
wheel configuration key, and task package metadata. It fails immediately if
the service returns a serverless or DPM (`schema=`) pipeline for this mode.
After a successful run, inspect the two emitted
`backward_compat_phase*.csv` files: every Phase 2 validation line must end in
`Passed!`.

### What changes between phases (and what doesn't)

**Stays identical across both phases:**
- The three DLT pipeline IDs (created in Phase 1, reused in Phase 2 via `pipelines.update()`).
- Per-pipeline DLT checkpoints — Auto Loader picks up Phase 2's incremental seed by checkpoint, not by re-listing.
- The dataflowspec table — Phase 2 reads what Phase 1 persisted; new fields are backfilled to documented defaults by `populate_additional_df_cols`.

**Changes between Phase 1 and Phase 2:**
- The install coordinate changes from the SOURCE package to `databricks-labs-sdp-meta`.
- The runner changes to `init_sdp_meta_pipeline.py` with canonical imports.
- The pipeline configuration key changes from the source profile's key to `sdp_meta_whl`.
- Python wheel tasks use `databricks_labs_sdp_meta` as `package_name`.

### Output

Two CSVs land locally on completion:

```
backward_compat_phase1_<run_id>.csv   # row-count assertions per table after Phase 1
backward_compat_phase2_<run_id>.csv   # data preservation + growth + dataclass compat after Phase 2
```

Every line in either CSV ending in `Passed!` is a green assertion; any line ending in `Failed!` is a red one. The Phase 2 validator is the authoritative source for the "upgrade does not break the customer's pipeline" claim.

---

## Onboarding file format (JSON or YAML)

The integration test runner can drive every supported source (`cloudfiles`, `eventhub`, `kafka`, `snapshot`, `multi_source_cdc`) with either a JSON or a YAML onboarding spec. The format is selected per-run with a single CLI flag:

```commandline
--onboarding_file_format=json   # default
--onboarding_file_format=yaml   # also accepts 'yml'
```

### Where the conf files live

Templates and reference configs are organized into format-specific subdirectories so each format has its own self-contained tree:

```
integration_tests/conf/
├── json/
│   ├── cloudfiles-onboarding.template
│   ├── cloudfiles-onboarding_A2.template
│   ├── eventhub-onboarding.template
│   ├── kafka-onboarding.template
│   ├── snapshot-onboarding.template
│   ├── multi-source-cdc-onboarding.template
│   ├── silver_transformations.json
│   ├── silver_transformations_snapshot.json
│   └── dqe/
│       ├── customers/{bronze,silver}_data_quality_expectations.json
│       ├── iot/{bronze,silver}_data_quality_expectations.json
│       └── transactions/{bronze,silver}_data_quality_expectations.json
└── yml/
    ├── cloudfiles-onboarding.template.yml
    ├── cloudfiles-onboarding_A2.template.yml
    ├── eventhub-onboarding.template.yml
    ├── kafka-onboarding.template.yml
    ├── snapshot-onboarding.template.yml
    ├── multi-source-cdc-onboarding.template.yml
    ├── silver_transformations.yml
    ├── silver_transformations_snapshot.yml
    └── dqe/
        ├── customers/{bronze,silver}_data_quality_expectations.yml
        ├── iot/{bronze,silver}_data_quality_expectations.yml
        └── transactions/{bronze,silver}_data_quality_expectations.yml
```

The two trees are kept structurally equivalent: each YAML template references its `/yml/` siblings for `silver_transformation_*` and `*_data_quality_expectations_*` paths, and each JSON template references its `/json/` siblings. Pick a format and stay in it.

### How the path translation works

The dataclass defaults all point at the `/json/` tree. When the runner is started with `--onboarding_file_format=yaml`, `SDPMetaRunnerConf.__post_init__` rewrites every relevant path through a single helper, `_to_yaml_variant`:

| Default (JSON mode) | Becomes (YAML mode) |
|---|---|
| `integration_tests/conf/json/cloudfiles-onboarding.template` | `integration_tests/conf/yml/cloudfiles-onboarding.template.yml` |
| `integration_tests/conf/json/eventhub-onboarding.template`   | `integration_tests/conf/yml/eventhub-onboarding.template.yml`   |
| `integration_tests/conf/json/kafka-onboarding.template`      | `integration_tests/conf/yml/kafka-onboarding.template.yml`      |
| `integration_tests/conf/json/snapshot-onboarding.template`   | `integration_tests/conf/yml/snapshot-onboarding.template.yml`   |
| `integration_tests/conf/json/multi-source-cdc-onboarding.template` | `integration_tests/conf/yml/multi-source-cdc-onboarding.template.yml` |
| `integration_tests/conf/json/onboarding.json` *(generated)*  | `integration_tests/conf/yml/onboarding.yml` *(generated)*       |
| `integration_tests/conf/json/onboarding_A2.json` *(generated)* | `integration_tests/conf/yml/onboarding_A2.yml` *(generated)*  |

The transformation rules are:
1. Swap the path segment `/json/` → `/yml/`.
2. `.template` → `.template.yml`, `.json` → `.yml`. Already-YAML paths (`.yml`/`.yaml`) are returned unchanged.

### Inputs vs outputs

There are two distinct kinds of paths:

- **Templates (committed):** `cloudfiles_template`, `eventhub_template`, `kafka_template`, `snapshot_template`, `cloudfiles_A2_template`, `multi_source_cdc_template`. Both `/json/*.template` and `/yml/*.template.yml` siblings exist on disk.
- **Onboarding outputs (generated):** `onboarding_file_path`, `onboarding_A2_file_path`, `onboarding_fanout_file_path`. The runner reads the template, substitutes runtime placeholders (`{uc_volume_path}`, `{uc_catalog_name}`, `{bronze_schema}`, etc.) via `generate_onboarding_file()`, and writes the rendered result to the format-specific output path. These files are gitignored — they only exist after a test run.

### What happens after the file is written

Once the rendered onboarding file is written, it is handed to `OnboardDataflowspec.__get_onboarding_file_dataframe`:

- `.json` path → read directly with `spark.read.option("multiline","true").json(...)`.
- `.yml`/`.yaml` path → `convert_yml_to_json(...)` parses the YAML via Spark IO (so cloud paths like `/Volumes/...`, `dbfs:/...`, `s3://...`, `abfss://...` all work), serializes the parsed structure to a **driver-local** temp JSON file (`tempfile.mkdtemp("sdp_meta_onboarding_")`), and the local file is then handed to Spark's native JSON reader. The original YAML on the (possibly remote) source filesystem is never modified, and no JSON sibling is written next to it.

DQE files and silver-transformation files referenced from inside the onboarding spec follow the same `_load_structured_file` path: both `.json` and `.yml` extensions parse transparently.

### Worked example

Run cloudfiles end-to-end against the YAML spec:

```commandline
python integration_tests/run_integration_tests.py \
    --source=cloudfiles \
    --uc_catalog_name=<<uc catalog name>> \
    --onboarding_file_format=yaml \
    --profile=<<DEFAULT>>
```

What the runner does, in order:

1. `SDPMetaRunnerConf.__post_init__` sees `onboarding_file_format=yaml` and rewrites:
    - `cloudfiles_template` → `integration_tests/conf/yml/cloudfiles-onboarding.template.yml`
    - `cloudfiles_A2_template` → `integration_tests/conf/yml/cloudfiles-onboarding_A2.template.yml`
    - `onboarding_file_path` → `integration_tests/conf/yml/onboarding.yml`
    - `onboarding_A2_file_path` → `integration_tests/conf/yml/onboarding_A2.yml`
2. `generate_onboarding_file` reads the YAML template as text, substitutes placeholders, and writes the rendered YAML to `integration_tests/conf/yml/onboarding.yml`.
3. The rendered onboarding YAML is uploaded to the UC volume alongside its referenced YAML DQE and silver-transformation files.
4. The pipeline runs and validates row counts. The output file `integration-test-output_<run_id>.txt` is identical in shape to the JSON-mode output.

### Troubleshooting

- **`FileNotFoundError: integration_tests/conf/yml/<something>.template.yml`** — the YAML sibling for that source is missing. All five committed templates listed above must be present; the `_to_yaml_variant` helper does not synthesize missing siblings.
- **`Onboarding file format not supported!`** — `onboarding_file_path` does not end in `.json`, `.yml`, or `.yaml`. Check that you didn't override `--onboarding_file_path` with a non-conforming extension.
- **`YAML onboarding file '...' is empty or could not be parsed`** — the YAML template rendered to an empty document or the YAML is malformed after substitution. Inspect the generated `integration_tests/conf/yml/onboarding.yml` from the failed run.