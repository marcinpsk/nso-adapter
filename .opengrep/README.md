<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com> -->

# Local review checks

Run the custom checks before a commit:

```sh
scripts/check-review-patterns test
scripts/check-review-patterns scan
```

Install OpenGrep from its official release, or set `OPENGREP_BIN` to an
installed executable. The rules and fixtures are tested with OpenGrep 2.2.0.
Install the repository hooks with `pre-commit install --install-hooks`.

The pre-commit hooks scan the adapter package when Python code, the rules, or
the runner changes. Rule changes also run the annotated fixtures. Missing
OpenGrep, invalid rules, and findings fail the hook. An explicit target is also
supported: `scripts/check-review-patterns scan path/to/file.py`. Arguments after
`scan` are paths, not scanner options. Ruff excludes only `.opengrep/tests`
because its deliberate defects are invalid production style.

## Preserve CodeRabbit's default scan

The rules live in `.opengrep/nso-rules.yaml`. Keep this custom filename. A
standard OpenGrep or Semgrep configuration filename can replace CodeRabbit's
fallback rule packs.

Run these custom rules only in pre-commit. Do not add them to GitHub Actions.
CodeRabbit skips OpenGrep when OpenGrep already runs in GitHub workflows. The
existing CI test and lint gates continue to run.

See the [CodeRabbit OpenGrep configuration](https://docs.coderabbit.ai/tools/opengrep)
for its configuration names and workflow skip conditions.

## Coverage

| Rule | Coverage and accepted limits |
| --- | --- |
| `nso-api-vlan-id-type` | Reject bare integer and `Uint` annotations on fields named `*vlan*` in API classes, except classes ending in `Out`. It checks syntax, not Pydantic inheritance, so a non-model class with such a field can also be flagged. |
| `nso-authority-write`, `nso-authority-write-generation`, `nso-authority-write-cutover`, `nso-authority-write-generation-shadow`, `nso-authority-write-cutover-shadow` | Reject direct and chained assignments, resolved built-in `setattr` aliases, resolved `DeviceProjectionStream` constructor keywords, ORM keyword and ordered-value writes, authority keys in literal or constructed mappings, and authority names in `insert(...).from_select(...)`. Mapping checks can flag a dictionary intended for another model. Computed keys and `getattr` writes remain outside this guard. |
| `nso-authority-augmented-write`, `nso-authority-augmented-write-generation`, `nso-authority-augmented-write-generation-shadow`, `nso-authority-augmented-write-cutover` | Reject augmented assignment to an authority attribute on any receiver expression, including indexed receivers, class methods, and nested functions. Only the four sanctioned module-level functions in `generation.py` are exempt. Computed attribute names remain outside this guard. |
| `nso-authority-reset-value`, `nso-authority-reset-revision`, `nso-authority-reset-rebound-null` | In `cutover.py` `deauthorize_for_cutover`, accept only resolved `sqlalchemy.null()` for `authorized_document` and literal integer `0` for `authorized_revision` and `applied_revision`. String and column-object mapping keys share this check. A local `null()` and Python `None` are rejected. Local definitions and assignments that rebind an imported NULL callable, or the module receiver of a qualified call, are rejected for the tested direct and ORM keyword write forms. |
| `nso-authority-raw-sql` | Conservatively reject a single Python string literal that contains both `UPDATE` or `INSERT` and a whole-word authority column name. Python implicit string concatenation forms one literal to OpenGrep. The rule deliberately flags mentions in predicates and comments, and does not parse SQL targets. Dynamically assembled SQL and direct database administration remain outside this guard. |
| `nso-generation-construction`, `nso-generation-construction-producer`, `nso-generation-construction-shadow` | Reject resolved `DeploymentGeneration` construction outside the module-level `generation.py` `_store_generation`, including nested functions, class methods, absolute import and module aliases. Ruff `TID252` bans relative imports in the package, so a relative alias cannot bypass it. |
| `nso-link-control-writer`, `nso-link-control-writer-onboarding` | Reject a call of `set_scope`, `rekey_device`, `offboard_device` or `upsert_failover_ips` outside `nso_adapter/core/link.py` (#1930): only the fenced link transaction replaces a device's scope, management addresses or NSO identity, or offboards it. `offboard_device` trusts its caller to hold the device claim, so the claimed `teardown_device` (the bare-id delete) is its one other caller. Only in `nso_adapter/core/onboarding.py` is an `offboard_device` call in a module-level function of that name exempt; a class method or nested function of that name, or a function of that name in another module, is reported, and the other three calls are reported in it too. The rule matches resolved imports, aliases, attribute calls and bare names, so a new local function with one of these names is also reported. Limits: direct ORM writes to the scope, settings, address or device rows, `getattr` calls and stored references stay outside this guard. |
| `nso-export-read-outside-the-census` | Reject a read of network-state-export sections (the three client reads, `classify_envelope_family_read`, `_live_family_sections`, `outcome_for`) outside the named census consumers, which admit collection coverage before they use the data (#1833). It matches function names, not modules, so a new function that reuses a census name passes. The census tests in `tests/core/test_collection_coverage_census.py` also require a declaration for every collection. |
| `nso-store-async-engine-factory` | Reject direct `create_async_engine()` calls in the adapter outside `create_store_engine()`. The factory requires `postgresql+asyncpg://` before it creates an engine. |
| `nso-api-evidence-on-event-loop` | Reject a call to `evidence_envelope`, `evidence_digest`, or a named envelope builder (`_job_out`, `_device_generation_out`, `_device_generation_listing_out`, `_evidence_head_out`, `_evidence_attempt_out`, `_attempt_generation_out`) inside an async function in `nso_adapter/api/`, unless it runs inside a lambda passed to `anyio.to_thread.run_sync(...)` or inside the body of a nested function that the same block later passes to `anyio.to_thread.run_sync`. An eager argument of `run_sync` and a statement between the nested function and `run_sync` run on the event loop and are reported. A lambda nested inside an eager argument is still exempt. It matches function names, so a new envelope builder with another name passes until it is added to the list. |
| `nso-api-offloaded-builder-called-on-loop` | Reject a direct call, inside an async function in `nso_adapter/api/`, of a nested function that the same function also passes to `anyio.to_thread.run_sync`. The direct call runs the offloaded evidence work on the event loop, before or after the offload. A call inside a lambda passed to `run_sync`, or inside the body of another nested function passed to `run_sync`, runs on the worker and is exempt; an eager argument of `run_sync` and a parameter default of that other function run on the event loop and are reported. A lambda in that default defers the call, unless the default calls the lambda. OpenGrep cannot bind a lambda parameter default, so a call in a lambda default passes. As in `nso-api-evidence-on-event-loop`, a lambda nested inside an eager argument is still exempt. The rule uses the OpenGrep `match:` syntax, because only that syntax can negate a conjunction of `inside` patterns that share a metavariable. A function defined at module level is not covered: `nso-api-evidence-on-event-loop` reports its direct calls. An offload inside a nested block such as `async with` is not matched here, and `nso-api-evidence-on-event-loop` does not exempt that body either. |
| `nso-api-evidence-in-default-argument` | Reject the same calls in a parameter default of a `def` inside an async function in `nso_adapter/api/`. A default runs when the `def` statement runs, on the event loop. A call inside a lambda in the default (unless the default calls that lambda), and a default of a `def` nested in an offloaded body, are exempt. OpenGrep cannot bind a lambda parameter default, so a builder call in a lambda default passes. |

These rules scan `nso_adapter/` production code; fixtures are the only included test path.

`nso-outcome-raw-exception-renderer` rejects traceback logging and raw exception
values in every positional or structured log field. It covers `nso_adapter/main.py`,
`core/importer.py`, `core/generation.py`, `core/jobs.py`, `core/removal.py`, `core/failover.py`,
`bindings/netbox/client.py`, `bindings/netbox/mapper.py`, `bindings/netbox/writer.py`,
`notifications/sse_subscriber.py`, `notifications/persistent_subscriber.py`, and the
outcome bookkeeping logs in `refresh_engine.py` and `redistribution.py`. These logs
use `failure_detail` for generic exceptions so an HTTP failure cannot repeat a request URL
or server text. The behavioral and AST regressions in `tests/core/test_importer_failure_sinks.py`
remain authoritative for the classification contract and complete Python syntax.
`asn_refusal_detail` preserves the domain-owned redacted envelope for an exact
`AsnRuleViolation`. Its runtime type check rejects unrelated exceptions and subclasses.
The AST guard pins its executable definition. Raw exception fields remain rejected.
`nso-asn-refusal-truncated-diagnostic` rejects generic classification of a caught
`AsnRuleViolation` when the result reaches a log field or argument, including aliases.
The rule recognizes the explicit catch name. It distinguishes nested generic catches
that bind the same variable from references to the outer ASN refusal.
The pre-commit AST guard scans guarded modules for exception aliases after
context-manager exits. Its control-flow model tracks conditional and later
assignments that OpenGrep cannot classify reliably.

`failover.py`, `client.py`, `mapper.py` and `writer.py` joined the list because each NSO or
NetBox call takes the device or interface identity as an argument, so the raised
transport error repeats it and the handler logged it raw. `mapper.py` is the narrowest
case: its PATCH URL carries the NetBox interface id and its POST payload carries the
interface name. `rejection_detail` is
the second approved classifier, for a NetBox rejection body: NetBox repeats the
submitted value in its validation messages, and a response key can repeat it too.
Only the body's shape and counts travel. The
remaining modules named in `test_guarded_modules_never_log_raw_exception_text` are
tracked by the universal-guard card; this list is still an allowlist, not the tree.

`nso-diagnostic-raw-identifier` rejects `device_name`, `device`, `nso_device`, and
`lag_name` fields, plus raw SSE `stream`, `stream_url`, and `url` fields. Its
allowlist covers `nso_adapter/main.py`, `nso_adapter/api/capability.py`,
`nso_adapter/api/intent.py`, `nso_adapter/api/interface_ip.py`,
`nso_adapter/bindings/netbox/client.py`, `nso_adapter/bindings/netbox/mapper.py`,
`nso_adapter/bindings/netbox/writer.py`, `nso_adapter/core/apply.py`,
`nso_adapter/core/capability.py`, `nso_adapter/core/failover.py`,
`nso_adapter/core/importer.py`, `nso_adapter/core/jobs.py`,
`nso_adapter/core/lag_topology.py`, `nso_adapter/core/onboarding.py`,
`nso_adapter/core/redistribution.py`, `nso_adapter/core/refresh_engine.py`,
`nso_adapter/core/removal.py`, `nso_adapter/core/route_policy.py`,
`nso_adapter/core/scheduler.py`, `nso_adapter/core/static_route_reader.py`,
`nso_adapter/core/topology_interfaces.py`,
`nso_adapter/notifications/sse_subscriber.py`,
`nso_adapter/notifications/persistent_subscriber.py`, `nso_adapter/nso/apply.py`,
`nso_adapter/nso/client.py`, and the `review-patterns.py` fixture. It matches the
keyword name, so it sees only a value written directly into the field.
`nso-route-policy-raw-name` rejects a device-derived `name` field in
`nso_adapter/core/route_policy.py` diagnostic calls.

It does **not** reject the NSO instance name, under either spelling. The instance
name is operator-authored configuration, not caller text: every endpoint that takes
one refuses a name absent from the configured set, so a caller selects from that set
and cannot inject a value. The fixture pins both `nso_instance=` and `instance=` as
allowed, and the alias rule carries no instance source, so the two rules agree.

`nso-diagnostic-raw-identifier-alias` covers the flow the keyword rule cannot
see: a taint rule carrying `nso_device_name`, `ned_id`, `sw_version` and the SSE
stream URL through a local alias into any logger field, whatever that field is
named. Both rules guard the same module list.

These records use `device_id` when a stored device exists and omit the external
identifier otherwise.

`nso-raised-message-raw-identifier` covers the other publication path: a RAISED
message. Both identifier rules above sink on `logger.*`, so neither sees a name
interpolated into an exception, which `str(exc)`, `repr(exc)` and any formatted
traceback then publish with no handler able to take it back out. The rule carries the
same identifier vocabulary into the message expression of a `raise`, through
f-strings, `format`, `%` and concatenation, a local alias, or a bare first argument.
`RemovalBlockedError` stores its argument in `orphans` and sets a fixed message.

It sinks on the MESSAGE, not on the `raise`: a `detail=` field is a different
question, answered by whether its consumer renders it. It is the only guard here with
no module allowlist, because the class applies to every module and the rule is silent
over the whole package. `$D.id` and `$RESPONSE.status_code` are sanitized, the
adapter's own identifier and a closed integer; `$RESPONSE.text` is deliberately not,
because a device-named URL lets the server echo the submitted name straight back.

`nso-api-validation-error-raw-exception-renderer` rejects every supported raw
renderer in device validation responses. `nso-api-validation-error-raw-data-alias`
tracks request and exception values through aliases to the same response field.
These responses use authored text so caller-controlled values do not return on the wire.

`nso-api-unknown-request-renderer` tracks the submitted removal scope into
any `api_error` in `action_force_removal`. It covers direct, formatted, converted, and aliased
values. The rule makes sure that no endpoint error response returns the submitted scope.
`nso-api-conflict-handler-contract` refuses every `LookupError` handler in the device
API. Its last two handlers went with the old onboard and rekey endpoints (#1930); a new
refusal uses an authored message and a stable reason.

`nso-failure-detail-raw-exception-renderer` rejects common direct string,
representation, interpolation, and formatting of the shared formatter
parameter. The AST regression in `test_importer_failure_sinks.py` is the
complete guard: it rejects aliases and permits the input only in type checks,
the exact enum-kind lookup, and numeric HTTP status access.

A scan fails when OpenGrep parses a file only partially (kb #1718), because the
rules cannot see the skipped code. OpenGrep 2.2.0 parses the whole package,
including its PEP 695 type aliases and generic functions.

No finite ruleset catches every review finding. Add an annotated defect and a
valid nearby shape before adding a rule. First confirm that the defect is
missed. Then implement the rule and run both commands above. Do not add a broad
suppression to make the tree pass.
