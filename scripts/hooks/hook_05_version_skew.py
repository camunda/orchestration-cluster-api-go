"""Hook 05 — version-skew tolerance.

openapi-generator emits a strict UnmarshalJSON that hard-fails when a
spec-required property is absent from the raw JSON. The bundled spec runs ahead
of shipped servers, so some spec-required fields are never emitted by any running
cluster (e.g. `physicalTenantId` on ActivatedJobResult — see issue #3), which
makes otherwise-valid responses fail to decode.

This hook removes such fields from the generated `requiredProperties` presence
checks so the responses decode. The fields remain on the struct and simply take
their zero value when the server omits them. Only the required-*presence* check
is relaxed; nothing else about the model changes.

Two relaxation modes:
  * VERSION_SKEW_OPTIONAL — relaxed in every model. Use for globally-unique
    field names that are spec-ahead-of-server.
  * MODEL_SCOPED_OPTIONAL — relaxed only in the named model file. Use for
    common field names (e.g. `resource`, `form`) that are legitimately required
    on other models but are mutually-exclusive union members on this one.

Extend either as further spec-ahead-of-server / union-shaped fields are found (a
broader audit is advisable per issue #3).
"""
from __future__ import annotations

import re
from pathlib import Path

# TEMPORARY: fields that are required in the bundled spec (which tracks camunda
# `main`, ahead of released servers) but are not emitted by the integration
# server we pin (8.10.0-alpha3). Each entry is a stopgap — REMOVE it once the
# pinned server emits the field (or the spec is corrected), so the
# required-presence check is restored. Confirmed against the live 8.10.0-alpha3
# cluster; revisit per issue #3's broader audit.
VERSION_SKEW_OPTIONAL = [
    # TEMPORARY: not emitted by 8.10.0-alpha3 (ActivatedJobResult). Blocks the
    # job worker. Drop when the pinned server emits it.
    "jobLeaseToken",
    # TEMPORARY: required across 8 result schemas (CreateProcessInstanceResult,
    # ProcessInstanceResult, ActivatedJobResult, JobSearchResult, UserTaskResult,
    # DecisionInstanceResult, DecisionInstanceGetQueryResult,
    # CorrelatedMessageSubscriptionResult) but observed absent from release-server
    # responses during integration testing. Blocks CreateProcessInstance and
    # searches. Drop when the pinned server emits it.
    "businessId",
    # TEMPORARY: added in 8.10 (addedInVersion) and required on
    # ProcessInstanceResult in the bundled spec (tracks camunda `main`), but not
    # emitted by 8.10.0-alpha3. Blocks CreateProcessInstance/searches/reads.
    # Drop when the pinned server emits it.
    "suspendedDate",
    # TEMPORARY: added on camunda `main` (2026-10-22..27) and required on
    # ProcessInstanceResult, IncidentResult, DecisionInstanceResult and
    # DecisionInstanceGetQueryResult, but not emitted by 8.10.0-alpha3. Blocks
    # process-instance, incident and decision-instance reads/searches. Drop when
    # the pinned server emits it.
    "storageOrdinal",
]

# Fields relaxed only within a specific model file. DeploymentMetadataResult
# declares processDefinition/decisionDefinition/decisionRequirements/form/resource
# all required, but a deployment response populates exactly the members matching
# the deployed resource kinds (e.g. only processDefinition for a BPMN); the server
# omits the rest, so the strict all-required check rejects valid responses. The
# field names collide with genuinely-required fields on other models, so they must
# be scoped here rather than in VERSION_SKEW_OPTIONAL.
MODEL_SCOPED_OPTIONAL = {
    "model_deployment_metadata_result.go": [
        "processDefinition",
        "decisionDefinition",
        "decisionRequirements",
        "form",
        "resource",
    ],
    # TEMPORARY (issue #3): physicalTenantId is not emitted by 8.10.0-alpha3 on
    # ActivatedJobResult. Scoped to this model only (rather than
    # VERSION_SKEW_OPTIONAL) so it does not also relax the genuinely-required
    # physicalTenantId field on PhysicalTenantTopology (cluster topology),
    # which the pinned server does emit.
    "model_activated_job_result.go": [
        "physicalTenantId",
    ],
    # TEMPORARY: variable `metadata` (protection mode, camunda/camunda@1755d626)
    # is required on main but not emitted by 8.10.0-alpha3. Scoped because
    # `metadata` is genuinely required on cluster-variable and document models.
    # TEMPORARY: `isAnonymous` added in 8.11 and required on the authentication
    # responses; servers predating it omit it. Absent means false: older servers
    # only ever returned authenticated users. Scoped to the user-result models.
    "model_camunda_user_result.go": ["isAnonymous"],
    "model_authenticated_camunda_user_result.go": ["isAnonymous"],
    "model_variable_result.go": ["metadata"],
    "model_variable_result_base.go": ["metadata"],
    "model_variable_search_result.go": ["metadata"],
    # TEMPORARY: user task `displayName` added in 8.11 and required on both
    # user-task result models; servers predating it omit it. Absent means no
    # display name, the same as the spec's null. Scoped because `displayName`
    # is genuinely required on the user models.
    # TEMPORARY: `variables` (the `includeVariables` result) added on camunda
    # `main` and required on UserTaskResult; servers predating it omit it.
    # Absent means no variables, the same as the spec's empty array. Scoped
    # because `variables` is genuinely required on UserTaskLookupResult.
    "model_user_task_result.go": ["displayName", "variables"],
    "model_user_task_lookup_result.go": ["displayName"],
    # TEMPORARY: `processName` added in 8.11 and required on the create-instance and
    # deployment results; servers predating it omit it. Absent means no name, the same
    # as the spec's empty string for a BPMN without one. Scoped because `processName`
    # is genuinely required on UserTaskResult (since 8.8).
    "model_create_process_instance_result.go": ["processName"],
    "model_deployment_process_result.go": ["processName"],
    # TEMPORARY: wait-state `startDate` added after the 8.10 endpoint shipped and
    # required on its result; servers predating it omit it. Absent means unknown, the
    # same as the spec's null for wait states created before the field existed. Scoped
    # because `startDate` is genuinely required on other result models.
    "model_element_instance_wait_state_result.go": ["startDate"],
}


def run(ctx) -> None:
    client_dir: Path = ctx["client_dir"]
    # Match a bare slice element like `\t\t\t"physicalTenantId",` — this is only
    # ever a requiredProperties entry; field tags and setters use other shapes.
    global_patterns = [re.compile(r'^\s*"' + re.escape(f) + r'",\s*$') for f in VERSION_SKEW_OPTIONAL]

    total = 0
    files = 0
    for f in sorted(client_dir.glob("model_*.go")):
        patterns = list(global_patterns)
        for scoped in MODEL_SCOPED_OPTIONAL.get(f.name, ()):
            patterns.append(re.compile(r'^\s*"' + re.escape(scoped) + r'",\s*$'))

        lines = f.read_text(encoding="utf-8").splitlines(keepends=True)
        kept = [ln for ln in lines if not any(p.match(ln) for p in patterns)]
        removed = len(lines) - len(kept)
        if removed:
            f.write_text("".join(kept), encoding="utf-8")
            total += removed
            files += 1
    print(f"    relaxed {total} version-skew required-field check(s) across {files} file(s)")
