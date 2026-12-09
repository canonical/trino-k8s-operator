# Copyright 2023 Canonical Ltd.
# See LICENSE file for licensing details.

"""Unit tests for the Grafana dashboard rendering."""

import dataclasses
import json
from pathlib import Path

import pytest
from charms.grafana_k8s.v0.grafana_dashboard import LZMABase64
from ops.testing import Context, Relation, StoredState

from charm import TrinoK8SCharm
from dashboard import render_dashboard
from tests.unit.helpers import build_coordinator_state

TEMPLATE = Path(__file__).parents[2] / "src" / "grafana_dashboards" / "trino-monitoring.json.tmpl"
OLD_UID = "030c2d0ea5bc1e7e855faafad3b9b8c71822dc6d"


def _variables(dashboard: dict) -> dict:
    """Return the dashboard variables keyed by name."""
    return {v["name"]: v for v in dashboard["templating"]["list"]}


def _published_dashboards(relation) -> dict:
    """Return the dashboards published on a relation, keyed by uid."""
    templates = json.loads(relation.local_app_data["dashboards"])["templates"]
    dashboards = (
        json.loads(LZMABase64.decompress(template["content"])) for template in templates.values()
    )
    return {dashboard["uid"]: dashboard for dashboard in dashboards}


def test_render_sets_model_defaults():
    """The model variables open on the given model."""
    dashboard = json.loads(render_dashboard(TEMPLATE, "my-model", "uuid-1"))
    variables = _variables(dashboard)

    for name, value in (
        ("juju_model", "my-model"),
        ("juju_model_uuid", "uuid-1"),
    ):
        assert variables[name]["current"] == {
            "text": [value],
            "value": [value],
        }


def test_render_keeps_other_models_selectable():
    """includeAll/multi stay on, and no other variable or panel changes."""
    original = json.loads(TEMPLATE.read_text())
    rendered = json.loads(render_dashboard(TEMPLATE, "my-model", "uuid-1"))

    for name in ("juju_model", "juju_model_uuid"):
        assert _variables(rendered)[name]["includeAll"] is True
        assert _variables(rendered)[name]["multi"] is True
        _variables(rendered)[name].pop("current", None)
        _variables(original)[name].pop("current", None)
    assert rendered == original


def test_render_missing_variable_raises(tmp_path):
    """A template without the model variables is rejected."""
    template = tmp_path / "dash.json"
    template.write_text(json.dumps({"templating": {"list": [{"name": "juju_unit"}]}}))

    with pytest.raises(ValueError, match="juju_model"):
        render_dashboard(template, "m", "u")


def test_render_candidate_has_its_own_title_and_uid():
    """The candidate is a separate dashboard, still defaulting to the model."""
    final = json.loads(render_dashboard(TEMPLATE, "my-model", "uuid-1", "trino-k8s"))
    candidate = json.loads(
        render_dashboard(TEMPLATE, "my-model", "uuid-1", "trino-k8s", candidate=True)
    )

    assert final["title"] == "Trino K8s"
    assert candidate["title"] == "Trino K8s (Candidate)"
    assert candidate["uid"] != final["uid"]
    for dashboard in (final, candidate):
        assert _variables(dashboard)["juju_model"]["current"]["value"] == ["my-model"]


def test_charm_publishes_old_and_candidate_dashboards(ctx):
    """The charm sends the old dashboard and the new one next to it."""
    relation = Relation("grafana-dashboard", interface="grafana_dashboard")
    state, _ = build_coordinator_state(extra_relations=[relation])
    # The real charm root, so the lib's scan of src/grafana_dashboards runs.
    spec = ctx.charm_spec
    ctx = Context(
        TrinoK8SCharm,
        meta=spec.meta,
        config=spec.config,
        actions=spec.actions,
        charm_root=TEMPLATE.parents[2],
    )

    out = ctx.run(ctx.on.config_changed(), state)

    dashboards = _published_dashboards(out.get_relation(relation.id))
    assert len(dashboards) == 2
    old = dashboards[OLD_UID]
    assert old["title"] == "Trino K8s"
    # The old dashboard keeps opening on All, exactly as before.
    assert _variables(old)["juju_model"]["current"]["value"] == ["$__all"]
    candidate = next(d for d in dashboards.values() if d["title"] == "Trino K8s (Candidate)")
    for name, value in (
        ("juju_model", out.model.name),
        ("juju_model_uuid", out.model.uuid),
    ):
        assert _variables(candidate)[name]["current"]["value"] == [value]


def test_charm_drops_stale_dashboard_from_stored_state(ctx):
    """A dashboard kept in stored state from an earlier render is not published."""
    stale = {
        "charm": "trino-k8s",
        "content": "x",
        "juju_topology": {},
        "inject_dropdowns": True,
        "dashboard_alt_uid": "stale",
    }
    stored = StoredState(
        owner_path="TrinoK8SCharm/GrafanaDashboardProvider[grafana-dashboard]",
        name="_stored",
        content={"dashboard_templates": {"prog:STALE123": stale}},
    )
    relation = Relation("grafana-dashboard", interface="grafana_dashboard")
    state, _ = build_coordinator_state(extra_relations=[relation])
    state = dataclasses.replace(state, stored_states={stored})

    out = ctx.run(ctx.on.update_status(), state)

    templates = json.loads(out.get_relation(relation.id).local_app_data["dashboards"])["templates"]
    assert "prog:STALE123" not in templates
    assert len(templates) == 1
