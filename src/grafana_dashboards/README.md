# Grafana dashboards

The Trino dashboard template is not in this directory. It lives in
`src/dashboard_templates/trino-monitoring.json.tmpl`. `src/dashboard.py`
renders it so that the dashboard opens on the charm's own Juju model, and
`src/charm.py` publishes the result.

The `grafana_dashboard` library sends every `.json`, `.json.tmpl` and `.tmpl`
file in this directory to Grafana unchanged, without the model default. Do not
put the Trino template back here: Grafana would get a second copy that opens
on all models.

The directory stays so that the library does not log a missing-folder warning.

## How to change the dashboard

Edit `src/dashboard_templates/trino-monitoring.json.tmpl`. Keep its
`juju_model` and `juju_model_uuid` template variables: `render_dashboard()`
raises an error when either is missing.
