"""Idempotent provisioning of the 5 PANIER ABANDON Business Intelligence dashboards in Superset 6.1.0 (Ticket B10).

Strictly uses the 4 existing read-only datasets from `Panier Abandon Gold (Read-Only)`:
  - `gold_funnel_cube`
  - `gold_session_features`
  - `gold_kpi_hourly`
  - `gold_ml_model_metrics`

Guarantees:
  - ZERO modification to Bronze, Silver, Gold Delta tables, or SQLite data.
  - ZERO raw PII or user/session hashes exposed in business charts.
  - Strict separation between observed Gold metrics and B7 ML model evaluation metrics.
  - Explicit split identification (`train` / `validation` / `test`) and zero invented time series.
  - Idempotent upsert by chart title and dashboard slug.
"""

from __future__ import annotations

import json
import sys
import uuid
from typing import Any

from superset.app import create_app


# ---------------------------------------------------------------------------
# 1. Dataset metadata enrichment (Superset metadata DB only — read-only source)
# ---------------------------------------------------------------------------

DATASET_DTTM_CONFIG: dict[str, tuple[str | None, tuple[str, ...]]] = {
    "gold_kpi_hourly": ("hour_timestamp", ("hour_timestamp", "event_date")),
    "gold_funnel_cube": ("hour_timestamp", ("hour_timestamp", "event_date")),
    "gold_session_features": (
        "t0_first_cart_time",
        ("t0_first_cart_time", "session_start_time", "t0_date"),
    ),
    "gold_ml_model_metrics": (None, ()),
}

DATASET_CERTIFIED_METRICS: dict[str, list[tuple[str, str, str, str]]] = {
    "gold_kpi_hourly": [
        ("total_views", "SUM(views_count)", "Vues (événements)", ",d"),
        ("total_carts", "SUM(cart_count)", "Ajouts au panier (événements)", ",d"),
        ("total_purchases", "SUM(purchase_count)", "Achats (événements)", ",d"),
        ("total_active_sessions", "SUM(active_sessions)", "Sessions actives uniques", ",d"),
        ("total_sessions_with_view", "SUM(sessions_with_view)", "Sessions avec vue", ",d"),
        ("total_sessions_with_cart", "SUM(sessions_with_cart)", "Sessions avec ajout panier", ",d"),
        ("total_converted_sessions", "SUM(converted_sessions)", "Sessions converties", ",d"),
        ("total_sessions_view_and_cart", "SUM(sessions_view_and_cart)", "Sessions vue -> panier", ",d"),
        ("total_sessions_cart_and_purchase", "SUM(sessions_cart_and_purchase)", "Sessions panier -> achat", ",d"),
        (
            "view_to_cart_rate_calc",
            "SUM(sessions_view_and_cart) * 1.0 / NULLIF(SUM(sessions_with_view), 0)",
            "Taux View -> Cart (sessions)",
            ".2%",
        ),
        (
            "cart_to_purchase_rate_calc",
            "SUM(sessions_cart_and_purchase) * 1.0 / NULLIF(SUM(sessions_with_cart), 0)",
            "Taux Cart -> Purchase (sessions)",
            ".2%",
        ),
        (
            "conversion_rate_calc",
            "SUM(converted_sessions) * 1.0 / NULLIF(SUM(active_sessions), 0)",
            "Taux de conversion global (sessions)",
            ".2%",
        ),
        ("total_revenue", "SUM(total_purchase_value)", "Valeur totale achats", ",.2f"),
        ("avg_view_price", "AVG(average_view_price)", "Prix moyen consulté", ",.2f"),
        ("total_unique_products", "SUM(unique_products_viewed)", "Produits uniques consultés", ",d"),
    ],
    "gold_funnel_cube": [
        ("cube_views", "SUM(views_count)", "Vues (événements)", ",d"),
        ("cube_carts", "SUM(cart_count)", "Ajouts panier (événements)", ",d"),
        ("cube_purchases", "SUM(purchase_count)", "Achats (événements)", ",d"),
        ("cube_sessions_with_view", "SUM(sessions_with_view)", "Sessions avec vue (par segment)", ",d"),
        ("cube_sessions_with_cart", "SUM(sessions_with_cart)", "Sessions avec panier (par segment)", ",d"),
        ("cube_sessions_cart_and_purchase", "SUM(sessions_cart_and_purchase)", "Sessions panier -> achat", ",d"),
        ("cube_sessions_with_purchase", "SUM(sessions_with_purchase)", "Sessions avec achat (par segment)", ",d"),
        (
            "cube_view_to_cart_rate",
            "SUM(sessions_view_and_cart) * 1.0 / NULLIF(SUM(sessions_with_view), 0)",
            "Taux View -> Cart",
            ".2%",
        ),
        (
            "cube_cart_to_purchase_rate",
            "SUM(sessions_cart_and_purchase) * 1.0 / NULLIF(SUM(sessions_with_cart), 0)",
            "Taux Cart -> Purchase",
            ".2%",
        ),
        (
            "cube_conversion_rate",
            "SUM(sessions_with_purchase) * 1.0 / NULLIF(SUM(active_sessions), 0)",
            "Taux conversion segment",
            ".2%",
        ),
    ],
    "gold_session_features": [
        ("ml_sessions_count", "COUNT(*)", "Sessions ML Gold", ",d"),
        ("avg_view_count", "AVG(view_count)", "Vues moy. avant t0", ".2f"),
        ("avg_unique_products_viewed", "AVG(unique_products_viewed)", "Produits uniques moy. avant t0", ".2f"),
        ("avg_session_duration_sec", "AVG(session_duration)", "Durée moy. avant t0 (s)", ".1f"),
        ("avg_view_price", "AVG(average_view_price)", "Prix moyen consulté", ",.2f"),
        ("avg_cart_value", "AVG(total_cart_value)", "Valeur moy. panier à t0", ",.2f"),
        ("observed_conversion_2h_rate", "AVG(target_purchased * 1.0)", "Taux achat observé (H=2h)", ".2%"),
    ],
    "gold_ml_model_metrics": [
        ("metric_roc_auc", "MAX(roc_auc)", "ROC-AUC", ".4f"),
        ("metric_pr_auc", "MAX(pr_auc)", "PR-AUC", ".4f"),
        ("metric_accuracy", "MAX(accuracy)", "Accuracy", ".4f"),
        ("metric_precision", "MAX(precision)", "Precision", ".4f"),
        ("metric_recall", "MAX(recall)", "Recall", ".4f"),
        ("metric_f1_score", "MAX(f1_score)", "F1-Score", ".4f"),
        ("metric_rows_evaluated", "MAX(rows_evaluated)", "Sessions évaluées", ",d"),
        ("metric_tp", "MAX(tp)", "TP", ",d"),
        ("metric_fp", "MAX(fp)", "FP", ",d"),
        ("metric_tn", "MAX(tn)", "TN", ",d"),
        ("metric_fn", "MAX(fn)", "FN", ",d"),
    ],
}


# ---------------------------------------------------------------------------
# 2. Chart payload builders (Superset 6.1.0 native params + query_context)
# ---------------------------------------------------------------------------

def _make_big_number(
    dataset_id: int,
    metric_name: str,
    subheader: str,
    y_format: str = ",d",
    adhoc_filters: list[dict[str, Any]] | None = None,
) -> tuple[str, dict[str, Any], dict[str, Any]]:
    filters_q: list[dict[str, Any]] = []
    for f in adhoc_filters or []:
        filters_q.append({"col": f["subject"], "op": f["operator"], "val": f["comparator"]})

    params = {
        "datasource": f"{dataset_id}__table",
        "viz_type": "big_number_total",
        "metric": metric_name,
        "adhoc_filters": adhoc_filters or [],
        "header_font_size": 0.4,
        "subheader": subheader,
        "subheader_font_size": 0.15,
        "y_axis_format": y_format,
        "time_format": "smart_date",
        "extra_form_data": {},
    }
    query_context = {
        "datasource": {"id": dataset_id, "type": "table"},
        "force": False,
        "queries": [
            {
                "filters": filters_q,
                "columns": [],
                "metrics": [metric_name],
                "orderby": [],
                "row_limit": 1000,
                "post_processing": [],
            }
        ],
        "form_data": params,
        "result_format": "json",
        "result_type": "full",
    }
    return "big_number_total", params, query_context


def _make_table(
    dataset_id: int,
    query_mode: str,
    columns: list[str],
    metrics: list[str] | None = None,
    orderby: list[list[Any]] | None = None,
    row_limit: int = 100,
    adhoc_filters: list[dict[str, Any]] | None = None,
) -> tuple[str, dict[str, Any], dict[str, Any]]:
    filters_q = [
        {"col": f["subject"], "op": f["operator"], "val": f["comparator"]}
        for f in (adhoc_filters or [])
    ]
    params: dict[str, Any] = {
        "datasource": f"{dataset_id}__table",
        "viz_type": "table",
        "query_mode": query_mode,
        "adhoc_filters": adhoc_filters or [],
        "row_limit": row_limit,
        "include_search": True,
        "show_cell_bars": True,
        "color_pn": True,
        "table_timestamp_format": "smart_date",
        "extra_form_data": {},
    }
    if query_mode == "raw":
        params["all_columns"] = columns
        params["order_by_cols"] = []
        q_obj: dict[str, Any] = {
            "filters": filters_q,
            "columns": columns,
            "metrics": [],
            "orderby": orderby or [],
            "row_limit": row_limit,
            "post_processing": [],
        }
    else:
        params["groupby"] = columns
        params["metrics"] = metrics or []
        params["percent_metrics"] = []
        q_obj = {
            "filters": filters_q,
            "columns": columns,
            "metrics": metrics or [],
            "orderby": orderby or ([[metrics[0], False]] if metrics else []),
            "row_limit": row_limit,
            "post_processing": [],
        }

    query_context = {
        "datasource": {"id": dataset_id, "type": "table"},
        "force": False,
        "queries": [q_obj],
        "form_data": params,
        "result_format": "json",
        "result_type": "full",
    }
    return "table", params, query_context


def _make_bar(
    dataset_id: int,
    x_axis: str,
    metrics: list[str],
    groupby: list[str] | None = None,
    row_limit: int = 15,
    y_format: str = "SMART_NUMBER",
    x_axis_title: str = "",
    y_axis_title: str = "",
    adhoc_filters: list[dict[str, Any]] | None = None,
    orderby_metric: str | None = None,
) -> tuple[str, dict[str, Any], dict[str, Any]]:
    gb = groupby or []
    filters_q = [
        {"col": f["subject"], "op": f["operator"], "val": f["comparator"]}
        for f in (adhoc_filters or [])
    ]
    sort_m = orderby_metric or metrics[0]
    params: dict[str, Any] = {
        "datasource": f"{dataset_id}__table",
        "viz_type": "echarts_timeseries_bar",
        "x_axis": x_axis,
        "metrics": metrics,
        "groupby": gb,
        "adhoc_filters": adhoc_filters or [],
        "row_limit": row_limit,
        "order_desc": True,
        "show_legend": True,
        "show_value": True,
        "stack": None,
        "orientation": "vertical",
        "y_axis_format": y_format,
        "x_axis_title": x_axis_title,
        "y_axis_title": y_axis_title,
        "rich_tooltip": True,
        "extra_form_data": {},
    }
    q_cols = [x_axis] + [c for c in gb if c != x_axis]
    query_context = {
        "datasource": {"id": dataset_id, "type": "table"},
        "force": False,
        "queries": [
            {
                "filters": filters_q,
                "columns": q_cols,
                "metrics": metrics,
                "orderby": [[sort_m, False]],
                "row_limit": row_limit,
                "post_processing": [],
            }
        ],
        "form_data": params,
        "result_format": "json",
        "result_type": "full",
    }
    return "echarts_timeseries_bar", params, query_context


def _adhoc_eq(column: str, value: str) -> dict[str, Any]:
    return {
        "clause": "WHERE",
        "expressionType": "SIMPLE",
        "filterOptionName": f"filter_{column}_{value}",
        "operator": "==",
        "subject": column,
        "comparator": value,
    }


# ---------------------------------------------------------------------------
# 3. Dashboard layout & native filter builders
# ---------------------------------------------------------------------------

def _build_position_json(
    title: str,
    banner_markdown: str,
    rows_layout: list[list[tuple[Any, int, int]]],
) -> dict[str, Any]:
    """Build valid Superset Grid layout JSON (12-column grid)."""
    pos: dict[str, Any] = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": title}},
    }

    # Row 0: explanatory Markdown banner
    banner_row_id = "ROW-BANNER"
    banner_md_id = "MARKDOWN-BANNER"
    pos["GRID_ID"]["children"].append(banner_row_id)
    pos[banner_row_id] = {
        "type": "ROW",
        "id": banner_row_id,
        "children": [banner_md_id],
        "parents": ["ROOT_ID", "GRID_ID"],
        "meta": {"background": "BACKGROUND_TRANSPARENT"},
    }
    pos[banner_md_id] = {
        "type": "MARKDOWN",
        "id": banner_md_id,
        "children": [],
        "parents": ["ROOT_ID", "GRID_ID", banner_row_id],
        "meta": {"width": 12, "height": 18, "code": banner_markdown},
    }

    for r_idx, row_items in enumerate(rows_layout, start=1):
        row_id = f"ROW-{r_idx}"
        pos["GRID_ID"]["children"].append(row_id)
        chart_ids: list[str] = []
        for slc, width, height in row_items:
            cid = f"CHART-{slc.id}"
            chart_ids.append(cid)
            pos[cid] = {
                "type": "CHART",
                "id": cid,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {
                    "chartId": int(slc.id),
                    "sliceName": slc.slice_name,
                    "width": width,
                    "height": height,
                    "uuid": str(slc.uuid),
                },
            }
        pos[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": chart_ids,
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }

    return pos


def _make_native_filter(
    filter_id: str,
    name: str,
    dataset_id: int,
    column_name: str,
    description: str = "",
) -> dict[str, Any]:
    return {
        "id": filter_id,
        "name": name,
        "description": description,
        "filterType": "filter_select",
        "targets": [{"datasetId": dataset_id, "column": {"name": column_name}}],
        "defaultDataMask": {
            "extraFormData": {},
            "filterState": {},
            "ownState": {},
        },
        "controlValues": {
            "enableEmptyFilter": False,
            "defaultToFirstItem": False,
            "multiSelect": True,
            "searchAllOptions": False,
            "inverseSelection": False,
        },
        "cascadeParentIds": [],
        "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
        "type": "NATIVE_FILTER",
    }


# ---------------------------------------------------------------------------
# 4. Main idempotent provisioning logic
# ---------------------------------------------------------------------------

def provision_all() -> dict[str, Any]:
    app = create_app()
    with app.app_context():
        from superset import db, security_manager
        from superset.connectors.sqla.models import SqlaTable, SqlMetric
        from superset.models.dashboard import Dashboard
        from superset.models.slice import Slice

        admin = security_manager.find_user(username="admin")
        owners = [admin] if admin else []

        # Step A: Load existing 4 datasets and enrich metadata (is_dttm + certified metrics)
        ds_map: dict[str, SqlaTable] = {}
        for tbl_name in (
            "gold_funnel_cube",
            "gold_session_features",
            "gold_kpi_hourly",
            "gold_ml_model_metrics",
        ):
            ds = db.session.query(SqlaTable).filter_by(table_name=tbl_name).first()
            if ds is None:
                raise RuntimeError(f"Required dataset '{tbl_name}' not found in Superset.")
            ds_map[tbl_name] = ds

            main_dttm, dttm_cols = DATASET_DTTM_CONFIG[tbl_name]
            ds.main_dttm_col = main_dttm
            for col in ds.columns:
                col.is_dttm = col.column_name in dttm_cols
                col.filterable = True
                col.groupby = True

            existing_metrics = {m.metric_name: m for m in ds.metrics}
            for m_name, expr, verbose, d3fmt in DATASET_CERTIFIED_METRICS[tbl_name]:
                if m_name in existing_metrics:
                    m_obj = existing_metrics[m_name]
                    m_obj.expression = expr
                    m_obj.verbose_name = verbose
                    m_obj.d3format = d3fmt
                else:
                    ds.metrics.append(
                        SqlMetric(
                            metric_name=m_name,
                            expression=expr,
                            verbose_name=verbose,
                            metric_type="aggregation",
                            d3format=d3fmt,
                        )
                    )
            db.session.add(ds)
        db.session.commit()

        id_cube = int(ds_map["gold_funnel_cube"].id)
        id_sess = int(ds_map["gold_session_features"].id)
        id_kpi = int(ds_map["gold_kpi_hourly"].id)
        id_ml = int(ds_map["gold_ml_model_metrics"].id)

        def upsert_chart(
            slice_name: str,
            dataset_name: str,
            viz_type: str,
            params: dict[str, Any],
            query_context: dict[str, Any],
            description: str = "",
        ) -> Slice:
            ds = ds_map[dataset_name]
            slc = db.session.query(Slice).filter_by(slice_name=slice_name).first()
            if slc is None:
                slc = Slice(slice_name=slice_name, uuid=uuid.uuid4())
            slc.viz_type = viz_type
            slc.datasource_id = int(ds.id)
            slc.datasource_type = "table"
            slc.datasource_name = ds.table_name
            slc.description = description
            slc.params = json.dumps(params)
            slc.query_context = json.dumps(query_context)
            slc.owners = owners
            db.session.add(slc)
            db.session.commit()
            return slc

        def upsert_dashboard(
            slug: str,
            title: str,
            banner_md: str,
            rows_layout: list[list[tuple[Slice, int, int]]],
            native_filters: list[dict[str, Any]],
        ) -> Dashboard:
            dash = db.session.query(Dashboard).filter_by(slug=slug).first()
            if dash is None:
                dash = Dashboard(slug=slug, dashboard_title=title, uuid=uuid.uuid4())
            dash.dashboard_title = title
            dash.published = True
            dash.owners = owners
            all_slices = [slc for row in rows_layout for slc, _, _ in row]
            dash.slices = all_slices
            dash.position_json = json.dumps(_build_position_json(title, banner_md, rows_layout))
            dash.json_metadata = json.dumps(
                {
                    "color_scheme": "supersetColors",
                    "refresh_frequency": 0,
                    "timed_refresh_immune_slices": [],
                    "expanded_slices": {},
                    "label_colors": {},
                    "shared_label_colors": {},
                    "native_filter_configuration": native_filters,
                    "cross_filters_enabled": True,
                }
            )
            db.session.add(dash)
            db.session.commit()
            return dash

        # -------------------------------------------------------------------
        # PHASE 2 — Dashboard 1: Overview
        # -------------------------------------------------------------------
        c_ov_views = upsert_chart(
            "Overview — Nombre de vues",
            "gold_kpi_hourly",
            *_make_big_number(id_kpi, "total_views", "Événements view observés (Gold)", ",d"),
            description="Nombre total d'événements view issus de gold_kpi_hourly.",
        )
        c_ov_carts = upsert_chart(
            "Overview — Ajouts au panier",
            "gold_kpi_hourly",
            *_make_big_number(id_kpi, "total_carts", "Événements cart observés (Gold)", ",d"),
            description="Nombre total d'ajouts au panier issus de gold_kpi_hourly.",
        )
        c_ov_purchases = upsert_chart(
            "Overview — Nombre d'achats (événements)",
            "gold_kpi_hourly",
            *_make_big_number(id_kpi, "total_purchases", "Événements purchase observés (Gold)", ",d"),
            description="Nombre total d'événements purchase (distinct de sessions converties).",
        )
        c_ov_sessions = upsert_chart(
            "Overview — Sessions actives uniques",
            "gold_kpi_hourly",
            *_make_big_number(id_kpi, "total_active_sessions", "Sessions distinctes (gold_kpi_hourly)", ",d"),
            description="Nombre exact de sessions actives uniques (évite le double comptage du cube).",
        )
        c_ov_converted = upsert_chart(
            "Overview — Sessions converties",
            "gold_kpi_hourly",
            *_make_big_number(id_kpi, "total_converted_sessions", "Sessions avec au moins 1 achat", ",d"),
            description="Nombre de sessions distinctes ayant abouti à un achat.",
        )
        c_ov_conv_rate = upsert_chart(
            "Overview — Taux de conversion global",
            "gold_kpi_hourly",
            *_make_big_number(
                id_kpi,
                "conversion_rate_calc",
                "Sessions converties / Sessions actives",
                ".2%",
            ),
            description="Taux de conversion global recalculé sans biais d'agrégation.",
        )
        c_ov_summary_tbl = upsert_chart(
            "Overview — Synthèse KPIs Horaires & Valeur (gold_kpi_hourly)",
            "gold_kpi_hourly",
            *_make_table(
                id_kpi,
                "aggregate",
                columns=["event_date", "hour_timestamp"],
                metrics=[
                    "total_views",
                    "total_carts",
                    "total_purchases",
                    "total_active_sessions",
                    "total_converted_sessions",
                    "view_to_cart_rate_calc",
                    "cart_to_purchase_rate_calc",
                    "conversion_rate_calc",
                    "total_revenue",
                    "avg_view_price",
                    "total_unique_products",
                ],
                orderby=[["hour_timestamp", True]],
            ),
            description="Tableau de synthèse des KPIs horaires Gold (lecture seule).",
        )
        c_ov_top_cat = upsert_chart(
            "Overview — Top 10 Catégories par Vues (gold_funnel_cube)",
            "gold_funnel_cube",
            *_make_bar(
                id_cube,
                x_axis="category_code",
                metrics=["cube_views", "cube_carts", "cube_purchases"],
                row_limit=10,
                x_axis_title="Catégorie produit",
                y_axis_title="Nombre d'événements",
            ),
            description="Top 10 catégories produits par volume de vues, paniers et achats.",
        )

        d_overview = upsert_dashboard(
            slug="panier-abandon-overview",
            title="Panier Abandon — 1. Overview (KPIs Globaux)",
            banner_md=(
                "### Synthèse E-Commerce — Couche Gold (Lecture seule)\n"
                "- **Source de vérité :** Delta Lake `/opt/lakehouse/gold` exposée via SQLite `:ro` (`gold_kpi_hourly` & `gold_funnel_cube`).\n"
                "- **Périmètre local actuel :** fenêtre `2019-10-01 00:00:00 UTC` (`8 min 23 s`, `1` tranche horaire, `215` sessions uniques).\n"
                "- **Règle d'additivité :** les KPIs globaux de sessions proviennent exclusivement de `gold_kpi_hourly` ; la ventilation par catégorie provient de `gold_funnel_cube`."
            ),
            rows_layout=[
                [(c_ov_views, 4, 24), (c_ov_carts, 4, 24), (c_ov_purchases, 4, 24)],
                [(c_ov_sessions, 4, 24), (c_ov_converted, 4, 24), (c_ov_conv_rate, 4, 24)],
                [(c_ov_top_cat, 12, 42)],
                [(c_ov_summary_tbl, 12, 30)],
            ],
            native_filters=[
                _make_native_filter("FLT-OV-DATE", "Date (Gold)", id_kpi, "event_date"),
                _make_native_filter("FLT-OV-CAT", "Catégorie produit", id_cube, "category_code"),
                _make_native_filter("FLT-OV-BRAND", "Marque", id_cube, "brand"),
            ],
        )

        # -------------------------------------------------------------------
        # PHASE 3 — Dashboard 2: Funnel E-Commerce
        # -------------------------------------------------------------------
        c_fn_v2c = upsert_chart(
            "Funnel — Taux View → Cart (Sessions)",
            "gold_kpi_hourly",
            *_make_big_number(
                id_kpi,
                "view_to_cart_rate_calc",
                "Sessions vue & panier / Sessions avec vue",
                ".2%",
            ),
        )
        c_fn_c2p = upsert_chart(
            "Funnel — Taux Cart → Purchase (Sessions)",
            "gold_kpi_hourly",
            *_make_big_number(
                id_kpi,
                "cart_to_purchase_rate_calc",
                "Sessions panier & achat / Sessions avec panier",
                ".2%",
            ),
        )
        c_fn_conv = upsert_chart(
            "Funnel — Taux de Conversion Global (Sessions)",
            "gold_kpi_hourly",
            *_make_big_number(
                id_kpi,
                "conversion_rate_calc",
                "Sessions converties / Sessions actives uniques",
                ".2%",
            ),
        )
        c_fn_events_vs_sessions = upsert_chart(
            "Funnel — Événements vs Sessions par Étape (Distinction Stricte)",
            "gold_kpi_hourly",
            *_make_table(
                id_kpi,
                "aggregate",
                columns=["event_date", "hour_timestamp"],
                metrics=[
                    "total_views",
                    "total_carts",
                    "total_purchases",
                    "total_sessions_with_view",
                    "total_sessions_with_cart",
                    "total_sessions_cart_and_purchase",
                    "total_converted_sessions",
                    "view_to_cart_rate_calc",
                    "cart_to_purchase_rate_calc",
                    "conversion_rate_calc",
                ],
                orderby=[["hour_timestamp", True]],
            ),
            description="Sépare explicitement les comptages d'événements (views/carts/purchases) des comptages de sessions distinctes.",
        )
        c_fn_by_cat = upsert_chart(
            "Funnel — Volumes Vues / Paniers / Achats par Catégorie (Top 15)",
            "gold_funnel_cube",
            *_make_bar(
                id_cube,
                x_axis="category_code",
                metrics=["cube_views", "cube_carts", "cube_purchases"],
                row_limit=15,
                x_axis_title="Catégorie produit",
                y_axis_title="Événements",
            ),
        )
        c_fn_by_brand = upsert_chart(
            "Funnel — Volumes Vues / Paniers / Achats par Marque (Top 15)",
            "gold_funnel_cube",
            *_make_bar(
                id_cube,
                x_axis="brand",
                metrics=["cube_views", "cube_carts", "cube_purchases"],
                row_limit=15,
                x_axis_title="Marque",
                y_axis_title="Événements",
            ),
        )
        c_fn_detail_tbl = upsert_chart(
            "Funnel — Détail par Catégorie × Marque (gold_funnel_cube)",
            "gold_funnel_cube",
            *_make_table(
                id_cube,
                "aggregate",
                columns=["category_code", "brand"],
                metrics=[
                    "cube_views",
                    "cube_carts",
                    "cube_purchases",
                    "cube_sessions_with_cart",
                    "cube_sessions_cart_and_purchase",
                    "cube_sessions_with_purchase",
                    "cube_view_to_cart_rate",
                    "cube_cart_to_purchase_rate",
                    "cube_conversion_rate",
                ],
                orderby=[["cube_views", False]],
                row_limit=150,
            ),
            description="Détail complet des 147 combinaisons catégorie × marque (taux NULL lorsque dénominateur = 0).",
        )

        d_funnel = upsert_dashboard(
            slug="panier-abandon-funnel",
            title="Panier Abandon — 2. Funnel E-Commerce",
            banner_md=(
                "### Funnel de Conversion : Vues → Ajouts au panier → Achats\n"
                "- **Distinction critique :** ne jamais confondre **`purchase_count`** (`5` événements d'achat), **`converted_sessions`** (`5` sessions ayant acheté, dont `4` achats directs sans `cart` dans cette fenêtre de `8 min 23 s`) et **`sessions_cart_and_purchase`** (`1` session ayant fait `cart` puis `purchase`, soit `1 / 3 = 33,33 %`).\n"
                "- Les taux à dénominateur nul dans `gold_funnel_cube` restent `NULL` (non remplacés par `0 %`)."
            ),
            rows_layout=[
                [(c_fn_v2c, 4, 24), (c_fn_c2p, 4, 24), (c_fn_conv, 4, 24)],
                [(c_fn_events_vs_sessions, 12, 28)],
                [(c_fn_by_cat, 6, 44), (c_fn_by_brand, 6, 44)],
                [(c_fn_detail_tbl, 12, 46)],
            ],
            native_filters=[
                _make_native_filter("FLT-FN-DATE", "Date (event_date)", id_cube, "event_date"),
                _make_native_filter("FLT-FN-CAT", "Catégorie produit", id_cube, "category_code"),
                _make_native_filter("FLT-FN-BRAND", "Marque", id_cube, "brand"),
            ],
        )

        # -------------------------------------------------------------------
        # PHASE 4 — Dashboard 3: Analyse Temporelle
        # -------------------------------------------------------------------
        c_tmp_views = upsert_chart(
            "Temporel — Vues par Période Horaire",
            "gold_kpi_hourly",
            *_make_bar(
                id_kpi,
                x_axis="hour_timestamp",
                metrics=["total_views"],
                row_limit=100,
                x_axis_title="Période horaire (UTC)",
                y_axis_title="Nombre de vues",
            ),
        )
        c_tmp_cart_purch = upsert_chart(
            "Temporel — Ajouts Panier, Achats & Sessions Converties par Heure",
            "gold_kpi_hourly",
            *_make_bar(
                id_kpi,
                x_axis="hour_timestamp",
                metrics=[
                    "total_carts",
                    "total_purchases",
                    "total_converted_sessions",
                    "total_sessions_cart_and_purchase",
                ],
                row_limit=100,
                x_axis_title="Période horaire (UTC)",
                y_axis_title="Volumes",
            ),
        )
        c_tmp_rates = upsert_chart(
            "Temporel — Taux de Passage & Conversion par Heure",
            "gold_kpi_hourly",
            *_make_bar(
                id_kpi,
                x_axis="hour_timestamp",
                metrics=[
                    "view_to_cart_rate_calc",
                    "cart_to_purchase_rate_calc",
                    "conversion_rate_calc",
                ],
                row_limit=100,
                y_format=".2%",
                x_axis_title="Période horaire (UTC)",
                y_axis_title="Taux (%)",
            ),
        )
        c_tmp_tbl = upsert_chart(
            "Temporel — Détail Horaire Complet (gold_kpi_hourly)",
            "gold_kpi_hourly",
            *_make_table(
                id_kpi,
                "raw",
                columns=[
                    "event_date",
                    "hour_timestamp",
                    "views_count",
                    "cart_count",
                    "purchase_count",
                    "active_sessions",
                    "sessions_with_cart",
                    "converted_sessions",
                    "sessions_cart_and_purchase",
                    "view_to_cart_rate",
                    "cart_to_purchase_rate",
                    "conversion_rate",
                    "total_purchase_value",
                ],
                orderby=[["hour_timestamp", True]],
                row_limit=200,
            ),
        )

        d_temporal = upsert_dashboard(
            slug="panier-abandon-temporal",
            title="Panier Abandon — 3. Analyse Temporelle",
            banner_md=(
                "### Suivi Temporel Horaire (`gold_kpi_hourly`)\n"
                "- **Avertissement périmètre :** l'échantillon Gold local ne contient actuellement qu'**une seule période horaire (`2019-10-01 00:00:00 UTC`, `8 min 23 s`)**.\n"
                "- Aucune série synthétique ni interpolation n'a été ajoutée : dès que de nouvelles tranches horaires seront ingérées dans Delta Gold puis exportées (`streaming.lakehouse.gold export-bi`), l'évolution multi-horaire apparaîtra automatiquement."
            ),
            rows_layout=[
                [(c_tmp_views, 6, 40), (c_tmp_cart_purch, 6, 40)],
                [(c_tmp_rates, 12, 38)],
                [(c_tmp_tbl, 12, 30)],
            ],
            native_filters=[
                _make_native_filter("FLT-TMP-DATE", "Date (event_date)", id_kpi, "event_date"),
                _make_native_filter("FLT-TMP-HOUR", "Période horaire", id_kpi, "hour_timestamp"),
            ],
        )

        # -------------------------------------------------------------------
        # PHASE 5 — Dashboard 4: Sessions & Variables Causales ML
        # -------------------------------------------------------------------
        c_ss_cnt = upsert_chart(
            "Sessions — Sessions ML Observables (Gold)",
            "gold_session_features",
            *_make_big_number(id_sess, "ml_sessions_count", "Sessions causales (t0 + H=7200s)", ",d"),
        )
        c_ss_views = upsert_chart(
            "Sessions — Vues Moyennes Avant t0",
            "gold_session_features",
            *_make_big_number(id_sess, "avg_view_count", "Feature causale view_count", ".2f"),
        )
        c_ss_dur = upsert_chart(
            "Sessions — Durée Moyenne Avant t0 (sec)",
            "gold_session_features",
            *_make_big_number(id_sess, "avg_session_duration_sec", "Feature causale session_duration", ".1f"),
        )
        c_ss_cart_val = upsert_chart(
            "Sessions — Valeur Moyenne du Panier à t0",
            "gold_session_features",
            *_make_big_number(id_sess, "avg_cart_value", "Feature causale total_cart_value", ",.2f"),
        )
        c_ss_features_tbl = upsert_chart(
            "Sessions — 9 Variables Causales A3 & Cible (Sans PII ni Hash)",
            "gold_session_features",
            *_make_table(
                id_sess,
                "raw",
                columns=[
                    "t0_date",
                    "temporal_split",
                    "view_count",
                    "unique_products_viewed",
                    "session_duration",
                    "average_view_price",
                    "total_cart_value",
                    "session_start_hour",
                    "session_day_of_week",
                    "has_pre_cart_view",
                    "has_zero_price_cart",
                    "target_purchased",
                    "horizon_seconds",
                ],
                orderby=[["t0_date", True]],
                row_limit=100,
            ),
            description="Expose exclusivement les 9 features causales A3 et métadonnées temporelles (aucun identifiant brut ni hash).",
        )

        d_sessions = upsert_dashboard(
            slug="panier-abandon-sessions",
            title="Panier Abandon — 4. Sessions & Variables Causales ML",
            banner_md=(
                "### Caractéristiques des Sessions & 9 Features Causales A3 (`gold_session_features`)\n"
                "- **Protection RGPD :** aucun identifiant brut (`user_id`, `user_session`) n'existe dans Gold ; les colonnes pseudonymisées HMAC-SHA256 sont volontairement exclues des visualisations métier.\n"
                "- **Périmètre local :** `1` seule session avec ajout au panier observable sur `H = 7200 s` est présente dans l'échantillon Gold local (`2019-10-01`, split `train`, `target_purchased = 1`). Pour les performances ML évaluées sur `562 366` sessions A2/A3, consulter le Dashboard 5."
            ),
            rows_layout=[
                [(c_ss_cnt, 3, 24), (c_ss_views, 3, 24), (c_ss_dur, 3, 24), (c_ss_cart_val, 3, 24)],
                [(c_ss_features_tbl, 12, 34)],
            ],
            native_filters=[
                _make_native_filter("FLT-SS-DATE", "Date t0 (t0_date)", id_sess, "t0_date"),
                _make_native_filter("FLT-SS-SPLIT", "Split temporel", id_sess, "temporal_split"),
            ],
        )

        # -------------------------------------------------------------------
        # PHASE 6 — Dashboard 5: Machine Learning (Modèles B7)
        # -------------------------------------------------------------------
        test_filter = [_adhoc_eq("split_name", "test")]
        c_ml_roc = upsert_chart(
            "ML (Test — GBTClassifier) — ROC-AUC",
            "gold_ml_model_metrics",
            *_make_big_number(
                id_ml,
                "metric_roc_auc",
                "Split TEST (76 018 sessions) — modèle retenu",
                ".4f",
                adhoc_filters=test_filter,
            ),
        )
        c_ml_pr = upsert_chart(
            "ML (Test — GBTClassifier) — PR-AUC",
            "gold_ml_model_metrics",
            *_make_big_number(
                id_ml,
                "metric_pr_auc",
                "Split TEST (76 018 sessions) — modèle retenu",
                ".4f",
                adhoc_filters=test_filter,
            ),
        )
        c_ml_f1 = upsert_chart(
            "ML (Test — GBTClassifier) — F1-Score",
            "gold_ml_model_metrics",
            *_make_big_number(
                id_ml,
                "metric_f1_score",
                "Split TEST (seuil=0.5, H=7200s)",
                ".4f",
                adhoc_filters=test_filter,
            ),
        )
        c_ml_acc = upsert_chart(
            "ML (Test — GBTClassifier) — Accuracy",
            "gold_ml_model_metrics",
            *_make_big_number(
                id_ml,
                "metric_accuracy",
                "Split TEST (Precision=0.6225 | Recall=0.5022)",
                ".4f",
                adhoc_filters=test_filter,
            ),
        )
        c_ml_bar_auc = upsert_chart(
            "ML — Comparaison ROC-AUC par Modèle et Split (Train / Val / Test)",
            "gold_ml_model_metrics",
            *_make_bar(
                id_ml,
                x_axis="model_family",
                metrics=["metric_roc_auc"],
                groupby=["split_name"],
                row_limit=20,
                y_format=".4f",
                x_axis_title="Modèle Spark MLlib (B7)",
                y_axis_title="ROC-AUC",
            ),
        )
        c_ml_bar_pr = upsert_chart(
            "ML — Comparaison PR-AUC par Modèle et Split (Train / Val / Test)",
            "gold_ml_model_metrics",
            *_make_bar(
                id_ml,
                x_axis="model_family",
                metrics=["metric_pr_auc"],
                groupby=["split_name"],
                row_limit=20,
                y_format=".4f",
                x_axis_title="Modèle Spark MLlib (B7)",
                y_axis_title="PR-AUC",
            ),
        )
        c_ml_bar_cls = upsert_chart(
            "ML — Accuracy, Precision, Recall & F1 sur Validation & Test",
            "gold_ml_model_metrics",
            *_make_bar(
                id_ml,
                x_axis="model_family",
                metrics=["metric_accuracy", "metric_precision", "metric_recall", "metric_f1_score"],
                groupby=["split_name"],
                row_limit=20,
                y_format=".4f",
                x_axis_title="Modèle × Split",
                y_axis_title="Score",
            ),
        )
        c_ml_full_tbl = upsert_chart(
            "ML — Tableau Complet des Métriques & Matrices de Confusion par Split",
            "gold_ml_model_metrics",
            *_make_table(
                id_ml,
                "raw",
                columns=[
                    "model_family",
                    "split_name",
                    "is_selected",
                    "rows_evaluated",
                    "roc_auc",
                    "pr_auc",
                    "accuracy",
                    "precision",
                    "recall",
                    "f1_score",
                    "tp",
                    "fp",
                    "tn",
                    "fn",
                    "classification_threshold",
                    "horizon_seconds",
                ],
                orderby=[["split_name", True], ["roc_auc", False]],
                row_limit=50,
            ),
            description="Sépare explicitement les splits train, validation et test (aucune métrique test inventée pour LR/RF).",
        )

        d_ml = upsert_dashboard(
            slug="panier-abandon-ml",
            title="Panier Abandon — 5. Machine Learning (Modèles B7)",
            banner_md=(
                "### Évaluation des Modèles Apache Spark MLlib — Ticket B7 (`gold_ml_model_metrics`)\n"
                "- **Séparation stricte :** ce dashboard n'exploite que `gold_ml_model_metrics` (résultats officiels B7 sur `562 366` sessions A2/A3 : `train = 372 129`, `validation = 114 219`, `test = 76 018`), jamais mélangé aux observations Gold locales.\n"
                "- **Règle d'évaluation :** les 3 modèles sont comparés sur **Validation** ; seul le modèle retenu **`GBTClassifier`** (`models:/panier_abandon_gbt/1`, seuil `0.5`, horizon `7200 s`) possède des métriques **Test** (aucune métrique Test inventée pour LR et RF)."
            ),
            rows_layout=[
                [(c_ml_roc, 3, 24), (c_ml_pr, 3, 24), (c_ml_f1, 3, 24), (c_ml_acc, 3, 24)],
                [(c_ml_bar_auc, 6, 42), (c_ml_bar_pr, 6, 42)],
                [(c_ml_bar_cls, 12, 42)],
                [(c_ml_full_tbl, 12, 42)],
            ],
            native_filters=[
                _make_native_filter("FLT-ML-SPLIT", "Split ML (train / validation / test)", id_ml, "split_name"),
                _make_native_filter("FLT-ML-MODEL", "Modèle MLlib", id_ml, "model_family"),
            ],
        )

        dashboards = [d_overview, d_funnel, d_temporal, d_sessions, d_ml]
        return {
            "status": "OK",
            "dashboards_count": len(dashboards),
            "total_charts_count": sum(len(d.slices) for d in dashboards),
            "dashboards": [
                {
                    "id": int(d.id),
                    "slug": d.slug,
                    "title": d.dashboard_title,
                    "url": f"http://localhost:8088/superset/dashboard/{d.slug}/",
                    "published": bool(d.published),
                    "charts_count": len(d.slices),
                    "charts": [
                        {
                            "id": int(s.id),
                            "name": s.slice_name,
                            "viz_type": s.viz_type,
                            "dataset": s.datasource_name,
                        }
                        for s in d.slices
                    ],
                }
                for d in dashboards
            ],
        }


if __name__ == "__main__":
    print(json.dumps(provision_all(), indent=2, ensure_ascii=False))
    sys.exit(0)
