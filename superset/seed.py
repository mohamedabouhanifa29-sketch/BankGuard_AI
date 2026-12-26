import json
import os

from superset.app import create_app

app = create_app()
with app.app_context():
    from superset import db
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.core import Database
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    session = db.session

    def get(cls, **keys):
        obj = session.query(cls).filter_by(**keys).first()
        if obj is None:
            obj = cls(**keys)
            session.add(obj)
        return obj

    warehouse = get(Database, database_name="BankGuard")
    warehouse.set_sqlalchemy_uri(
        "postgresql+psycopg2://analyst:"
        + os.environ["BI_PASSWORD"]
        + "@db:5432/postgres"
    )
    session.flush()
    pages = [
        (
            "Synthèse",
            [
                ("Activité horaire", "gold_hourly_statistics"),
                ("Volume et alertes par jour", "gold_daily_statistics"),
                ("Répartition des risques", "gold_cube"),
            ],
        ),
        (
            "Fraudes",
            [
                ("Alertes à examiner", "alerts"),
                ("Risque par type", "gold_cube"),
                ("Scores individuels", "fact_transactions"),
            ],
        ),
        (
            "Transactions",
            [
                ("Montants par type", "gold_transaction_types"),
                ("Activité des comptes", "gold_account_risk"),
                ("Évolution par type", "gold_rollup"),
            ],
        ),
        (
            "Apprentissage",
            [
                ("Comparaison et matrices de confusion", "models"),
                ("Version en service", "fact_transactions"),
            ],
        ),
        (
            "Qualité",
            [
                ("Contrôles par couche", "gold_data_quality_metrics"),
                ("Historique des contrôles", "quality_history"),
                ("Catalogue des données", "catalog"),
            ],
        ),
    ]
    import psycopg2

    with (
        psycopg2.connect(
            host="db",
            dbname="postgres",
            user="analyst",
            password=os.environ["BI_PASSWORD"],
        ) as connection,
        connection.cursor() as cursor,
    ):
        cursor.execute("select to_regclass('paysim.fact_transactions')")
        if cursor.fetchone()[0]:
            pages.append(
                (
                    "PaySim historique",
                    [
                        ("PaySim · activité horaire", "gold_hourly_statistics"),
                        ("PaySim · alertes journalières", "gold_daily_statistics"),
                        ("PaySim · montants par type", "gold_transaction_types"),
                        ("PaySim · priorités de revue", "alerts"),
                        ("PaySim · qualité", "gold_data_quality_metrics"),
                    ],
                )
            )
    for i, (page, items) in enumerate(pages, 1):
        schema = "paysim" if i == 6 else "serving"
        dash = get(Dashboard, slug="bankguard-" + str(i))
        dash.dashboard_title = f"BankGuard 0{i} · {page}"
        dash.css = """
          .dashboard-content { background: #f2f6fc; }
          .dashboard-component-chart-holder { border: 1px solid #dce5f2; border-radius: 12px; }
          .chart-header { color: #163965; font-weight: 600; }
          .big-number { color: #1659bb; }
        """
        dash.published = True
        layout = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": dict(id="ROOT_ID", type="ROOT", children=["GRID_ID"]),
            "GRID_ID": dict(
                id="GRID_ID", type="GRID", parents=["ROOT_ID"], children=[]
            ),
        }
        charts = []
        for j, (title, name) in enumerate(items):
            temporal = name in ("gold_hourly_statistics", "gold_daily_statistics")
            use_facts = i != 6 and (temporal or name == "gold_transaction_types")
            table = get(
                SqlaTable,
                database_id=warehouse.id,
                schema=schema,
                table_name="fact_transactions"
                if use_facts
                else ("ps_" + name if i == 6 else name),
            )
            table.database = warehouse
            session.flush()
            table.fetch_metadata()
            session.flush()
            if (
                title == "Volume et alertes par jour"
                and session.query(Slice)
                .filter_by(slice_name="Alertes par jour")
                .first()
            ):
                title = "Alertes par jour"
            chart = get(Slice, slice_name=title)
            if title == "Volume et alertes par jour":
                # Conserver l'identifiant déjà présent dans les tableaux existants.
                chart.slice_name = "Alertes par jour"
            chart.datasource_id = table.id
            chart.datasource_type = "table"
            chart.viz_type = "table"
            cols = [
                c.column_name for c in table.columns if c.column_name != "columns_json"
            ]
            if title == "Version en service":
                cols = ["model_version", "prediction_timestamp", "source"]
            chart.params = json.dumps(
                dict(
                    viz_type="table",
                    datasource=f"{table.id}__table",
                    query_mode="raw",
                    all_columns=cols,
                    row_limit=1000,
                    include_search=True,
                    page_length=10,
                    server_pagination=True,
                    order_by_cols=[json.dumps(["prediction_timestamp", False])]
                    if "prediction_timestamp" in cols
                    else [],
                    adhoc_filters=[],
                    time_range="No filter",
                )
            )
            if name in (
                "gold_hourly_statistics",
                "gold_daily_statistics",
                "gold_transaction_types",
            ):
                group, metric = {
                    "gold_hourly_statistics": ("business_time", "transactions"),
                    "gold_daily_statistics": ("business_date", "alerts"),
                    "gold_transaction_types": ("type", "volume"),
                }[name]
                # Axe catégoriel triable pour éviter 26 années vides entre test et direct.
                axis = group
                if group != "type":
                    fmt = (
                        "YYYY-MM-DD HH24:MI"
                        if group == "business_time"
                        else "YYYY-MM-DD"
                    )
                    field = "business_time" if use_facts else group
                    prefix = (
                        "CASE WHEN source='live' THEN 'Direct · ' ELSE 'Démo · ' END || "
                        if use_facts
                        else ""
                    )
                    axis = dict(
                        expressionType="SQL",
                        sqlExpression=f"{prefix}to_char({field}, '{fmt}')",
                        label="Heure UTC" if group == "business_time" else "Jour",
                        columnType="BASE_AXIS",
                        optionName="axis_" + group,
                    )
                chart.viz_type = "echarts_timeseries_bar"
                measure = dict(
                    expressionType="SQL",
                    sqlExpression={
                        "transactions": "COUNT(*)",
                        "alerts": "SUM(prediction)",
                        "volume": "SUM(amount)",
                    }[metric]
                    if use_facts
                    else f"SUM({metric})",
                    label={
                        "transactions": "Opérations",
                        "alerts": "Alertes",
                        "volume": "Montant en unités simulées",
                    }[metric],
                    optionName="metric_" + metric,
                )
                chart.params = json.dumps(
                    dict(
                        viz_type=chart.viz_type,
                        datasource=f"{table.id}__table",
                        x_axis=axis,
                        x_axis_label_rotation=35,
                        zoomable=group != "type",
                        x_axis_sort="name",
                        x_axis_sort_asc=True,
                        order_desc=False,
                        metrics=[measure],
                        groupby=[],
                        row_limit=1000,
                        adhoc_filters=[],
                        time_range="No filter",
                        color_scheme="supersetColors",
                        show_legend=True,
                        show_value=False,
                    )
                )
            session.flush()
            charts.append(chart)
            row = "ROW-" + str(j)
            key = "CHART-" + str(chart.id)
            layout["GRID_ID"]["children"].append(row)
            layout[row] = dict(
                id=row,
                type="ROW",
                children=[key],
                parents=["ROOT_ID", "GRID_ID"],
                meta={"background": "BACKGROUND_TRANSPARENT"},
            )
            layout[key] = dict(
                id=key,
                type="CHART",
                children=[],
                parents=["ROOT_ID", "GRID_ID", row],
                meta=dict(
                    chartId=chart.id,
                    width=12,
                    height=38 if chart.viz_type == "echarts_timeseries_bar" else 44,
                    sliceName=chart.slice_name,
                ),
            )
        if i in (1, 2, 3, 6):
            fact = get(
                SqlaTable,
                database_id=warehouse.id,
                schema=schema,
                table_name="ps_fact_transactions" if i == 6 else "fact_transactions",
            )
            fact.database = warehouse
            session.flush()
            fact.fetch_metadata()
            measures = {
                1: [
                    ("Opérations", "COUNT(*)", ",.0f"),
                    ("Volume", "SUM(amount)", ",.2f"),
                    ("Alertes", "SUM(prediction)", ",.0f"),
                    ("Taux suspect", "AVG(prediction)", ".2%"),
                ],
                2: [
                    ("Montant suspect", "SUM(amount * prediction)", ",.2f"),
                    ("Fraudes étiquetées", "SUM(confirmed)", ",.0f"),
                    ("Taux étiqueté", "AVG(confirmed)", ".2%"),
                    (
                        "Risque élevé ou critique",
                        "COUNT(*) FILTER (WHERE risk_level IN ('HIGH','CRITICAL'))",
                        ",.0f",
                    ),
                ],
                3: [
                    ("Montant moyen", "AVG(amount)", ",.2f"),
                    ("Comptes émetteurs", "COUNT(DISTINCT account)", ",.0f"),
                    ("Destinataires", "COUNT(DISTINCT destination)", ",.0f"),
                    ("Heures actives", "COUNT(DISTINCT business_time)", ",.0f"),
                ],
            }[1 if i == 6 else i]
            if i == 6:
                # Les cinq totaux par type prennent en charge le filtre de cette page.
                fact = get(
                    SqlaTable,
                    database_id=warehouse.id,
                    schema=schema,
                    table_name="ps_gold_transaction_types",
                )
                measures = [
                    ("Opérations", "SUM(transactions)", ",.0f"),
                    ("Volume", "SUM(volume)", ",.2f"),
                    ("Alertes", "SUM(alerts)", ",.0f"),
                    (
                        "Taux suspect",
                        "SUM(alerts)::float / NULLIF(SUM(transactions),0)",
                        ".2%",
                    ),
                ]
            row = "ROW-KPI"
            layout["GRID_ID"]["children"].insert(0, row)
            layout[row] = dict(
                id=row,
                type="ROW",
                children=[],
                parents=["ROOT_ID", "GRID_ID"],
                meta={"background": "BACKGROUND_TRANSPARENT"},
            )
            for title, expr, fmt in measures:
                if i == 6:
                    title = "PaySim · " + title
                card = get(Slice, slice_name=title)
                card.datasource_id = fact.id
                card.datasource_type = "table"
                card.viz_type = "big_number_total"
                card.params = json.dumps(
                    dict(
                        viz_type=card.viz_type,
                        datasource=f"{fact.id}__table",
                        metric=dict(
                            expressionType="SQL",
                            sqlExpression=expr,
                            label=title,
                            optionName="metric_" + title,
                        ),
                        y_axis_format=fmt,
                        adhoc_filters=[],
                        time_range="No filter",
                    )
                )
                session.flush()
                key = "CHART-" + str(card.id)
                charts.append(card)
                layout[row]["children"].append(key)
                layout[key] = dict(
                    id=key,
                    type="CHART",
                    children=[],
                    parents=["ROOT_ID", "GRID_ID", row],
                    meta=dict(chartId=card.id, width=3, height=19, sliceName=title),
                )
        dash.slices = charts
        dash.position_json = json.dumps(layout)
        filters = []
        target = fact if i in (1, 2, 3, 6) else charts[0]
        dataset_id = target.id if i in (1, 2, 3, 6) else target.datasource_id
        choices = {4: [("algorithm", "Modèle")], 5: [("layer", "Couche")]}
        if i == 2:
            choices[i] = [("type", "Type"), ("business_time", "Heure métier")]
        options = choices.get(i, [("type", "Type")])
        if i in (1, 2, 3):
            options.append(("source", "Source · test ou live"))
        for col, label in options:
            filters.append(
                dict(
                    id="NATIVE_FILTER-" + col,
                    name=label,
                    filterType="filter_select",
                    type="NATIVE_FILTER",
                    targets=[dict(datasetId=dataset_id, column=dict(name=col))],
                    controlValues=dict(multiSelect=True, enableEmptyFilter=False),
                    defaultDataMask=dict(extraFormData={}, filterState={}),
                    cascadeParentIds=[],
                    scope=dict(rootPath=["ROOT_ID"], excluded=[]),
                )
            )
        dash.json_metadata = json.dumps(
            dict(refresh_frequency=60, native_filter_configuration=filters)
        )
        session.commit()
