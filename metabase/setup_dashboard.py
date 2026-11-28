"""Set up Metabase and (re)build the NYC Taxi dashboard from code.

Steps, all safe to repeat:
  1. Wait for Metabase, then create the admin user on first run (or log in).
  2. Connect the warehouse, restricted to the marts schema, and sync it.
  3. Delete the previous version of the dashboard and its questions, then
     create them again from the definitions below.

Run it with:  docker compose run --rm metabase-setup
Uses only the Python standard library.
"""

import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid

MB_URL = os.environ.get("MB_URL", "http://metabase:3000").rstrip("/")
ADMIN_EMAIL = os.environ["METABASE_ADMIN_EMAIL"]
ADMIN_PASSWORD = os.environ["METABASE_ADMIN_PASSWORD"]
SCHEMA = os.environ.get("MARTS_SCHEMA", "analytics")

DATABASE_NAME = "NYC Taxi Warehouse"
COLLECTION_NAME = "NYC Taxi"
DASHBOARD_NAME = "NYC Yellow Taxi Overview"

session_id = None


# --------------------------------------------------------------------------
# HTTP helpers
# --------------------------------------------------------------------------

def api(method, path, body=None, ok_statuses=(200, 202, 204)):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(MB_URL + path, data=data, method=method)
    request.add_header("Content-Type", "application/json")
    if session_id:
        request.add_header("X-Metabase-Session", session_id)
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            raw = response.read()
    except urllib.error.HTTPError as error:
        detail = error.read().decode(errors="replace")[:2000]
        raise RuntimeError(f"{method} {path} -> HTTP {error.code}: {detail}") from None
    return json.loads(raw) if raw else None


def wait_for_metabase(timeout_s=600):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            if api("GET", "/api/health").get("status") == "ok":
                return
        except Exception:
            pass
        print("Waiting for Metabase to start...")
        time.sleep(10)
    sys.exit("Metabase did not become healthy in time.")


# --------------------------------------------------------------------------
# Setup, login and database connection
# --------------------------------------------------------------------------

def login_or_setup():
    global session_id
    properties = api("GET", "/api/session/properties")
    if not properties.get("has-user-setup"):
        print("First run: creating the Metabase admin user.")
        result = api("POST", "/api/setup", {
            "token": properties["setup-token"],
            "user": {
                "email": ADMIN_EMAIL,
                "password": ADMIN_PASSWORD,
                "first_name": "Admin",
                "last_name": "User",
                "site_name": "NYC Taxi Analytics",
            },
            "prefs": {
                "site_name": "NYC Taxi Analytics",
                "site_locale": "en",
                "allow_tracking": False,
            },
        })
        session_id = result["id"]
    else:
        session_id = api("POST", "/api/session", {
            "username": ADMIN_EMAIL,
            "password": ADMIN_PASSWORD,
        })["id"]


def connection_details():
    return {
        "host": os.environ.get("WAREHOUSE_HOST", "postgres"),
        "port": int(os.environ.get("WAREHOUSE_PORT", "5432")),
        "dbname": os.environ["WAREHOUSE_DB"],
        "user": os.environ["WAREHOUSE_USER"],
        "password": os.environ["WAREHOUSE_PASSWORD"],
        "ssl": False,
        # Metabase sees the marts schema only; raw, staging and
        # intermediate stay hidden from dashboard users.
        "schema-filters-type": "inclusion",
        "schema-filters-patterns": SCHEMA,
    }


def ensure_database():
    databases = api("GET", "/api/database")
    databases = databases.get("data", databases)
    for database in databases:
        if database["name"] == DATABASE_NAME:
            api("PUT", f"/api/database/{database['id']}",
                {"details": connection_details()})
            return database["id"]
    print("Connecting the warehouse.")
    return api("POST", "/api/database", {
        "engine": "postgres",
        "name": DATABASE_NAME,
        "details": connection_details(),
        "is_full_sync": True,
    })["id"]


REQUIRED_FIELDS = {
    "fct_trips": ["pickup_date"],
    "dim_zones": ["borough"],
    "dim_payment_types": ["payment_type_name"],
    "hourly_demand_by_zone": ["pickup_date", "borough"],
    "airport_trip_revenue": ["pickup_month"],
}


def sync_and_get_field_ids(database_id, timeout_s=600):
    """Sync the schema and return {(table, column): field_id}."""
    api("POST", f"/api/database/{database_id}/sync_schema")
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        metadata = api("GET", f"/api/database/{database_id}/metadata")
        fields = {
            (table["name"], field["name"]): field["id"]
            for table in metadata.get("tables", [])
            if table.get("schema") == SCHEMA
            for field in table.get("fields", [])
        }
        missing = [
            (table, column)
            for table, columns in REQUIRED_FIELDS.items()
            for column in columns
            if (table, column) not in fields
        ]
        if not missing:
            return fields
        print(f"Waiting for the schema sync ({len(missing)} fields still missing)...")
        time.sleep(5)
    sys.exit(f"Schema sync did not find: {missing}. Has dbt built the marts in '{SCHEMA}'?")


# --------------------------------------------------------------------------
# Collection: delete the old dashboard and questions
# --------------------------------------------------------------------------

def reset_collection():
    collection_id = None
    for collection in api("GET", "/api/collection"):
        if collection.get("name") == COLLECTION_NAME and not collection.get("archived"):
            collection_id = collection["id"]
    if collection_id is None:
        return api("POST", "/api/collection", {"name": COLLECTION_NAME})["id"]

    items = api("GET", f"/api/collection/{collection_id}/items")
    items = items.get("data", items)
    for item in items:
        kind = {"dashboard": "dashboard", "card": "card"}.get(item["model"])
        if kind is None:
            continue
        try:
            api("DELETE", f"/api/{kind}/{item['id']}")
        except RuntimeError:
            api("PUT", f"/api/{kind}/{item['id']}", {"archived": True})
    return collection_id


# --------------------------------------------------------------------------
# Questions
# --------------------------------------------------------------------------

def field_filter(name, display_name, field_id, widget):
    return {
        "id": str(uuid.uuid4()),
        "name": name,
        "display-name": display_name,
        "type": "dimension",
        "dimension": ["field", field_id, None],
        "widget-type": widget,
    }


def define_cards(f):
    """Card definitions. `f` maps (table, column) to a Metabase field id."""
    s = SCHEMA
    fct, zones, payments = f"{s}.fct_trips", f"{s}.dim_zones", f"{s}.dim_payment_types"

    # Trip filters: date, borough (via the pickup zone) and payment type.
    trip_tags = {
        "date": field_filter("date", "Date", f[("fct_trips", "pickup_date")], "date/all-options"),
        "borough": field_filter("borough", "Borough", f[("dim_zones", "borough")], "string/="),
        "payment_type": field_filter("payment_type", "Payment type",
                                     f[("dim_payment_types", "payment_type_name")], "string/="),
    }
    trip_from = f"""from {fct}
left join {zones}
    on {zones}.location_id = {fct}.pickup_location_id
left join {payments}
    on {payments}.payment_type_id = {fct}.payment_type_id
where {{{{date}}}} and {{{{borough}}}} and {{{{payment_type}}}}"""

    demand_tags = {
        "date": field_filter("date", "Date", f[("hourly_demand_by_zone", "pickup_date")], "date/all-options"),
        "borough": field_filter("borough", "Borough", f[("hourly_demand_by_zone", "borough")], "string/="),
    }
    airport_tags = {
        "date": field_filter("date", "Date", f[("airport_trip_revenue", "pickup_month")], "date/all-options"),
    }

    days = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
    day_columns = ",\n".join(
        f'    round(sum(trip_count) filter (where pickup_day_of_week = {i})::numeric\n'
        f'          / nullif(count(distinct pickup_date) filter (where pickup_day_of_week = {i}), 0)) as "{day}"'
        for i, day in enumerate(days, start=1)
    )

    return {
        "total_trips": {
            "name": "Total trips",
            "display": "scalar",
            "description": "Cleaned trips in fct_trips.",
            "query": f"select count(*) as total_trips\n{trip_from}",
            "tags": trip_tags,
            "viz": {},
        },
        "total_revenue": {
            "name": "Total revenue",
            "display": "scalar",
            "description": "Sum of total_amount (fare, surcharges, taxes, tolls and tips).",
            "query": f"select sum({fct}.total_amount) as total_revenue\n{trip_from}",
            "tags": trip_tags,
            "viz": {"column_settings": {'["name","total_revenue"]': {
                "number_style": "currency", "currency": "USD", "currency_style": "symbol",
                "decimals": 0}}},
        },
        "demand_heatmap": {
            "name": "Average pickups per hour, by weekday",
            "display": "table",
            "description": "Average number of pickups in each hour of each weekday "
                           "(total pickups divided by the number of such days loaded).",
            "query": f"select\n    pickup_hour as \"Hour\",\n{day_columns}\n"
                     f"from {s}.hourly_demand_by_zone\n"
                     f"where {{{{date}}}} and {{{{borough}}}}\n"
                     f"group by pickup_hour\norder by pickup_hour",
            "tags": demand_tags,
            "viz": {"table.column_formatting": [{
                "id": 0,
                "columns": days,
                "type": "range",
                "colors": ["#FFFFFF", "#509EE3"],
                "min_type": None,
                "max_type": None,
                "min_value": 0,
                "max_value": 100,
                "operator": "=",
                "value": "",
                "color": "#509EE3",
                "highlight_row": False,
            }]},
        },
        "top_zones": {
            "name": "Top 10 pickup zones",
            "display": "row",
            "description": "Pickup zones with the most trips.",
            "query": f"select\n    coalesce(zone_name, 'Unknown') || ' (' || coalesce(borough, '?') || ')' as zone,\n"
                     f"    sum(trip_count) as trips\n"
                     f"from {s}.hourly_demand_by_zone\n"
                     f"where {{{{date}}}} and {{{{borough}}}}\n"
                     f"group by 1\norder by trips desc\nlimit 10",
            "tags": demand_tags,
            "viz": {"graph.dimensions": ["zone"], "graph.metrics": ["trips"],
                    "graph.show_values": True},
        },
        "tip_by_hour": {
            "name": "Average tip % by hour (card payments only)",
            "display": "line",
            "description": "Card payments only: cash tips are not recorded. Average is the "
                           "mean of per-trip tip %, weighted is total tips / total fares. "
                           "Covers all loaded months; the dashboard filters do not apply.",
            "query": f"select\n    pickup_hour as hour,\n"
                     f"    round(sum(avg_tip_pct * card_trip_count) / sum(card_trip_count), 2) as avg_tip_pct,\n"
                     f"    round(sum(weighted_tip_pct * card_trip_count) / sum(card_trip_count), 2) as weighted_tip_pct\n"
                     f"from {s}.avg_tip_by_time_of_day\n"
                     f"group by pickup_hour\norder by pickup_hour",
            "tags": {},
            "viz": {"graph.dimensions": ["hour"],
                    "graph.metrics": ["avg_tip_pct", "weighted_tip_pct"],
                    "graph.x_axis.title_text": "Hour of pickup",
                    "graph.y_axis.title_text": "Tip % of fare"},
        },
        "airport_revenue": {
            "name": "Airport revenue by month",
            "display": "bar",
            "description": "Total revenue of trips to or from Newark, JFK and LaGuardia. "
                           "Each trip is credited to one airport (the pickup one if both).",
            "query": f"select\n    to_char(pickup_month, 'YYYY-MM') as month,\n"
                     f"    airport_name as airport,\n"
                     f"    sum(total_revenue) as revenue\n"
                     f"from {s}.airport_trip_revenue\n"
                     f"where {{{{date}}}}\n"
                     f"group by 1, 2\norder by 1, 2",
            "tags": airport_tags,
            "viz": {"graph.dimensions": ["month", "airport"], "graph.metrics": ["revenue"],
                    "stackable.stack_type": "stacked",
                    "graph.y_axis.title_text": "Revenue (USD)"},
        },
        "monthly_trend": {
            "name": "Monthly trips and average fare",
            "display": "combo",
            "description": "Trips per pickup month (bars) and average fare (line, right axis).",
            "query": f"select\n    to_char(date_trunc('month', {fct}.pickup_date), 'YYYY-MM') as month,\n"
                     f"    count(*) as trips,\n"
                     f"    round(avg({fct}.fare_amount), 2) as avg_fare\n"
                     f"{trip_from}\n"
                     f"group by 1\norder by 1",
            "tags": trip_tags,
            "viz": {"graph.dimensions": ["month"], "graph.metrics": ["trips", "avg_fare"],
                    "series_settings": {"trips": {"display": "bar"},
                                        "avg_fare": {"display": "line", "axis": "right"}}},
        },
    }


def create_card(database_id, collection_id, card):
    return api("POST", "/api/card", {
        "name": card["name"],
        "description": card["description"],
        "display": card["display"],
        "collection_id": collection_id,
        "type": "question",
        "visualization_settings": card["viz"],
        "dataset_query": {
            "database": database_id,
            "type": "native",
            "native": {"query": card["query"], "template-tags": card["tags"]},
        },
    })["id"]


# --------------------------------------------------------------------------
# Dashboard
# --------------------------------------------------------------------------

PARAMETERS = [
    {"id": "date_range", "name": "Date range", "slug": "date_range",
     "type": "date/all-options", "sectionId": "date"},
    {"id": "borough", "name": "Borough", "slug": "borough",
     "type": "string/=", "sectionId": "string"},
    {"id": "payment_type", "name": "Payment type", "slug": "payment_type",
     "type": "string/=", "sectionId": "string"},
]

# Grid is 24 columns wide: (card key, row, col, width, height)
LAYOUT = [
    ("total_trips", 2, 0, 6, 3),
    ("total_revenue", 2, 6, 6, 3),
    ("monthly_trend", 2, 12, 12, 6),
    ("top_zones", 5, 0, 12, 7),
    ("demand_heatmap", 12, 0, 12, 10),
    ("airport_revenue", 8, 12, 12, 6),
    ("tip_by_hour", 14, 12, 12, 8),
]

INTRO = (
    "**NYC yellow taxi trips** from the TLC monthly files, cleaned and modelled with dbt. "
    "Filters apply to every panel that has the column: *Date range* to all except the tip "
    "chart, *Borough* (of the pickup zone) to trips and zone panels, *Payment type* to the "
    "trip totals and monthly trend. Tip figures use **card payments only**, because cash "
    "tips are not recorded."
)


def build_dashboard(collection_id, card_ids, cards):
    dashboard_id = api("POST", "/api/dashboard", {
        "name": DASHBOARD_NAME,
        "description": "Demand, revenue and tipping for NYC yellow taxis (spec section 8).",
        "collection_id": collection_id,
        "parameters": PARAMETERS,
    })["id"]

    tag_to_parameter = {"date": "date_range", "borough": "borough",
                        "payment_type": "payment_type"}
    dashcards = [{
        "id": -1, "card_id": None, "row": 0, "col": 0, "size_x": 24, "size_y": 2,
        "parameter_mappings": [],
        "visualization_settings": {
            "virtual_card": {"name": None, "display": "text", "archived": False,
                             "dataset_query": {}, "visualization_settings": {}},
            "text": INTRO,
        },
    }]
    for index, (key, row, col, width, height) in enumerate(LAYOUT, start=2):
        dashcards.append({
            "id": -index,
            "card_id": card_ids[key],
            "row": row, "col": col, "size_x": width, "size_y": height,
            "visualization_settings": {},
            "parameter_mappings": [
                {"parameter_id": tag_to_parameter[tag], "card_id": card_ids[key],
                 "target": ["dimension", ["template-tag", tag]]}
                for tag in cards[key]["tags"]
            ],
        })

    api("PUT", f"/api/dashboard/{dashboard_id}", {
        "parameters": PARAMETERS,
        "dashcards": dashcards,
        "width": "full",
    })
    return dashboard_id


def main():
    wait_for_metabase()
    login_or_setup()
    database_id = ensure_database()
    fields = sync_and_get_field_ids(database_id)
    collection_id = reset_collection()

    cards = define_cards(fields)
    card_ids = {}
    for key, card in cards.items():
        card_ids[key] = create_card(database_id, collection_id, card)
        print(f"Created question: {card['name']}")

    dashboard_id = build_dashboard(collection_id, card_ids, cards)
    public_url = os.environ.get("METABASE_PUBLIC_URL", "http://localhost:3000").rstrip("/")
    print(f"Dashboard ready: {public_url}/dashboard/{dashboard_id}")


if __name__ == "__main__":
    main()
