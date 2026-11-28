# Dashboard

The Metabase dashboard **NYC Yellow Taxi Overview** answers the business questions from the spec. It's defined in code in [`metabase/setup_dashboard.py`](../metabase/setup_dashboard.py), not built by hand, so a fresh install produces exactly the same dashboard.

## Building it

Once the marts tables exist (after the first `dbt build`), run:

```bash
docker compose run --rm metabase-setup
```

The script:

1. Waits for Metabase to start. On the first run it creates the admin user from `METABASE_ADMIN_EMAIL` and `METABASE_ADMIN_PASSWORD` in `.env`. Later runs log in with the same credentials.
2. Connects the warehouse as **NYC Taxi Warehouse**. A schema filter limits it to the marts schema (`MARTS_SCHEMA`, default `analytics`), so `raw`, `staging` and `intermediate` never appear in Metabase.
3. Syncs the schema. It then deletes the previous questions and dashboard in the **NYC Taxi** collection and creates them again from the definitions in the script.

It's safe to re-run. Each run replaces the dashboard rather than adding a second copy. The dashboard gets a new ID each time, and the script prints its URL at the end.

The setup service is under a Compose `profiles` entry, so `docker compose up` doesn't start it.

> **Note:** a re-run deletes any manual edits made to these questions or this dashboard in the UI. Change the definitions in the script instead, or save your own copies in another collection.

## Panels

All panels are native SQL questions over the marts tables.

| Panel | Source | Chart | Answers |
|---|---|---|---|
| Total trips | `fct_trips` | Number | Overall volume |
| Total revenue | `fct_trips` | Number (USD) | Overall revenue (`total_amount`) |
| Monthly trips and average fare | `fct_trips` | Combo: bars for trips, line for fare on a second axis | How volume and fares change month to month |
| Top 10 pickup zones | `hourly_demand_by_zone` | Horizontal bar | Where demand is highest |
| Average pickups per hour, by weekday | `hourly_demand_by_zone` | Table, hours × weekdays, shaded by value | When demand is highest |
| Airport revenue by month | `airport_trip_revenue` | Stacked bar per airport | How much revenue comes from airport trips |
| Average tip % by hour (card payments only) | `avg_tip_by_time_of_day` | Line: average and weighted tip % | How tipping varies through the day |

**About the heatmap:** it shows the *average* pickups per day for each hour, not the total. A month doesn't contain the same number of each weekday, so totals would favour whichever weekday occurs five times.

**About the tip chart:** it's labelled *card payments only*, as the spec requires. Cash tips aren't recorded, so including cash trips would make tipping look far lower than it is.

## Filters

| Filter | Applies to | Mapped to |
|---|---|---|
| Date range | All panels except the tip chart | `pickup_date` (trips and demand), `pickup_month` (airport revenue) |
| Borough | Trip totals, monthly trend, top zones, heatmap | Borough of the pickup zone |
| Payment type | Trip totals, monthly trend | `dim_payment_types.payment_type_name` |

Some panels can't take some filters, because their mart table is pre-aggregated without that column:
- `avg_tip_by_time_of_day` has no date or borough.
- `hourly_demand_by_zone` and `airport_trip_revenue` have no payment type.
- `airport_trip_revenue` has no borough, and airports have fixed boroughs anyway.

Adding those columns to the marts would let the filters reach these panels too.

## Verified

Each panel was queried through the Metabase API with no filters, then with all three set (January 2024, Manhattan, Credit card). The filtered trip count (2,071,286) and revenue ($48,179,131.93) match a direct SQL query on `fct_trips` exactly. With all loaded months and no filters, the dashboard shows 6,029,917 trips and $173.7M of revenue.

## Changing the marts schema

The marts are currently built in `analytics`. If they're moved to their own schema (for example by adding `+schema: marts` in `dbt_project.yml`):

1. Set `MARTS_SCHEMA=marts` in `.env`.
2. Run `dbt build`.
3. Run the setup again.

The script updates the connection's schema filter and rebuilds every question against the new schema.
