# Project documentation

How the NYC Taxi pipeline is built, and why it's built that way. Each page covers one part of the project. It describes what the code does and explains the decisions behind it, including the problems hit along the way.

**New to the project?** Start with the [project overview (PDF)](project-overview.pdf). In nine pages it covers what the project is, the five business questions it answers and their answers, how it works, and how to talk about it.

| Page | Covers |
|---|---|
| [Architecture](architecture.md) | How data moves from TLC to the dashboard, what each layer is responsible for, and the main design decisions |
| [Infrastructure](infrastructure.md) | Docker Compose services, the custom Airflow image, the Postgres setup, configuration and secrets |
| [Ingestion](ingestion.md) | The two Airflow DAGs and `ingestion/loaders.py`: downloading, validating and loading raw data, and triggering dbt |
| [Transformations](transformations.md) | The dbt project: staging, intermediate and marts models, the incremental fact table, seeds and macros |
| [Data quality](data-quality.md) | Cleaning rules with the rows each one removes, how known source issues are handled, and the test suite |
| [Dashboard](dashboard.md) | The Metabase dashboard: how it's built from code, its panels and filters |
| [Operations](operations.md) | Running and re-running the pipeline, plus troubleshooting for the problems already seen |

For setup instructions, see the [main README](../README.md#getting-started).
