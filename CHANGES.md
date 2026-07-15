# Exact Changes from the Existing Pipeline

The original uploaded DAG has not been deleted, renamed, moved, overwritten or
reformatted.

## New implementation changes

1. Added a new Airflow DAG named `Zerodha_Futures_EOD_Medallion_Pipeline`.
2. Moved ingestion into a dedicated Airflow `PythonOperator`.
3. Added immutable/date-partitioned Bronze S3 storage.
4. Added Bronze, Silver and Gold AWS Glue crawlers.
5. Added separate Glue Data Catalog databases per medallion layer.
6. Migrated the Pandas transformation to an AWS Glue PySpark Silver job.
7. Preserved NFO/FUT filtering, instrument enrichment, ticker generation,
   expiry ranking, Roman contract types and the `Ticker + DateTime` key.
8. Added quarantine storage for rows the existing pipeline would drop.
9. Added a Gold Glue job with scalable symbol/date partitioning.
10. Added near-, next- and far-month Gold datasets.
11. Added Redshift-ready Parquet output.
12. Added Redshift staging, `COPY`, `MERGE` and validation.
13. Retained the downstream Airflow DAG trigger for technical scores and ATR.
14. Replaced local credential loading with IAM/Airflow AWS connection behavior.
15. Replaced worker-system-date processing with deterministic Airflow interval
    date handling and implemented `override_date`.
16. Added detailed Airflow and Glue logs without changing the core business logic.
