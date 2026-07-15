# Quant Research Application

Set these environment variables:

```text
AWS_REGION=ap-south-1
REDSHIFT_DATABASE=quant_research
REDSHIFT_WORKGROUP_NAME=quant-research-workgroup
REDSHIFT_SECRET_ARN=<SECRET_ARN>
```

For provisioned Redshift, leave `REDSHIFT_WORKGROUP_NAME` empty and set:

```text
REDSHIFT_CLUSTER_IDENTIFIER=<CLUSTER_ID>
REDSHIFT_DB_USER=<DB_USER>
```

Run from this folder:

```bash
streamlit run app.py
```

The application reads only the curated Redshift table
`market_data.fact_futures_eod` and provides symbol, date and contract filters,
price charts, open-interest charts and a research data grid.
