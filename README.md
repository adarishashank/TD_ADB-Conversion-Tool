# Teradata → Databricks Schema Harvester

Give it a list of Teradata tables. It reads their column metadata straight from Teradata and writes the matching Databricks (Unity Catalog) `CREATE TABLE` statements, plus a workbook that shows how every column type was mapped.

I built it for Teradata → Azure Databricks migration work, to stop writing target DDL by hand.

## What it does

1. Reads an Excel file with a sheet named `input_tables` and two columns: `database_name`, `table_name`.
2. Connects to Teradata with `teradatasql` and pulls column metadata from `DBC.ColumnsV`. If that view is not readable, it falls back to `HELP COLUMN`, then `HELP TABLE`.
3. Maps each Teradata type to a Databricks type and records a note wherever something was changed.
4. Generates `CREATE TABLE IF NOT EXISTS catalog.schema.table` with Delta table properties, and optional `GRANT SELECT, MODIFY` statements.
5. Returns an Excel workbook (`schema_output` and `ddl_output` sheets) and one `.sql` script with every table.

## Type mapping

| Teradata | Databricks | Note |
|---|---|---|
| `CHAR`, `VARCHAR`, `CLOB` | `STRING` | |
| `BYTE`, `VARBYTE`, `BLOB` | `BINARY` | |
| `BYTEINT` | `TINYINT` | |
| `SMALLINT`, `INTEGER`, `BIGINT` | `SMALLINT`, `INT`, `BIGINT` | |
| `FLOAT` | `DOUBLE` | |
| `REAL` | `FLOAT` | |
| `DECIMAL(p,s)`, `NUMBER`, `NUMERIC` | `DECIMAL(p,s)` | Precision above 38 is reduced to 38 and flagged |
| `DATE` | `DATE` | |
| `TIME`, `TIME WITH TIME ZONE` | `STRING` | Flagged |
| `TIMESTAMP`, `TIMESTAMP WITH TIME ZONE` | `TIMESTAMP` | Dropped time zone is flagged |
| `INTERVAL`, `PERIOD`, `JSON`, `XML` | `STRING` | Flagged |
| Anything else | `STRING` | Flagged as unmapped |

`NOT NULL` is carried over from the source.

## Run it

```bash
pip install -r requirements.txt
```

**As an app**

```bash
streamlit run app.py
```

Upload the table list, enter the Teradata connection, pick a target environment and download the results. The app also has a "Test Connection Only" button with DNS and TCP checks, and advanced options for port, COP discovery, `LOGMECH` and encryption, which help when a hostname does not resolve from your network.

The target environment selects the catalog. Edit `env_map` in `app.py` to use your own Unity Catalog names.

**From the command line**

```bash
python td_to_databricks_schema_automation.py \
  --excel_in tables.xlsx \
  --excel_out output.xlsx \
  --td-host your.td.host --td-user USER --td-pass 'PASSWORD' \
  --catalog my_catalog --schema my_schema \
  --grants "data_readers,someone@example.com"
```

If `--schema` is left out, the Teradata database name is used as the schema.

## Limits

- It generates DDL only. It does not move data.
- Teradata primary indexes are read but not translated into clustering.
- Credentials are typed in at run time and are not stored.

## Related

[Teradata2DDL](https://github.com/adarishashank/Teradata2DDL) converts a pasted Teradata DDL statement in the browser, with no connection to Teradata.
