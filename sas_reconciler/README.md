# sas_reconciler

Compare a local SAS7BDAT or XPORT file with a table or view accessible through
Trino. The standalone Python package runs DuckDB locally and needs no Spark,
Lua, SAS installation, Parquet access or write permissions in Trino.

## Quick start

From the repository root with Python 3.10 or later, install the standalone
package and copy the [sample configuration](example.json) into your working directory.

```sh
python -m pip install ./sas_reconciler
cp sas_reconciler/example.json orders.json
```

Edit `orders.json` to select your SAS file, keys, columns, Trino table and
new output paths. Use a fixed input snapshot on both sides of the comparison.
Set the connection details in the environment and run the CLI.

```sh
export TRINO_HOST=trino.example.org
export TRINO_USER=analyst
export TRINO_PORT=443
# Supply TRINO_PASSWORD or TRINO_ACCESS_TOKEN via your secret manager if required.
python -m sas_reconciler --config orders.json
```

The installed command `sas-reconciler --config orders.json` is equivalent.
To run from a checkout without installing the package, install
`python -m pip install -r sas_reconciler/requirements.txt` first.

- Use the host name alone. HTTPS and certificate verification are enabled
  by default. Set `TRINO_CA_BUNDLE` to a trusted PEM file for a private CA.
  `TRINO_HTTP_SCHEME=http` is available for unauthenticated development servers.
- Relative paths in the JSON resolve against the JSON file's directory.
  Output folders must exist. The tool refuses to overwrite files. It stages
  outputs privately and publishes each using a hard link on the same filesystem.
- Exit code **0** means the selected checks passed, **1** means a completed
  comparison found differences, and **2** means the run could not complete.
- For OAuth, Kerberos or custom settings, pass a configured Trino DB-API
  connection in Python. The caller retains ownership of the connection.
  Paths in a Python dictionary are relative to the process working directory.

```python
from sas_reconciler import reconcile

result = reconcile(
    {
        "source": {"file": "orders.sas7bdat", "keys": ["CUSTOMER_ID"]},
        "target": {
            "catalog": "iceberg",
            "schema": "analytics",
            "table": "orders",
            "keys": ["customer number"],
        },
        "numeric_columns": {"AMOUNT": "amount_usd"},
        "character_columns": {"STATUS": "order status"},
        "output": {"report": "checks.xlsx"},
    },
    connection=connection,
)
print(result["Status"], result["Numeric mismatches"])
```

## Comparison rules

- The two nonempty `keys` lists pair by position. Use stable business keys from
  the same data snapshot. Duplicates are allowed and form one group. Missing
  keys match missing keys, including individual components of composite keys.
- Omit **both** column maps for case-insensitive name matching of all non-key
  columns. The tool checks for missing, extra, ambiguous and incompatible
  columns. Supplying either map selects just the explicitly mapped variables.
  Each map uses SAS names on the left and Trino names on the right. Key reuse,
  duplicate mappings and incompatible types cause an error.
- Original names can contain punctuation, spaces, underscores and quotes.
  The engine quotes Trino identifiers and assigns internal IDs (`K001`,
  `N001`, `C001`). The workbook preserves the correspondence.
- The SAS reader uses stored numeric values, including SAS date and time offsets.
  Use `source.encoding` if the file's character encoding needs an override.
  Special SAS numeric missing codes are treated as ordinary missing values.
  Trino integer, REAL, DOUBLE, DECIMAL, CHAR and VARCHAR columns are supported.
  Expose dates, booleans and complex types through a Trino view with comparable
  types and units. For example, use `date_diff('day', DATE '1960-01-01', order_date)`
  for a SAS date. Numeric SAS keys must be representable at the Trino key scale.
- Text is case-sensitive. Trailing ASCII spaces are removed. Empty strings,
  all-space strings and NULL share one missing bucket. Leading spaces matter.
- Total counts and per-key counts include every row. Each numeric measure
  compares its nonmissing count and SUM by key. Missing and zero remain
  distinct. Two all-missing groups match when their row counts match.
  Both tolerances default to zero. Sums pass when the absolute difference is
  at most `max(absolute_tolerance, relative_tolerance * max(abs(SAS), abs(Trino)))`.
  Set tolerances appropriate to SAS floating-point arithmetic and distributed
  summation. The example allows an absolute difference of 0.01.
- Each character variable compares frequencies per **key and value**, including
  missing values. The full outer joins retain keys and values present on only
  one side. All signed differences are SAS minus Trino.
- A pass covers these aggregates. Offsetting numeric changes or values swapped
  between records can leave them unchanged. Use a unique record key to compare
  at record granularity. Independently generated row numbers are unsuitable.

## Reading the results

The Summary sheet shows the overall result, the total row count check and
mismatch counts. Equal totals can still hide missing keys or changed values.
Column Mapping connects both sets of field names to the internal IDs. Column Summary counts
comparisons and mismatches for each measure. Row Counts, Numeric Sums and
Character Frequencies show details with exceptions first. The key headers
include the SAS names. Both measure names appear alongside each comparison.
A changed frequency can affect several values in the same group.

For example, two rows for customer 101 can total 125 on both sides. If one
SAS amount is missing and the corresponding Trino amount is zero, the two
nonmissing counts are 1 and 2. The numeric check flags the difference.
If the two statuses change from ACTIVE and CLOSED to ACTIVE and ACTIVE,
the character sheet reports a difference of −1 for ACTIVE and +1 for CLOSED.

Each detail sheet has a configurable `max_report_rows` cap (default 50,000,
maximum 1,048,575). Summary counts always cover the entire run. Very large
numbers are shown as text to preserve precision. Long strings exceeding the
Excel cell limit are marked as truncated. Set `output.database` to retain all
aggregate results for further review, including details omitted from Excel.
The optional file contains `run_summary`, `column_mapping`, `column_summary`,
`row_counts`, `numeric_sums` and `character_frequencies`. Trino numeric sums
are stored as text to retain the original scales in a mixed-column result.

```sql
SELECT n.*, m.sas_column, m.trino_column
FROM numeric_sums n JOIN column_mapping m USING (column_id)
WHERE n.status <> 'PASS';
```

## Operating at scale

The reader stages selected SAS columns in DuckDB in batches. Trino receives
a DESCRIBE, one grouped query for row counts and numeric measures, then one
frequency query per batch of character columns. By default, `batch_size` is
50,000 rows and `character_batch_size` is 8 columns. The latter controls
the number of values expanded per row in a Trino query. Reduce it for a
busy cluster or if a query exceeds memory limits. Use a stable table or
a view pinned to a snapshot because the queries execute separately. A change
in total rows between queries stops the run. Replacements and updates that
leave the total unchanged still require snapshot consistency.

For nearly unique keys, grouped results can approach the original row count
per measure. Provide local space for staging, DuckDB spill and results.
Without `output.database` the database is temporary. Treat the workbook,
database and temporary directory as sensitive since keys and distinct
character values may disclose customer data.

## Tests

From the repository root, install the package and test dependencies, then run

```sh
python -m pip install -r sas_reconciler/requirements-test.txt
python -B -m unittest discover -s sas_reconciler -v
```

Tests create small SAS7BDAT and XPORT files and exercise the Trino Python
driver with a paginated HTTP fixture backed by a second DuckDB connection.
They require no remote database credentials.
