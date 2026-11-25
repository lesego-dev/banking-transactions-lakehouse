# Contributing

Thanks for considering a contribution.

## Development setup

1. Install Python 3.10+ and Java 17+.
2. Create and activate a virtual environment.
3. Install dependencies with `pip install -r requirements.txt`.
4. Run the test suite with `make test` (or `TABLE_FORMAT=parquet make test`).

## Pull requests

- Keep transformations modular and document non-obvious business rules.
- Add or update tests for changed behaviour.
- Do not commit generated data, Spark warehouses, credentials or real personal data.
- Describe the change, how it was tested, and any known limitations.
- Keep README claims aligned with features that are implemented and tested.

## Reporting issues

Include the Python and Java versions, storage format, reproduction steps and relevant error output. Never attach real banking records or personal information.
