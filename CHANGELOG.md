# Changelog

## 0.7.2

Fixes `fl.load()`, which failed with an HTTP 501 error on every new installation
because Polars 2.0 changed how it reads remote Parquet files. FinLogic now
downloads each file in full before reading it. Results are the same as in 0.7.1.

- Requires Polars 2.0 or later (`polars>=2.0.0,<3`).
- Supports Python 3.12 to 3.15.
