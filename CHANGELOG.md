# Changelog

## 0.8.0

Fixes five bugs. The first two change results for the arguments described below;
results with the default arguments are the same as in 0.7.2.

- `Company.tax_rate` is now applied to `return_on_assets`, `return_on_equity` and
  `roic` in `Company.indicators()`. It used to be ignored, and the default rate
  of 34% was always used. If you set another rate, these three indicators change.
  `rank()` still uses 34% for all companies.
- `rank(is_consolidated=False)` now includes companies that publish both
  consolidated and separate statements. It used to rank only the few companies
  without consolidated ones.
- `search_company()` now finds companies that are not traded when the data was
  loaded with `load(is_traded=False)`. Their `segment`, `is_restructuring` and
  `most_traded_stock` are null.
- `Company.report()` raises `ValueError`, as documented, for an unknown
  `report_type`. It used to raise `KeyError`. The documentation no longer lists
  `comprehensive_income` and `added_value`, which were never available.
- `Company.name_id` is always the most recent name of a renamed company. It used
  to vary between calls.

## 0.7.2

Fixes `fl.load()`, which failed with an HTTP 501 error on every new installation
because Polars 2.0 changed how it reads remote Parquet files. FinLogic now
downloads each file in full before reading it. Results are the same as in 0.7.1.

- Requires Polars 2.0 or later (`polars>=2.0.0,<3`).
- Supports Python 3.12 to 3.15.
