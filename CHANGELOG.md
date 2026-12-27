# Changelog

## 0.9.0

A new FinLogic, rebuilt from the data to the API. **All the functions changed**, so
code written for 0.8 has to be updated.

What's new:

- There's no `load()`. Data is downloaded when it's first needed, cached on disk and
  updated once a day.
- Companies are found by ticker: `fl.Company("PETR4")`. CVM codes and CNPJs still
  work.
- Every quarter since 2011, over twelve months, instead of only the latest one.
- `fl.indicators()` compares all companies in a single DataFrame, to be filtered and
  sorted with Polars.
- `fl.accounts()` gives access to all statements as a LazyFrame.
- The value added statement (`Company.value_added()`).

What was wrong and is fixed:

- **EBITDA was wrong for most companies.** Depreciation was read from a cash flow
  account that each company uses for something else. It now comes from a standard
  account of the value added statement. The 2025 EBITDA of Vale goes from R$ 34 to
  R$ 49 billion.
- Equity, net income, debt and EBIT of banks and insurers were read from the wrong
  accounts. EBITDA, debt and other indicators that don't apply to banks are null.
- Some figures presented as twelve months only covered part of the year. What can't
  be converted to twelve months is now left out.
- Accounts renumbered by a company over the years were mixed in the same row.
- Trading volumes were ten times lower than the actual ones, and the ones of a single
  day decided which companies were loaded. They're now an average of 20 sessions.

What changed in the indicators:

- `roe` and `roa` use net income. They used to be EBIT after taxes.
- Ratios without a positive base, such as the ROE of a company with negative equity,
  are null instead of zero.
- `net_debt_to_ebitda` is new.

It requires Polars 2.1 or later.

How to migrate:

| 0.8 | 0.9 |
| --- | --- |
| `fl.load()` | Not needed |
| `fl.search_company("petro")` | `fl.companies("petro")` |
| `fl.search_segment("bank")` | `fl.companies("bank")` |
| `fl.rank(rank_by="roic", n=10)` | `fl.indicators().sort("roic", descending=True, nulls_last=True).head(10)` |
| `fl.Company(9512, acc_unit="b")` | `fl.Company("PETR4", unit="billion")` |
| `is_consolidated=False` | `consolidated=False` |
| `language="portuguese"` | `language="pt"` |
| `company.report("income_statement", num_years=3)` | `company.income_statement(years=3)` |
| `company.report("debt")` | `company.balance_sheet()`, filtered by `code` |
| `company.indicators(num_years=3)` | `company.indicators(years=3)`, with one row per period |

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
