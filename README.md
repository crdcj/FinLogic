# FinLogic

[![PyPI version](https://img.shields.io/pypi/v/finlogic.svg)](https://pypi.org/project/finlogic/)
[![Python](https://img.shields.io/pypi/pyversions/finlogic.svg)](https://pypi.org/project/finlogic/)
[![License](https://img.shields.io/badge/License-MIT-blue)](https://github.com/crdcj/FinLogic/blob/main/LICENSE)
[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/crdcj/FinLogic/blob/main/examples/finlogic_quickstart.ipynb)

Financial statements and indicators of the companies listed in Brazil, as
[Polars](https://pola.rs) DataFrames.

- **Every company since 2010**: about 1,200 of them, with all their annual and
  quarterly filings at CVM, the Brazilian SEC.
- **Comparable numbers**: income and cash flow always cover twelve months, in every
  quarter.
- **In English**: account names are translated, and the original ones are kept.
- **Always up to date**: the data is updated every day.

```sh
pip install finlogic
```

It requires Python 3.12 or later. There's nothing to configure: the data (about 35 MB)
is downloaded in the first call and updated once a day.

## A company

Use a ticker, a CVM code or a CNPJ:

```python
import finlogic as fl

petr = fl.Company("PETR4", unit="billion")
petr.income_statement(years=3, level=2)
```

| code | account                                          | 2023-12-31 | 2024-12-31 | 2025-12-31 | 2026-09-30 |
|------|--------------------------------------------------|-----------:|-----------:|-----------:|-----------:|
| 3.01 | Sales Revenue                                    |      512.0 |      490.8 |      497.5 |      589.9 |
| 3.02 | Cost of Goods/Services Sold                      |     -242.1 |     -244.4 |     -260.6 |     -282.7 |
| 3.03 | Gross Profit                                     |      269.9 |      246.5 |      237.0 |      307.3 |
| 3.04 | Operating Expenses/Income                        |      -80.6 |     -109.3 |      -91.4 |     -105.7 |
| 3.05 | Income Before Financial Result and Taxes         |      189.3 |      137.2 |      145.6 |      201.6 |
| ...  |                                                  |            |            |            |            |
| 3.11 | Consolidated Profit/Loss for the Period          |      125.2 |       37.0 |      110.6 |      140.7 |

The last column covers the twelve months up to the latest quarter. There are also
`balance_sheet`, `cash_flow` and `value_added`. All of them accept `quarterly=True`, to
show every quarter, and `level`, to choose how detailed they are.

```python
petr.indicators(years=3)
```

| indicator          | 2023-12-31 | 2024-12-31 | 2025-12-31 | 2026-09-30 |
|--------------------|-----------:|-----------:|-----------:|-----------:|
| revenue            |     511.99 |     490.83 |     497.55 |     589.94 |
| ebitda             |     255.55 |     204.23 |     230.02 |     289.82 |
| net_income         |     125.17 |      37.01 |     110.61 |     140.69 |
| net_debt           |     227.80 |     326.82 |     333.42 |     299.87 |
| roe                |       0.34 |       0.10 |       0.28 |       0.30 |
| roic               |       0.21 |       0.14 |       0.13 |       0.17 |
| ...                |            |            |            |            |

## All companies

`fl.indicators()` returns one row per company, to filter and sort with Polars:

```python
import polars as pl

(
    fl.indicators()
    .filter(
        pl.col("roic") > 0.20,
        pl.col("net_debt_to_ebitda") < 1,
        pl.col("revenue") > 5_000,  # R$ million
    )
    .sort("roic", descending=True)
    .select("ticker", "segment", "revenue", "ebitda_margin", "roe", "roic")
)
```

By default, it has the companies that trade at least R$ 1 million a day. Use
`min_volume=None` to get all of them, and `history=True` to get every period.

To find a company by name, ticker or segment, use `fl.companies`:

```python
fl.companies("sugar")
```

## All accounts

`fl.accounts()` is a LazyFrame with the more than 9 million accounts behind everything
above, for the questions that FinLogic doesn't answer by itself. For instance, who paid
the most taxes in 2025?

```python
(
    fl.accounts()
    .filter(
        pl.col("code") == "7.08.02",  # Taxes, in the value added statement
        pl.col("period_end") == pl.date(2025, 12, 31),
        pl.col("is_annual"),
        pl.col("is_consolidated"),
    )
    .join(fl.companies().lazy(), on="cvm_id")
    .select("ticker", "name", "value")
    .top_k(10, by="value")
    .collect()
)
```

## Good to know

- Consolidated statements are used if the company has them. Choose with
  `consolidated=True` or `consolidated=False`.
- A null value means that it wasn't reported, is zero or doesn't apply, such as the
  EBITDA of a bank.
- Restated figures replace the original ones.
- Files are kept in the user's cache folder. Set `FINLOGIC_CACHE_DIR` to change it, and
  call `fl.refresh()` to update them immediately.
- Coming from 0.8? See how to migrate in the [changelog](https://github.com/crdcj/FinLogic/blob/main/CHANGELOG.md).

The data is processed in [finlogic-data](https://github.com/crdcj/finlogic-data), from
the filings published by [CVM](https://dados.cvm.gov.br) and the prices published by
[B3](https://www.b3.com.br).

## About

Created by Felipe Costa and Carlos Carvalho. Contributors are welcome, from beginner to
advanced.

FinLogic is **not** affiliated with, endorsed or vetted by CVM or B3. It's an
open-source tool that uses publicly available data, intended for research and
educational purposes, and distributed under the [MIT License](https://github.com/crdcj/FinLogic/blob/main/LICENSE).
