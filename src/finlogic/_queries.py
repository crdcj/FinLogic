"""Functions that query all companies."""

from typing import Literal

import polars as pl

from finlogic import _datasets, _metrics

type Unit = Literal["unit", "thousand", "million", "billion"]

UNITS: dict[Unit, float] = {
    "unit": 1.0,
    "thousand": 1e3,
    "million": 1e6,
    "billion": 1e9,
}
MIN_VOLUME = 1_000_000


def accounts() -> pl.LazyFrame:
    """Every account of every statement filed since 2010, to query with Polars.

    There are millions of rows, so filter the LazyFrame before collecting it.

    Income, cash flow and value added statements always cover twelve months, also
    in the periods that aren't fiscal year ends. What can't be converted to twelve
    months is left out, as well as the accounts that are equal to zero.

    Returns:
        A LazyFrame with the columns:
            - cvm_id (UInt32): company code at CVM, the Brazilian SEC.
            - is_consolidated (Boolean): consolidated or separate statements.
            - period_end (Date): end of the period.
            - is_annual (Boolean): whether it's the end of a fiscal year.
            - code (String): account code. The first digit is the statement: assets
              (1), liabilities and equity (2), income (3), cash flow (6) and value
              added (7).
            - account (String): account name in English.
            - account_pt (String): original account name.
            - is_standard (Boolean): False if the account was created by the company.
            - value (Float64): value in BRL.

    Examples:
        >>> import finlogic as fl
        >>> import polars as pl
        >>> fl.accounts().filter(
        ...     pl.col("cvm_id") == 9512, pl.col("code") == "3.01"
        ... ).collect()  # doctest: +SKIP
    """
    return _datasets.scan("accounts")


def companies(search: str | None = None) -> pl.DataFrame:
    """List the companies, from the most to the least traded.

    Args:
        search: Text to look for in the names, tickers, segments and CNPJs, ignoring
            case and accents. The default is to return all companies.

    Returns:
        A DataFrame with the columns cvm_id, ticker (the most traded one), name,
        segment, cnpj, tickers, price, volume (daily average of the last 20 sessions,
        in BRL), price_date and in_restructuring. From ticker on, except for name and
        cnpj, they're null if the company isn't traded.
    """
    df = _datasets.scan("companies")
    if search:
        text = pl.concat_str(
            "name", "segment", "cnpj", pl.col("tickers").list.join(" "),
            separator="\n", ignore_nulls=True,
        )  # fmt: skip
        df = df.filter(
            _fold(text).str.contains(_fold(pl.lit(search.strip())), literal=True)
        )
    return df.collect()


def indicators(
    *,
    consolidated: bool | None = None,
    history: bool = False,
    min_volume: float | None = MIN_VOLUME,
    tax_rate: float = _metrics.TAX_RATE,
    unit: Unit = "million",
) -> pl.DataFrame:
    """Compare the indicators of all companies, with one company per row.

    Flows cover twelve months. Indicators that don't apply to a company are null,
    such as the EBITDA of a bank.

    Args:
        consolidated: True for consolidated statements, False for separate ones. The
            default is to use the consolidated ones of the companies that have them.
        history: Return every period since 2010 instead of only the latest one.
        min_volume: Minimum average daily volume, in BRL. Use None to also get the
            companies that aren't traded.
        tax_rate: Tax rate on EBIT, used in the ROIC. Defaults to 34%, the standard
            corporate rate in Brazil.
        unit: Unit of the amounts. It doesn't change earnings per share and ratios.

    Returns:
        A DataFrame with the columns that identify the company and the period,
        followed by the indicators:
            - ebitda: EBIT plus depreciation and amortization.
            - cash: cash equivalents and short-term financial investments.
            - debt: short and long-term loans, financing and debentures.
            - invested_capital: equity plus net debt.
            - roa and roe: net income over the average total assets or equity.
            - roic: EBIT after taxes over the average invested capital.
        Averages use the balances at the end of the period and one year before.

    Examples:
        >>> import finlogic as fl
        >>> import polars as pl
        >>> fl.indicators().filter(
        ...     pl.col("roic") > 0.15, pl.col("net_debt_to_ebitda") < 2
        ... ).sort("roic", descending=True)  # doctest: +SKIP
    """
    selected = _datasets.scan("companies").select(
        "cvm_id", "ticker", "name", "segment", "volume"
    )
    if min_volume is not None:
        selected = selected.filter(pl.col("volume") >= min_volume)
    df = accounts().join(selected, on="cvm_id", how="semi")
    df = _metrics.calculate(select_basis(df, consolidated), tax_rate)
    if not history:
        df = df.filter(
            pl.col("period_end") == pl.col("period_end").max().over("cvm_id")
        )
    return (
        selected.join(df, on="cvm_id")
        .sort(
            "volume",
            "cvm_id",
            "period_end",
            descending=[True, False, False],
            nulls_last=True,
        )
        .drop("volume")
        .with_columns(pl.col(_metrics.AMOUNTS) / UNITS[unit])
        .collect()
    )


def select_basis(df: pl.LazyFrame, consolidated: bool | None) -> pl.LazyFrame:
    """Keep either the consolidated or the separate statements of each company."""
    if consolidated is not None:
        return df.filter(pl.col("is_consolidated") == consolidated)
    # Some companies file consolidated balance sheets without twelve months of
    # income, so only the statements with both are used, if there are any.
    basis = (
        df.filter(pl.col("code").str.contains(r"^3\.\d\d$"))
        .filter(pl.col("period_end") == pl.col("period_end").max().over("cvm_id"))
        .group_by("cvm_id")
        .agg(pl.col("is_consolidated").max())
    )
    return df.join(basis, on=["cvm_id", "is_consolidated"], how="semi")


def _fold(text: pl.Expr) -> pl.Expr:
    """Remove case and accents."""
    return text.str.normalize("NFKD").str.replace_all(r"\p{M}", "").str.to_lowercase()
