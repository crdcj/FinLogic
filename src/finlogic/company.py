"""Statements and indicators of a single company."""

from typing import Literal

import polars as pl

from finlogic import _datasets, _metrics
from finlogic._queries import UNITS, Unit, accounts, select_basis


class Company:
    """A company, found by one of its tickers, its CVM code or its CNPJ.

    Args:
        identifier: Ticker ("PETR4"), CVM code (9512) or CNPJ ("33.000.167/0001-01").
        consolidated: True for consolidated statements, False for separate ones. The
            default is to use the consolidated ones if the company has them.
        unit: Unit of the amounts. It doesn't change earnings per share and ratios.
        language: Language of the account names. The original ones are in Portuguese.
        tax_rate: Tax rate on EBIT, used in the ROIC. Defaults to 34%, the standard
            corporate rate in Brazil.

    Attributes:
        cvm_id (int): Code at CVM, the Brazilian SEC.
        name (str): Most recent name.
        cnpj (str): Taxpayer number.
        ticker (str | None): Most traded ticker.
        tickers (list[str]): All of its traded tickers.
        segment (str | None): Segment at B3.
        is_consolidated (bool): Whether the statements are consolidated.

    Raises:
        KeyError: If there's no such company.

    Examples:
        >>> import finlogic as fl
        >>> petr = fl.Company("PETR4", unit="billion")  # doctest: +SKIP
        >>> petr.income_statement(years=3, level=2)  # doctest: +SKIP
    """

    def __init__(
        self,
        identifier: str | int,
        *,
        consolidated: bool | None = None,
        unit: Unit = "million",
        language: Literal["en", "pt"] = "en",
        tax_rate: float = _metrics.TAX_RATE,
    ):
        if unit not in UNITS:
            raise ValueError(f"unit must be one of {list(UNITS)}, not {unit!r}")
        if language not in {"en", "pt"}:
            raise ValueError(f"language must be 'en' or 'pt', not {language!r}")

        found = _find(identifier)
        self.cvm_id: int = found["cvm_id"]
        self.name: str = found["name"]
        self.cnpj: str = found["cnpj"]
        self.ticker: str | None = found["ticker"]
        self.tickers: list[str] = found["tickers"] or []
        self.segment: str | None = found["segment"]
        self.unit: Unit = unit
        self.language = language
        self.tax_rate = tax_rate

        rows = accounts().filter(pl.col("cvm_id") == self.cvm_id)
        self._accounts = select_basis(rows, consolidated).collect()
        if self._accounts.is_empty():
            raise KeyError(f"{self.name} has no statements for {consolidated=}")
        self.is_consolidated: bool = self._accounts["is_consolidated"][0]

    def __repr__(self) -> str:
        basis = "consolidated" if self.is_consolidated else "separate"
        return f"<Company {self.ticker or self.cvm_id}: {self.name} ({basis})>"

    def balance_sheet(
        self, years: int = 5, *, level: int | None = None, quarterly: bool = False
    ) -> pl.DataFrame:
        """Assets (codes starting with 1), liabilities and equity (2).

        Args:
            years: Number of years to show.
            level: Maximum level of detail. Level 2, for instance, goes down to the
                accounts such as 1.01. The default is to show all levels.
            quarterly: Show every quarter instead of only fiscal years and the latest
                quarter.

        Returns:
            A DataFrame with one row per account and one column per period, from the
            oldest to the latest. Accounts not reported in a period, or equal to zero,
            are null.
        """
        return self._statement("[12]", years, level, quarterly)

    def income_statement(
        self, years: int = 5, *, level: int | None = None, quarterly: bool = False
    ) -> pl.DataFrame:
        """Income over twelve months. Codes 3.99 are the earnings per share, in BRL.

        See `balance_sheet` for the arguments and the format.
        """
        return self._statement("3", years, level, quarterly)

    def cash_flow(
        self, years: int = 5, *, level: int | None = None, quarterly: bool = False
    ) -> pl.DataFrame:
        """Cash flow over twelve months.

        See `balance_sheet` for the arguments and the format.
        """
        return self._statement("6", years, level, quarterly)

    def value_added(
        self, years: int = 5, *, level: int | None = None, quarterly: bool = False
    ) -> pl.DataFrame:
        """Wealth generated over twelve months, and how it was distributed.

        See `balance_sheet` for the arguments and the format.
        """
        return self._statement("7", years, level, quarterly)

    def indicators(self, years: int = 5, *, quarterly: bool = False) -> pl.DataFrame:
        """Financial indicators, described in `finlogic.indicators`.

        Args:
            years: Number of years to show.
            quarterly: Show every quarter instead of only fiscal years and the latest
                quarter.

        Returns:
            A DataFrame with one row per indicator and one column per period.
        """
        df = (
            _metrics.calculate(self._accounts.lazy(), self.tax_rate)
            .with_columns(pl.col(_metrics.AMOUNTS) / UNITS[self.unit])
            .collect()
        )
        return (
            _select_periods(df, years, quarterly)
            .sort("period_end")
            .select(pl.col("period_end").cast(pl.String), *_metrics.INDICATORS)
            .transpose(
                include_header=True, header_name="indicator", column_names="period_end"
            )
        )

    def _statement(
        self, codes: str, years: int, level: int | None, quarterly: bool
    ) -> pl.DataFrame:
        code = pl.col("code")
        df = self._accounts.filter(code.str.contains(f"^{codes}"))
        if level is not None:
            df = df.filter(code.str.count_matches(".", literal=True) < level)
        divisor = pl.when(code.str.starts_with("3.99")).then(1.0)
        name = "account" if self.language == "en" else "account_pt"
        return (
            _select_periods(df, years, quarterly)
            .sort("period_end")
            # Companies renumber their own accounts over time. The same account is the
            # one with the same name and parent, shown with its latest code.
            .with_columns(
                pl.col("code", name)
                .last()
                .over(code.str.replace(r"\.\d+$", ""), "account_pt"),
                value=pl.col("value") / divisor.otherwise(UNITS[self.unit]),
                period=pl.col("period_end").cast(pl.String),
            )
            .rename({name: "name"})
            .pivot(
                "period",
                index=["code", "name"],
                values="value",
                aggregate_function="sum",
            )
            .rename({"name": "account"})
            .sort("code", maintain_order=True)
        )


def _select_periods(df: pl.DataFrame, years: int, quarterly: bool) -> pl.DataFrame:
    if years < 1:
        raise ValueError(f"years must be positive, not {years}")
    end = pl.col("period_end")
    if quarterly:
        return df.filter(end > end.max().dt.offset_by(f"-{years}y").dt.month_end())
    df = df.filter(pl.col("is_annual") | (end == end.max()))
    first_annual = (
        df.filter("is_annual")["period_end"].unique().sort().tail(years).min()
    )
    return df if first_annual is None else df.filter(end >= first_annual)


def _find(identifier: str | int) -> dict:
    text = str(identifier).strip().upper()
    digits = text.translate(str.maketrans("", "", "./-"))
    cnpj = pl.col("cnpj").str.replace_all(r"\D", "")
    match = pl.col("tickers").list.contains(text) | (cnpj == digits)
    if digits.isdecimal():
        match |= pl.col("cvm_id") == int(digits)
    df = _datasets.scan("companies").filter(match).collect()
    if df.is_empty():
        raise KeyError(
            f"No company with ticker, CVM code or CNPJ {identifier!r}. "
            "Look for it by name with finlogic.companies(search)."
        )
    return df.row(0, named=True)
