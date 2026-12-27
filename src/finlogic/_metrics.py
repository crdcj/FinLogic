"""Indicators calculated from the standard accounts of the CVM statements."""

import polars as pl

TAX_RATE = 0.34
PERIOD = ["cvm_id", "is_consolidated", "period_end"]

# Amounts in BRL, in the order they're shown
AMOUNTS = [
    "revenue",
    "gross_profit",
    "ebitda",
    "ebit",
    "ebt",
    "income_tax",
    "net_income",
    "depreciation_amortization",
    "operating_cash_flow",
    "total_assets",
    "current_assets",
    "cash",
    "current_liabilities",
    "debt",
    "net_debt",
    "equity",
    "working_capital",
    "invested_capital",
]
RATIOS = [
    "gross_margin",
    "ebitda_margin",
    "ebit_margin",
    "net_margin",
    "effective_tax_rate",
    "roa",
    "roe",
    "roic",
    "net_debt_to_ebitda",
]
INDICATORS = [*AMOUNTS, "eps", *RATIOS]


def _account(code: str, name: str = "") -> pl.Expr:
    """Value of a standard account.

    Banks and insurers have their own charts of accounts, in which the same code
    is used for something else. That's why the names are also checked.
    """
    return pl.col("value").filter(
        pl.col("code").str.contains(f"^{code}$"),
        pl.col("account_pt").str.contains(f"(?i)^{name}"),
        pl.col("is_standard") | pl.col("code").str.starts_with("3.99"),
    )


_ACCOUNTS = {
    "total_assets": _account("1"),
    "current_assets": _account(r"1\.01", "ativo circulante"),
    "cash_equivalents": _account(r"1\.01(\.01)?", "caixa"),
    "financial_investments": _account(r"1\.01\.02", "aplicações financeiras"),
    "current_liabilities": _account(r"2\.01", "passivo circulante"),
    "short_term_debt": _account(r"2\.01\.04", "empréstimos e financiamentos"),
    "long_term_debt": _account(r"2\.02\.01", "empréstimos e financiamentos"),
    "equity": _account(r"2\.\d\d", "patrimônio líquido"),
    "revenue": _account(r"3\.01"),
    "gross_profit": _account(r"3\.03", "resultado bruto"),
    "ebit": _account(r"3\.05", "resultado antes do resultado financeiro"),
    "ebt": _account(
        r"3\.\d\d", r"resultado antes (dos tributos|tributação/participações)"
    ),
    "income_tax": _account(r"3\.\d\d", "imposto de renda"),
    "net_income": _account(
        r"3\.\d\d",
        r"lucro( ou prejuízo|/prejuízo)( líquido)?( consolidado)? do período",
    ),
    "eps": _account(r"3\.99\.01\.01"),
    "operating_cash_flow": _account(r"6\.01"),
    # The value added statement has a standard account for it, unlike the cash
    # flow statement, in which each company names and orders its adjustments
    "depreciation_amortization": _account(r"7\.\d\d\.01", "depreciação").abs(),
}


_GENERAL_CHART = ["current_assets", "equity_in_general_chart"]


def calculate(accounts: pl.LazyFrame, tax_rate: float = TAX_RATE) -> pl.LazyFrame:
    """Return the indicators of every company and period, in BRL.

    Indicators that don't apply, or can't be calculated, are null.
    """
    if not 0 <= tax_rate <= 1:
        raise ValueError(f"tax_rate must be between 0 and 1, not {tax_rate}")

    # Zeros are omitted from the data. In the general chart of accounts, unlike the
    # ones for banks, what's missing in the balance sheet is zero.
    zero = pl.when(pl.all_horizontal(pl.col(_GENERAL_CHART).is_not_null())).then(0.0)
    balance = ["cash_equivalents", "financial_investments"]
    borrowings = ["short_term_debt", "long_term_debt"]
    base = (
        accounts.group_by(PERIOD)
        .agg(
            pl.col("is_annual").first(),
            equity_in_general_chart=_account(r"2\.03", "patrimônio líquido").first(),
            **{name: expr.first() for name, expr in _ACCOUNTS.items()},
        )
        .with_columns(pl.col(*balance, *borrowings).fill_null(zero))
        .with_columns(
            cash=pl.sum_horizontal(balance, ignore_nulls=False),
            debt=pl.sum_horizontal(borrowings, ignore_nulls=False),
            ebitda=pl.col("ebit") + pl.col("depreciation_amortization"),
            working_capital=pl.col("current_assets") - pl.col("current_liabilities"),
        )
        .with_columns(net_debt=pl.col("debt") - pl.col("cash"))
        .with_columns(invested_capital=pl.col("equity") + pl.col("net_debt"))
    )

    averaged = ["total_assets", "equity", "invested_capital"]
    year_ago = base.select(
        *PERIOD[:2],
        pl.col("period_end").dt.offset_by("1y").dt.month_end(),
        pl.col(averaged).name.suffix("_year_ago"),
    )

    def ratio(value: pl.Expr, base: pl.Expr) -> pl.Expr:
        return pl.when(base > 0).then(value / base)

    def average(name: str) -> pl.Expr:
        return pl.mean_horizontal(name, f"{name}_year_ago")

    revenue, net_income = pl.col("revenue"), pl.col("net_income")
    return (
        base.join(year_ago, on=PERIOD, how="left")
        .with_columns(
            gross_margin=ratio(pl.col("gross_profit"), revenue),
            ebitda_margin=ratio(pl.col("ebitda"), revenue),
            ebit_margin=ratio(pl.col("ebit"), revenue),
            net_margin=ratio(net_income, revenue),
            effective_tax_rate=ratio(-pl.col("income_tax"), pl.col("ebt")),
            roa=ratio(net_income, average("total_assets")),
            roe=ratio(net_income, average("equity")),
            roic=ratio(pl.col("ebit") * (1 - tax_rate), average("invested_capital")),
            net_debt_to_ebitda=ratio(pl.col("net_debt"), pl.col("ebitda")),
        )
        .select(*PERIOD, "is_annual", *INDICATORS)
    )
