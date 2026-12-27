"""Tests of the public API with the published data."""

from datetime import date

import polars as pl
import pytest

import finlogic as fl


@pytest.fixture(scope="module")
def petrobras() -> fl.Company:
    return fl.Company("PETR4", unit="billion")


def value(statement: pl.DataFrame, code: str, period: str) -> float:
    return statement.row(by_predicate=pl.col("code") == code, named=True)[period]


def indicator(df: pl.DataFrame, name: str, period: str) -> float:
    is_period = pl.col("period_end") == date.fromisoformat(period)
    return df.row(by_predicate=is_period, named=True)[name]


@pytest.mark.parametrize(
    "identifier",
    ["PETR4", "petr3", 9512, "9512", "33.000.167/0001-01", "33000167000101"],
)
def test_company_identifiers(identifier):
    company = fl.Company(identifier)
    assert company.cvm_id == 9512
    assert company.name == "PETROLEO BRASILEIRO S.A. PETROBRAS"


def test_unknown_company():
    with pytest.raises(KeyError, match="XXXX3"):
        fl.Company("XXXX3")


def test_renamed_company_has_its_latest_name():
    # Formerly CENTRAIS ELET BRAS S.A. - ELETROBRAS
    assert fl.Company(2437).name == "AXIA ENERGIA S.A."


def test_statement_values(petrobras):
    assets = petrobras.balance_sheet(years=30, level=1)
    assert value(assets, "1", "2009-12-31") == pytest.approx(350.419, abs=5e-4)
    assert value(assets, "1", "2015-12-31") == pytest.approx(900.135, abs=5e-4)
    assert value(assets, "1", "2020-12-31") == pytest.approx(987.419, abs=5e-4)


def test_indicator_values(petrobras):
    result = petrobras.indicators(years=30)
    assert indicator(result, "revenue", "2009-12-31") == pytest.approx(
        182.8338, abs=5e-5
    )
    assert indicator(result, "debt", "2015-12-31") == pytest.approx(493.0230, abs=5e-5)
    assert indicator(result, "roic", "2021-12-31") == pytest.approx(0.2149, abs=5e-5)

    separate = fl.Company("PETR4", unit="billion", consolidated=False)
    result = separate.indicators(years=30)
    assert indicator(result, "revenue", "2009-12-31") == pytest.approx(
        134.0339, abs=5e-5
    )
    assert indicator(result, "debt", "2015-12-31") == pytest.approx(305.3460, abs=5e-5)
    assert indicator(result, "roic", "2021-12-31") == pytest.approx(0.1512, abs=5e-5)


def test_ebitda_uses_the_real_depreciation():
    """Vale has other adjustments in the account that Petrobras uses for it."""
    result = fl.Company("VALE3", unit="billion").indicators(years=30)
    assert indicator(result, "ebitda", "2025-12-31") == pytest.approx(49.3, abs=0.5)


def test_statement_periods(petrobras):
    annual = petrobras.income_statement(years=2, level=2).columns[2:]
    assert len(annual) in {2, 3}  # There's also the latest quarter, if it's newer
    assert annual == sorted(annual)
    assert len(petrobras.income_statement(years=2, quarterly=True).columns[2:]) == 8


def test_statement_level_and_language(petrobras):
    english = petrobras.balance_sheet(years=1, level=1)
    assert english.rows_by_key("code").keys() == {"1", "2"}
    assert english["account"][0] == "Total Assets"
    portuguese = fl.Company("PETR4", language="pt").balance_sheet(years=1, level=1)
    assert portuguese["account"][0] == "Ativo Total"


def test_unit_doesnt_change_eps(petrobras):
    raw = fl.Company("PETR4", unit="unit").indicators(years=1)
    period = str(raw["period_end"][0])
    result = petrobras.indicators(years=1)
    assert indicator(raw, "eps", period) == indicator(result, "eps", period)
    assert indicator(raw, "revenue", period) == pytest.approx(
        indicator(result, "revenue", period) * 1e9
    )


def test_separate_statements_are_used_without_consolidated_income():
    """TIM's consolidated statements don't cover twelve months."""
    tim = fl.Company("TIMS3")
    assert not tim.is_consolidated
    assert indicator(tim.indicators(), "revenue", "2025-12-31") > 20_000


def test_companies_search():
    assert fl.companies("petrobras")["cvm_id"].to_list() == [9512]
    assert fl.companies("PETR3")["cvm_id"].to_list() == [9512]
    assert "BRADSAÚDE S.A." in fl.companies("bradsaude")["name"]
    assert fl.companies("banks")["segment"].unique().to_list() == ["banks"]
    assert fl.companies("no such company").is_empty()


def test_indicators_of_all_companies():
    df = fl.indicators()
    assert df["cvm_id"].is_unique().all()
    assert df.height > 150
    assert df["ticker"].null_count() == 0
    bank = df.row(by_predicate=pl.col("ticker") == "ITUB4", named=True)
    assert bank["ebitda"] is None
    assert bank["net_income"] > 0
    # Santander uses different charts of accounts in annual and quarterly filings
    assert df.filter(ticker="SANB11")["net_income"].item() > 0


def test_indicators_options():
    everyone = fl.indicators(min_volume=None)
    assert everyone.height > fl.indicators().height
    assert everyone["ticker"].null_count() > 0
    assert not fl.indicators(consolidated=False)["is_consolidated"].any()
    history = fl.indicators(history=True).filter(ticker="PETR4")
    assert history["period_end"].is_sorted()
    assert history["period_end"][0] == date(2009, 12, 31)


def test_company_and_market_indicators_match(petrobras):
    row = fl.indicators(unit="billion").row(
        by_predicate=pl.col("ticker") == "PETR4", named=True
    )
    single = petrobras.indicators()
    period = str(row["period_end"])
    for name in ("revenue", "ebitda", "roe", "roic"):
        assert indicator(single, name, period) == pytest.approx(row[name])


def test_accounts_schema():
    """The columns are part of the public API."""
    df = fl.accounts()
    assert isinstance(df, pl.LazyFrame)
    assert df.collect_schema().names() == [
        "cvm_id",
        "is_consolidated",
        "period_end",
        "is_annual",
        "code",
        "account",
        "account_pt",
        "is_standard",
        "value",
    ]


@pytest.mark.parametrize(
    "options", [{"unit": "m"}, {"language": "english"}, {"tax_rate": 34}]
)
def test_invalid_company_options(options):
    with pytest.raises(ValueError, match=next(iter(options))):
        fl.Company("PETR4", **options).indicators()
