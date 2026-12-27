"""Tests with small statements, that don't need the published data."""

from datetime import date

import polars as pl
import pytest

from finlogic import _metrics

END, YEAR_AGO = date(2025, 12, 31), date(2024, 12, 31)

COMPANY = [
    ("1", "Ativo Total", 1_000.0),
    ("1.01", "Ativo Circulante", 400.0),
    ("1.01.01", "Caixa e Equivalentes de Caixa", 50.0),
    ("2.01", "Passivo Circulante", 300.0),
    ("2.01.04", "Empréstimos e Financiamentos", 100.0),
    ("2.02.01", "Empréstimos e Financiamentos", 150.0),
    ("2.03", "Patrimônio Líquido Consolidado", 300.0),
    ("3.01", "Receita de Venda de Bens e/ou Serviços", 800.0),
    ("3.05", "Resultado Antes do Resultado Financeiro e dos Tributos", 200.0),
    ("3.07", "Resultado Antes dos Tributos sobre o Lucro", 150.0),
    ("3.08", "Imposto de Renda e Contribuição Social sobre o Lucro", -50.0),
    ("3.11", "Lucro/Prejuízo Consolidado do Período", 100.0),
    ("6.01.01.04", "Provisões relacionadas a Brumadinho", 999.0),
    ("7.04.01", "Depreciação, Amortização e Exaustão", -40.0),
]
BANK = [
    ("1", "Ativo Total", 1_000.0),
    ("1.01", "Caixa e Equivalentes de Caixa", 70.0),
    ("2.01.04", "Provisões Técnicas", 100.0),
    ("2.03", "Provisões", 20.0),
    ("2.08", "Patrimônio Líquido Consolidado", 200.0),
    ("3.01", "Receitas da Intermediação Financeira", 500.0),
    ("3.05", "Resultado Antes dos Tributos sobre o Lucro", 60.0),
    ("3.07", "Resultado Líquido das Operações Continuadas", 45.0),
    ("3.09", "Lucro/Prejuízo Consolidado do Período", 44.0),
]


def statements(rows: list[tuple[str, str, float]], end: date = END) -> pl.LazyFrame:
    df = pl.LazyFrame(rows, schema=["code", "account_pt", "value"], orient="row")
    return df.with_columns(
        cvm_id=1, is_consolidated=True, is_annual=True, is_standard=True, period_end=end
    )


def calculate(df: pl.LazyFrame, **options: float) -> dict:
    result = _metrics.calculate(df, **options).filter(period_end=END).collect()
    return result.row(0, named=True)


def test_depreciation_comes_from_the_value_added_statement():
    result = calculate(statements(COMPANY))
    assert result["depreciation_amortization"] == pytest.approx(40)
    assert result["ebitda"] == pytest.approx(240)


def test_missing_balances_are_zero_in_the_general_chart_of_accounts():
    result = calculate(statements(COMPANY))
    assert result["cash"] == pytest.approx(50)  # There are no financial investments
    assert result["net_debt"] == pytest.approx(200)
    assert result["invested_capital"] == pytest.approx(500)


def test_bank_accounts_are_found_by_name():
    result = calculate(statements(BANK))
    assert result["equity"] == pytest.approx(200)
    assert result["ebt"] == pytest.approx(60)
    assert result["net_income"] == pytest.approx(44)


def test_indicators_that_dont_apply_to_banks_are_null():
    result = calculate(statements(BANK))
    for name in ("ebit", "ebitda", "debt", "working_capital", "roic"):
        assert result[name] is None


def test_bank_with_current_assets_has_no_debt():
    """Banks have current assets in the chart used in separate statements."""
    rows = [row for row in BANK if row[0] != "1.01"]
    result = calculate(statements([*rows, ("1.01", "Ativo Circulante", 500.0)]))
    assert result["current_assets"] == pytest.approx(500)
    assert result["debt"] is None


def test_returns_use_average_balances():
    year_ago = statements([("2.03", "Patrimônio Líquido Consolidado", 100.0)], YEAR_AGO)
    result = calculate(pl.concat([statements(COMPANY), year_ago]))
    assert result["roe"] == pytest.approx(100 / ((300 + 100) / 2))


def test_tax_rate_only_changes_roic():
    default, exempt = (
        calculate(statements(COMPANY), tax_rate=rate) for rate in (0.34, 0.0)
    )
    assert default.pop("roic") == pytest.approx(200 * 0.66 / 500)
    assert exempt.pop("roic") == pytest.approx(200 / 500)
    assert default == exempt


def test_ratios_are_null_without_a_positive_base():
    rows = [row for row in COMPANY if row[0] not in {"2.03", "3.01"}]
    result = calculate(
        statements([*rows, ("2.03", "Patrimônio Líquido Consolidado", -10.0)])
    )
    assert result["net_margin"] is None
    assert result["roe"] is None


def test_invalid_tax_rate():
    with pytest.raises(ValueError, match="tax_rate"):
        _metrics.calculate(statements(COMPANY), tax_rate=34)
