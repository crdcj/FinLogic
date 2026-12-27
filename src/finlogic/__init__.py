"""Financial statements and indicators of the companies listed in Brazil."""

from importlib.metadata import version

from finlogic._datasets import refresh
from finlogic._queries import accounts, companies, indicators
from finlogic.company import Company

__version__ = version("finlogic")

__all__ = ["Company", "accounts", "companies", "indicators", "refresh"]


def __dir__() -> list[str]:
    return [*__all__, "__version__"]
