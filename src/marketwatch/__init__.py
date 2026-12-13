"""Market surveillance and anomaly detection platform.

The package is a modular monolith: one installable codebase, with each
subpackage owning a single pipeline responsibility. Historical Coinbase
candles and the live trade feed are available from ``marketwatch.ingestion``.
Live trade aggregation is available from ``marketwatch.aggregation``.
Models and the HTTP API are not implemented yet.
"""

from importlib.metadata import version

__version__ = version("marketwatch")

__all__ = ["__version__"]
