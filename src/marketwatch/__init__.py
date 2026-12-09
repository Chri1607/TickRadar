"""Market surveillance and anomaly detection platform.

The package is a modular monolith: one installable codebase, with each
subpackage owning a single pipeline responsibility. Milestone 01 publishes
that layout and the distribution version. It does not collect data, train
models, or serve an API.
"""

from importlib.metadata import version

__version__ = version("marketwatch")

__all__ = ["__version__"]
