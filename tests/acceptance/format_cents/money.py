"""Disposable pilot fixture used by the daemon acceptance run."""


def format_cents(value: int) -> str:
    """Format an integer number of cents without floating point rounding."""
    sign = "-" if value < 0 else ""
    absolute = abs(value)
    return f"{sign}{absolute // 100}.{absolute % 100:02d}"
