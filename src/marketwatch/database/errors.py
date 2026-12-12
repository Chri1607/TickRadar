"""Database errors for historical candle persistence."""


class DatabaseError(Exception):
    """Base error for database configuration and persistence."""


class DatabaseConfigError(DatabaseError):
    """Database settings are missing or unusable."""


class PersistenceError(DatabaseError):
    """A candle batch could not be stored."""


class CandleConflictError(DatabaseError):
    """An existing candle has the same identity and different values.

    The identity is market, granularity, and bucket timestamp. Identical
    rows are left in place. Different rows are not overwritten, and the
    transaction that tried to write them is rolled back.
    """
