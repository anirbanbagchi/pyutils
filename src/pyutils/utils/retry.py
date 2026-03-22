"""
Exponential backoff retry decorator for database operations.

Used internally on connector.connect() calls to handle transient network
failures common in cloud environments (brief DNS hiccups, cluster scaling, etc.).

Usage:
    from pyutils.utils.retry import with_retry

    @with_retry(max_attempts=3, exceptions=(pyodbc.OperationalError,))
    def connect(self):
        ...
"""

import functools
import logging
import time
from typing import Any, Callable, Optional, Tuple, Type, TypeVar

logger = logging.getLogger(__name__)

F = TypeVar("F", bound=Callable[..., Any])


def with_retry(
    max_attempts: int = 3,
    backoff_base: float = 1.0,
    backoff_multiplier: float = 2.0,
    max_backoff: float = 30.0,
    exceptions: Tuple[Type[Exception], ...] = (Exception,),
) -> Callable[[F], F]:
    """
    Decorator that retries the wrapped function with exponential backoff.

    Args:
        max_attempts: Total number of attempts (including the first).
        backoff_base: Initial wait time in seconds before the first retry.
        backoff_multiplier: Multiplier applied to wait time after each failure.
        max_backoff: Maximum wait time in seconds between retries.
        exceptions: Tuple of exception types that trigger a retry.
                    Any other exception propagates immediately.

    Returns:
        Decorated function.

    Example:
        @with_retry(max_attempts=3, exceptions=(OperationalError,))
        def connect(self):
            self._connection = pyodbc.connect(conn_str)
    """

    def decorator(fn: F) -> F:
        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            delay = backoff_base
            for attempt in range(1, max_attempts + 1):
                try:
                    return fn(*args, **kwargs)
                except exceptions as exc:
                    if attempt == max_attempts:
                        logger.error(
                            "%s failed after %d attempts: %s",
                            fn.__qualname__,
                            max_attempts,
                            exc,
                        )
                        raise
                    logger.warning(
                        "%s failed (attempt %d/%d): %s. Retrying in %.1fs...",
                        fn.__qualname__,
                        attempt,
                        max_attempts,
                        exc,
                        delay,
                    )
                    time.sleep(delay)
                    delay = min(delay * backoff_multiplier, max_backoff)

        return wrapper  # type: ignore[return-value]

    return decorator
