"""
Unit tests for the with_retry decorator.
"""

import pytest
from unittest.mock import MagicMock, patch

from pyutils.utils.retry import with_retry


class TestWithRetry:
    def test_succeeds_on_first_attempt(self):
        mock_fn = MagicMock(return_value="ok")

        @with_retry(max_attempts=3)
        def fn():
            return mock_fn()

        result = fn()
        assert result == "ok"
        assert mock_fn.call_count == 1

    def test_retries_on_exception_and_succeeds(self):
        results = [ValueError("fail"), ValueError("fail"), "success"]
        call_count = 0

        @with_retry(max_attempts=3, backoff_base=0.01, exceptions=(ValueError,))
        def fn():
            nonlocal call_count
            val = results[call_count]
            call_count += 1
            if isinstance(val, Exception):
                raise val
            return val

        result = fn()
        assert result == "success"
        assert call_count == 3

    def test_raises_after_max_attempts(self):
        @with_retry(max_attempts=3, backoff_base=0.01, exceptions=(ValueError,))
        def fn():
            raise ValueError("always fails")

        with pytest.raises(ValueError, match="always fails"):
            fn()

    def test_does_not_retry_unexpected_exceptions(self):
        call_count = 0

        @with_retry(max_attempts=3, backoff_base=0.01, exceptions=(ValueError,))
        def fn():
            nonlocal call_count
            call_count += 1
            raise TypeError("unexpected type error")

        with pytest.raises(TypeError):
            fn()
        assert call_count == 1  # not retried

    @patch("pyutils.utils.retry.time.sleep")
    def test_applies_exponential_backoff(self, mock_sleep):
        attempts = 0

        @with_retry(max_attempts=3, backoff_base=1.0, backoff_multiplier=2.0, exceptions=(IOError,))
        def fn():
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise IOError("transient")
            return "ok"

        fn()
        # First retry: sleep(1.0), second retry: sleep(2.0)
        assert mock_sleep.call_count == 2
        mock_sleep.assert_any_call(1.0)
        mock_sleep.assert_any_call(2.0)
