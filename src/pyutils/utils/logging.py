"""
Library logging setup.

pyutils-de uses Python's standard logging module with a NullHandler so that
library users control where log output goes. Notebooks on Databricks can
configure logging with:

    import logging
    logging.getLogger("pyutils").setLevel(logging.DEBUG)
    logging.basicConfig()  # or use your preferred handler
"""

import logging


def get_logger(name: str) -> logging.Logger:
    """
    Return a logger for the given name under the pyutils namespace.

    Args:
        name: Logger name (typically __name__ of the calling module).

    Returns:
        A logging.Logger instance.
    """
    return logging.getLogger(name)


# Install a NullHandler at the library root to prevent "No handlers could be
# found for logger 'pyutils'" warnings when the application hasn't configured
# logging. Per Python logging best practice for libraries.
logging.getLogger("pyutils").addHandler(logging.NullHandler())
