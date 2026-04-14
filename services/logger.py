# --- services/logger.py ---

import logging

from rich.console import Console
from rich.logging import RichHandler

from config import CONFIG

# Get the logging level from env/CONFIG
log_level = getattr(logging, CONFIG["LOG_LEVEL"])

ECHO = logging.getLogger("testapp")
ECHO.setLevel(log_level)

if not ECHO.handlers:
    # Create an explicit Console instance
    # force_terminal=True ensures it writes bytes immediately even if piped
    # soft_wrap=True prevents it from doing expensive math to wrap huge JSON lines
    console = Console(force_terminal=True, stderr=True, soft_wrap=True)

    handler = RichHandler(
        console=console,
        markup=True,
        rich_tracebacks=True,
        show_time=True,
        show_level=True,
        show_path=False
    )

    handler.setLevel(log_level)

    formatter = logging.Formatter("%(message)s")
    handler.setFormatter(formatter)
    ECHO.addHandler(handler)