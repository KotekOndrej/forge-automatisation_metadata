# Microsoft Fabric notebook source

import sys
from typing import Optional

# Try to import opencensus, but make it optional for Fabric compatibility
try:
    from opencensus.ext.azure.log_exporter import AzureLogHandler
    OPENCENSUS_AVAILABLE = True
except ImportError:
    OPENCENSUS_AVAILABLE = False
    print("Warning: opencensus not available. Using standard logging only.")

LOGGER_NAME = "framework"
class MetricsHolder:
    """Class that creates and manipulates meters.
        TBD depending on chosen metrics solution
    """

    def __init__(self, connection_string: str, meter_name: str = "framework-metrics"):
        """Constructor

        Args:
            connection_string (str): Application Insights connection string
            meter_name (str, optional): Name of the meter. Defaults to "framework-metrics".

        """

        pass

    def flush(self):
        """Send all metrics"""
        pass

    def __del__(self):
        self.flush()

    def up_successfull(self):
        """ Note one sucessful tranformation"""
        pass

    def up_failed(self):
        """ Note one failed tranformation"""
        pass


class DummyMetricsProvider:
    """Dummy class equal to NOP"""

    def up_successfull(self):
        pass

    def up_failed(self):
        pass

    def flush(self):
        pass


def set_up_logging(connection_string: Optional[str] = None):
    """Legacy function - logging is now handled with print() statements"""
    print("Note: set_up_logging is deprecated. Framework now uses print() statements for output.")
