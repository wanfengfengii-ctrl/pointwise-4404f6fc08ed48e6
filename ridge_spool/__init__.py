"""ridge_spool：波形摘要离线计量派发的崩溃安全本地存储。"""

from .store import Store, StoreError, open_store

__all__ = ["open_store", "Store", "StoreError"]
__version__ = "1.0.0"
