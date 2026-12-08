"""萎凋槽推荐特征帧打包与批不变性对齐子包。"""

from .contracts import PackedFeatureFrame, TroughFeatureBundle
from .service import TroughBatchPackService

__all__ = [
    "PackedFeatureFrame",
    "TroughBatchPackService",
    "TroughFeatureBundle",
]
