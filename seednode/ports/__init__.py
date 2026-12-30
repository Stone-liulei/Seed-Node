"""External adapter contracts."""

from .capability import Capability, CapabilityCall, CapabilityResult
from .model import ModelAdapter, ModelMessage, ModelRequest, ModelResponse

__all__ = [
    "Capability",
    "CapabilityCall",
    "CapabilityResult",
    "ModelAdapter",
    "ModelMessage",
    "ModelRequest",
    "ModelResponse",
]
