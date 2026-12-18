"""What a refused request is, apart from how it was refused.

An error that also derives :class:`RequestRejected` says the request itself cannot be answered (it is invalid,
or asks what this core or backend does not express): the same request fails the same way on a healthy
backend. Runtime health accounting (the circuit breaker) must never count it as a backend failure, or one
caller's invalid requests would refuse every other caller's valid ones.
"""

from __future__ import annotations

__all__ = ["RequestRejected"]


class RequestRejected(Exception):
    """Marker base: a deterministic refusal of the request, never evidence of an unhealthy backend."""
