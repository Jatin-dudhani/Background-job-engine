"""Decorator-based handler registry for job processing dispatch."""

from collections.abc import Callable
from typing import Any

_handler_registry: dict[str, Callable] = {}


def job(name: str | None = None):
    def decorator(func: Callable) -> Callable:
        handler_name = name or func.__name__
        _handler_registry[handler_name] = func
        return func
    return decorator


def get_handler(name: str) -> Callable | None:
    return _handler_registry.get(name)


def dispatch(handler_name: str, args: list[Any], kwargs: dict[str, Any]) -> Any:
    handler = get_handler(handler_name)
    if handler is None:
        raise ValueError(f"No handler registered for '{handler_name}'")
    return handler(*args, **kwargs)


def list_handlers() -> dict[str, Callable]:
    return dict(_handler_registry)
