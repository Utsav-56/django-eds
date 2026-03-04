import asyncio
import functools
import inspect
from typing import Any, Callable, Dict, List, Optional, Type, Union

try:
    from pydantic import BaseModel, ValidationError
except ImportError:
    BaseModel = None


class EDSRegistry:
    """
    Central registry for event handlers and middlewares.
    Singleton pattern ensures global access.
    """
    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(EDSRegistry, cls).__new__(cls)
            cls._instance._handlers = {}
            cls._instance._middlewares = []
        return cls._instance

    def register(self, event_name: str, schema: Optional[Type[BaseModel]] = None):
        """
        Decorator to register an event handler.
        Usage:
            @eds.register("chat:message", schema=MessageSchema)
            async def handle_message(client, params):
                ...
        """
        def decorator(func: Callable):
            if not inspect.iscoroutinefunction(func):
                raise TypeError(f"Handler for '{event_name}' must be an async function.")
            
            self._handlers[event_name] = {
                "func": func,
                "schema": schema
            }
            return func
        return decorator

    def middleware(self):
        """
        Decorator to register a middleware (hook).
        Middlewares run before the handler.
        Usage:
            @eds.middleware()
            async def auth_middleware(client, event, params):
                if not client.user.is_authenticated:
                    return False  # Abort
                return True
        """
        def decorator(func: Callable):
            if not inspect.iscoroutinefunction(func):
                raise TypeError("Middleware must be an async function.")
            self._middlewares.append(func)
            return func
        return decorator

    async def dispatch(self, client: Any, event: str, params: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Dispatch an event to its registered handler after passing through middlewares.
        """
        # 1. Run Middlewares
        for mw in self._middlewares:
            result = await mw(client, event, params)
            if result is False:
                return {"error": "Middleware rejected the request", "event": event}

        # 2. Lookup Handler
        handler_data = self._handlers.get(event)
        if not handler_data:
            return None  # Signal to consumer to call onUnknownEvent

        func = handler_data["func"]
        schema = handler_data["schema"]

        # 3. Validation (Optional Pydantic support)
        if schema and BaseModel:
            try:
                # Validate and get the validated model or dict
                validated_params = schema(**params)
                params = validated_params
            except Exception as e:
                return {"error": str(e), "event": event, "type": "validation_error"}

        # 4. Execute Handler
        try:
            result = await func(client, params)
            return result if result is not None else {}
        except Exception as e:
            return {"error": str(e), "event": event, "type": "handler_error"}


# Singleton instance
eds = EDSRegistry()
