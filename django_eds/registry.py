import asyncio
import functools
import inspect
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, Type, Union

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
            cls._instance._event_middlewares = {} # event_name -> [middlewares]
            cls._instance._active_clients: Dict[str, Any] = {} # socket_id -> ClientModel
            cls._instance._user_to_clients: Dict[Any, Set[str]] = {} # user_id -> {socket_id, ...}
        return cls._instance

    def _track_client_connected(self, client):
        self._active_clients[client.clientId] = client
        if client.user and client.user.is_authenticated:
            user_id = client.user.pk
            if user_id not in self._user_to_clients:
                self._user_to_clients[user_id] = set()
            self._user_to_clients[user_id].add(client.clientId)

    def _track_client_disconnected(self, client):
        if client.clientId in self._active_clients:
            del self._active_clients[client.clientId]
        if client.user and client.user.is_authenticated:
            user_id = client.user.pk
            if user_id in self._user_to_clients:
                self._user_to_clients[user_id].discard(client.clientId)
                if not self._user_to_clients[user_id]:
                    del self._user_to_clients[user_id]

    def get_clients_by_user(self, user):
        """
        Get all active ClientModel instances for a specific user.
        """
        user_id = user.pk if hasattr(user, 'pk') else user
        client_ids = self._user_to_clients.get(user_id, set())
        return [self._active_clients[cid] for cid in client_ids if cid in self._active_clients]

    def get_client_by_id(self, client_id: str):
        """
        Get a specific ClientModel by its unique clientId.
        """
        return self._active_clients.get(client_id)

    def register(self, event_name: str, schema: Optional[Type[BaseModel]] = None, middlewares: Optional[List[Callable]] = None):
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
            
            if middlewares:
                if event_name not in self._event_middlewares:
                    self._event_middlewares[event_name] = []
                self._event_middlewares[event_name].extend(middlewares)

            self._handlers[event_name] = {
                "func": func,
                "schema": schema
            }
            return func
        return decorator

    def middleware(self):
        """
        Decorator to register a global middleware (hook).
        Middlewares run before every handler.
        """
        def decorator(func: Callable):
            if not inspect.iscoroutinefunction(func):
                raise TypeError("Global middleware must be an async function.")
            self._middlewares.append(func)
            return func
        return decorator

    def middleware_for(self, *event_names: Union[str, List[str], Tuple[str, ...]]):
        """
        Decorator to register a middleware for one or more specific events.
        Usage:
            @eds.middleware_for("chat:msg", "chat:join")
            @eds.middleware_for(["event1", "event2"])
            async def check_permissions(client, event, params):
                ...
        """
        # Flatten input in case lists/tuples were passed
        resolved_names = []
        for item in event_names:
            if isinstance(item, (list, tuple)):
                resolved_names.extend(item)
            else:
                resolved_names.append(item)

        def decorator(func: Callable):
            if not inspect.iscoroutinefunction(func):
                raise TypeError("Event middleware must be an async function.")
            for name in resolved_names:
                if name not in self._event_middlewares:
                    self._event_middlewares[name] = []
                self._event_middlewares[name].append(func)
            return func
        return decorator

    async def dispatch(self, client: Any, event: str, params: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Dispatch an event to its registered handler after passing through middlewares.
        """
        # 1. Run Global Middlewares
        for mw in self._middlewares:
            result = await mw(client, event, params)
            if result is False:
                return {"error": "Global middleware rejected the request", "event": event}

        # 2. Run Event-Specific Middlewares
        event_mws = self._event_middlewares.get(event, [])
        for mw in event_mws:
            result = await mw(client, event, params)
            if result is False:
                return {"error": f"Event middleware '{mw.__name__}' rejected the request", "event": event}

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

    async def emit_to_channel(self, channel_id: str, event: str, data: Dict[str, Any], msg_id: Optional[str] = None):
        """
        Public method to trigger an event to an entire channel (group) from anywhere.
        """
        from channels.layers import get_channel_layer
        channel_layer = get_channel_layer()
        if channel_layer:
            import time
            await channel_layer.group_send(
                channel_id,
                {
                    "type": "eds.message",
                    "payload": {
                        "event": event,
                        "data": data,
                        "channelId": channel_id,
                        "msgId": msg_id or f"srv-{int(time.time() * 1000)}"
                    }
                }
            )

    async def emit_to_user(self, user, event: str, data: Dict[str, Any], msg_id: Optional[str] = None):
        """
        Public method to trigger an event to all connected devices/sockets of a specific user.
        """
        clients = self.get_clients_by_user(user)
        for client in clients:
            await client.send(event, data, msgId=msg_id)


# Singleton instance
eds = EDSRegistry()
