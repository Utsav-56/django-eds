# django-eds-channel (Event Driven Socket Channel)

A high-performance "Plug-and-Play" WebSocket abstraction for Django Channels that implements a pure **Event-Dispatcher pattern**.

## 🚀 Key Features
- **Pure Event-Driven:** No more manual `receive()` logic. Register callbacks for specific events.
- **Protocol Enforced:** Strict JSON structure for consistent communication.
- **Stateful Clients:** High-level `ClientModel` to manage user state and messaging.
- **Channel/Room Management:** Built-in Redis-backed room logic with idle timeouts.
- **Async-First:** Built from the ground up for `asyncio` and `database_sync_to_async`.
- **Validation:** Optional Pydantic support for type-safe event parameters.

---

## 📦 Installation

```bash
pip install django-eds  # Assuming this package is in your path
pip install channels[redis] pydantic  # Recommended dependencies
```

---

## 🛠️ Configuration

### 1. `settings.py`
Add `channels` to your `INSTALLED_APPS` and configure the `CHANNEL_LAYERS`.

```python
INSTALLED_APPS = [
    ...,
    'channels',
    'django_eds',
]

ASGI_APPLICATION = 'myproject.asgi.application'

CHANNEL_LAYERS = {
    'default': {
        'BACKEND': 'channels_redis.core.RedisChannelLayer',
        'CONFIG': {
            "hosts": [("127.0.0.1", 6379)],
        },
    },
}
```

### 2. `asgi.py`
Set up the routing to use `EDSConsumer`.

```python
import os
from django.core.asgi import get_asgi_application
from channels.routing import ProtocolTypeRouter, URLRouter
from channels.auth import AuthMiddlewareStack
from django.urls import path
from django_eds.consumer import EDSConsumer

os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'myproject.settings')

application = ProtocolTypeRouter({
    "http": get_asgi_application(),
    "websocket": AuthMiddlewareStack(
        URLRouter([
            path("ws/eds/", EDSConsumer.as_asgi()),
        ])
    ),
})
```

---

## 📖 API Reference

### Event Registration (`EDS`)
The `eds` instance is a singleton used to register handlers and middlewares.

```python
from django_eds.registry import eds
from pydantic import BaseModel

class ChatMessage(BaseModel):
    text: str
    room: str

@eds.register("chat:msg", schema=ChatMessage)
async def handle_chat(client, params: ChatMessage):
    # 'params' is a validated Pydantic model
    await client.send("chat:ack", {"status": "delivered"})
```

### Middlewares (Hooks)
Middlewares run before every handler. Return `False` to abort execution.

```python
@eds.middleware()
async def auth_check(client, event, params):
    if not client.user.is_authenticated:
        await client.send("error", {"msg": "Unauthorized"})
        return False
    return True
```

### Client Model (`ClientModel`)
Accessible as `client` in handlers.
- `client.clientId`: Unique ID for the connection.
- `client.user`: The Django user object.
- `await client.send(event, data, msgId)`: Send a message to this client only.
- `await client.join(channel_id)`: Join a room.
- `await client.leave(channel_id)`: Leave a room.

### Channel Manager (`EDSManager`)
Handles lifecycle events and timeouts.

```python
from django_eds.manager import manager

@manager.onJoin
async def on_user_joined(client, channel_id):
    print(f"User {client.user} joined {channel_id}")

@manager.onLeft
async def on_user_left(client, channel_id):
    print(f"User {client.user} left {channel_id}")
```

---

## 📡 Data Protocol

### Incoming Packet
```json
{
  "event": "chat:send",
  "params": { "text": "Hello world" },
  "channel": "room_1",
  "broadcast": true,
  "msgId": "unique-client-id-123"
}
```

### Outgoing Packet
```json
{
  "event": "chat:send:ack",
  "data": { "status": "ok" },
  "channelId": "room_1",
  "msgId": "unique-client-id-123"
}
```

---

## 📱 Client SDK (Dart/Flutter)

The client implementation is located in the `client_example/` directory.

### Reconnection Logic
The `EDSClient` includes a robust reconnection mechanism:
- If a connection is lost, it transitions to a `reconnecting` state.
- It attempts to reconnect after a configurable `reconnectInterval` (default 5s).
- It uses a `shouldReconnect` flag to prevent infinite loops when a user explicitly disconnects.

### Quick Start (Dart)

```dart
// 1. Initialize the service
final eds = EDSService(baseUrl: 'ws://your-server/ws/eds/');

// 2. Register for events
eds.register('chat:message', (data) {
  print('Received: ${data['text']}');
});

// 3. Connect and Join
await eds.connect();
eds.joinChannel('lobby');

// 4. Emit Events
eds.emit('chat:send', params: {'text': 'Hello!'});
```
