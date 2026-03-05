# Django EDS (Event Driven Sockets) Handbook

Welcome to the definitive guide for `django-eds`. Whether you are building a real-time chat, a live dashboard, or a complex collaborative tool, this handbook will teach you how to master event-driven WebSockets in Django without the headache of manual message handling.

---

## Table of Contents
1. [What is EDS?](#-what-is-eds)
2. [Core Concepts for Django Developers](#-core-concepts-for-django-developers)
3. [Installation & Setup](#-installation--setup)
4. [The Data Protocol (Packets)](#-the-data-protocol-packets)
5. [The Brain: Event Handlers](#-the-brain-event-handlers)
6. [The Identity: ClientModel](#-the-identity-clientmodel)
7. [The Gatekeeper: Middleware](#-the-gatekeeper-middleware)
8. [The Lifecycle: EDSManager](#-the-lifecycle-edsmanager)
9. [Summary Checklist](#-summary-checklist)

---

## What is EDS?

Historically, working with WebSockets in Django meant using **Django Channels**. Channels is powerful, but it's low-level. You have to manually receive JSON, parse strings, write endless `if/else` blocks to route events, and handle broadcasting yourself.

**EDS (Event Driven Sockets)** changes that. It implements the **Event-Dispatcher Pattern**—the same pattern you might know from JavaScript or Vue/React. Instead of writing a big "receive" function, you simply **register handlers** for specific event names.

**Why use EDS?**
- **Structured:** Your code is modular. One handler per event.
- **Stateful:** Every connection is wrapped in a `ClientModel` that remembers who the user is and what rooms they are in.
- **Validated:** Use Pydantic to ensure incoming data is exactly what you expect. No more `KeyError` in production.

---

## Core Concepts for Django Developers

If you've never touched WebSockets or Channels, here are the three things you need to know:

1.  **ASGI**: Standard Django uses WSGI, which is synchronous (one request at a time). WebSockets require **ASGI** (Asynchronous Server Gateway Interface), which allows Django to keep thousands of connections open simultaneously without blocking.
2.  **The Consumer**: Think of this as a "View" for WebSockets. The `EDSConsumer` is the entry point for every connection. It stays alive as long as the user is connected.
3.  **Channel Layers**: This is Django's way of communicating between different server instances. If "User A" is on Server 1 and "User B" is on Server 2, the Channel Layer (usually backed by Redis) allows them to talk to each other.

---

## Installation & Setup

### 1. Install Dependencies
EDS requires `channels` and `pydantic`.
```bash
pip install django-eds channels[redis] pydantic
```

### 2. Configure `settings.py`
Add the necessary apps and tell Django to use the ASGI application.

```python
INSTALLED_APPS = [
    'daphne',       # Required for ASGI
    'channels',     # The base engine
    'django_eds',   # The event dispatcher
    ...
]

ASGI_APPLICATION = 'your_project.asgi.application'

# Configuration for communication between workers
CHANNEL_LAYERS = {
    'default': {
        'BACKEND': 'channels_redis.core.RedisChannelLayer',
        'CONFIG': { "hosts": [("127.0.0.1", 6379)] },
    },
}
```

### 3. Create `asgi.py`
This file is the router for your server. It decides if an incoming request is a normal HTTP request or a WebSocket upgrade.

```python
import os
from django.core.asgi import get_asgi_application
from channels.routing import ProtocolTypeRouter, URLRouter
from channels.auth import AuthMiddlewareStack
from django_eds.consumer import EDSConsumer
from django.urls import path

os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'your_project.settings')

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

## The Data Protocol (Packets)

EDS enforces a strict JSON protocol. This ensures that your frontend and backend always speak the same language.

### Incoming Packet (Client -> Server)
When the client sends a message, it **must** follow this structure:

| Field | Type | Description | Required |
| :--- | :--- | :--- | :--- |
| `event` | String | The name of the event handler to trigger (e.g., `"chat:msg"`) | **Yes** |
| `params` | Object | The data payload to send to the handler. | No |
| `msgId` | String | A unique ID for this message. If provided, the server will include it in the response (Acknowledgment). | No |
| `broadcast` | Boolean| If `true`, the result of the handler is automatically sent to the `channel`. | No |
| `channel` | String | The room/group to broadcast to. | Required if `broadcast` is `true` |

### Outgoing Packet (Server -> Client)
Every message sent by the server (including Acks) follows this structure:

| Field | Type | Description |
| :--- | :--- | :--- |
| `event` | String | The name of the event. Success responses are named `<original_event>:ack`. |
| `data` | Object | The payload returned by the handler. |
| `channelId`| String | The room this message belongs to (defaults to `"direct"`). |
| `msgId` | String | The ID from the original client message, allowing the frontend to match the response. |

---

## The Brain: Event Handlers

Handlers are async functions that process specific events. You register them using the `@eds.register` decorator.

### Basic Handler
```python
from django_eds.registry import eds

@eds.register("ping")
async def handle_ping(client, params):
    # 'client' is the ClientModel instance
    # 'params' is the raw dictionary from the client
    return {"status": "pong"} # This automatically sends "ping:ack" back to the client
```

### Validated Handler (Recommended)
By providing a Pydantic schema, you ensure your handler only runs if the data is valid.

```python
from pydantic import BaseModel

class ChatSchema(BaseModel):
    text: str
    room: str

@eds.register("chat:send", schema=ChatSchema)
async def handle_chat(client, params: ChatSchema):
    # 'params' is now a validated Pydantic object
    await client.send("chat:receive", {"from": str(client.user), "text": params.text}, channelId=params.room)
```

---

## The Identity: ClientModel

The `ClientModel` is the most important object in EDS. It represents a single persistent connection. Every handler receives a `client` argument.

### Properties
- `client.clientId`: A unique string ID for this specific connection.
- `client.user`: The authenticated Django User object (or `AnonymousUser`).
- `client.connected_at`: A datetime object of when the connection started.
- `client.current_channels`: A set of all room IDs this client is currently in.

### Methods
- `await client.send(event, data, [channelId], [msgId])`: Sends a private message to **only this client**.
- `await client.join(room_id)`: Subscribes the client to a Channel Group. They will now receive any broadcasts sent to this `room_id`.
- `await client.leave(room_id)`: Unsubscribes the client from a room.

---

## The Gatekeeper: Middleware

Middlewares allow you to run code **before a handler**. Return `False` to halt execution and send an error to the client, or `True` to continue.

### 1. Global Middleware
Runs before **every** event registered in the system.
```python
@eds.middleware()
async def log_everything(client, event, params):
    print(f"User {client.user} triggered {event}")
    return True
```

### 2. Event-Specific Middleware
Only runs for a specific event. You can define this in two ways:

#### Option A: Inside the `@eds.register` decorator
Perfect for reusable checks like `admin_only`.
```python
@eds.register("delete:user", middlewares=[admin_check, logging_mw])
async def handle_delete(client, params):
    ...
```

#### Option B: Using `@eds.middleware_for()`
Best for logic that applies to multiple related events.
```python
# Multiple arguments
@eds.middleware_for("chat:msg", "chat:edit", "chat:delete")
# Or as a list
@eds.middleware_for(["join", "leave"])
async def check_user_status(client, event, params):
    if client.user.is_suspended:
        return False
    return True
```

---

## 🔌 Dynamic Channel Management

Suppose you want to add a user to a channel **dynamically** without them sending an event. You can do this within any EDS handler or even from outside the socket context.

### Inside a Handler
If the user triggers an action (like joining a group), use the `client` object:
```python
@eds.register("groups:join")
async def join_group(client, params):
    group_id = params['group_id']
    await client.join(group_id) # The client is now subscribed to this group's broadcasts
    return {"message": f"Successfully joined {group_id}"}
```

### Outside the Socket (Signals/Tasks)
If you want to force a user into a channel from a normal Django Signal or Celery task:
```python
from django_eds.registry import eds

# 1. Get the connected client(s) for the user
clients = eds.get_clients_by_user(user)

# 2. Force them to join
for client in clients:
    await client.join("special_announcements")
```

---

## 📡 Triggering Events from Normal Django (Signals/Tasks)

One of the most powerful features of EDS is the ability to send messages from anywhere in your Django app (e.g., `signals.py`, `admin.py`, or Background Tasks).

### 1. Broadcasting to a Channel
Use `eds.emit_to_channel()` to send a message to everyone in a room.
```python
from django.db.models.signals import post_save
from django_eds.registry import eds
import asyncio

# Note: Django signals are synchronous, so we use async_to_sync or a helper
from asgiref.sync import async_to_sync

def on_new_comment(sender, instance, **kwargs):
    # Notify everyone in the 'post_123' room
    async_to_sync(eds.emit_to_channel)(
        channel_id=f"post_{instance.post.id}",
        event="comment:new",
        data={"user": instance.user.username, "text": instance.text}
    )
```

### 2. Targeting a Specific User
Use `eds.emit_to_user()` to send a message to all devices owned by a specific user.
```python
async_to_sync(eds.emit_to_user)(
    user=target_user,
    event="notification:alert",
    data={"message": "You have a new match!"}
)
```

---

## 🔧 API Reference: EDS Registry

The `eds` singleton holds the core helpers for interacting with your connected users.

| Method | Description |
| :--- | :--- |
| `get_clients_by_user(user)` | Returns a list of `ClientModel` objects for a user (or `[]` if offline). |
| `get_client_by_id(id)` | Returns a specific `ClientModel` by its unique `clientId`. |
| `emit_to_channel(channel_id, event, data)` | (Async) Sends a message to an entire group. |
| `emit_to_user(user, event, data)` | (Async) Sends a message to all connections of a user. |
| `register(name, schema, [mws])` | Decorator to define an event handler (with optional middlewares). |
| `middleware()` | Decorator to define a global hook. |
| `middleware_for(event)` | Decorator to define a middleware for a specific event. |

---

## The Lifecycle: EDSManager

WebSockets often need cleanup logic. What happens when a user joins a room? What happens when a room is empty for 10 minutes? The `manager` handles this.

### Lifecycle Hooks
```python
from django_eds.manager import manager

@manager.onJoin
async def welcome_user(client, channel_id):
    print(f"User {client.user} entered {channel_id}")

@manager.onLeft
async def log_exit(client, channel_id):
    print(f"User {client.user} left {channel_id}")
```

### Idle Timeouts
The `manager` has built-in support for cleaning up "ghost" rooms. When the last user leaves a channel, an idle timer starts. If no one joins within X seconds, you can trigger cleanup logic.

---

## Summary Checklist

1.  **Define a Schema:** What data does the client send?
2.  **Register a Handler:** What should the server do with that data?
3.  **Use `client.join()`**: Put users in rooms to allow broadcasting.
4.  **Emit Events**: Use `eds.emit_to_channel()` for system-wide updates.

Happy Coding!
