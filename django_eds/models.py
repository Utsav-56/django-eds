import json
import time
from typing import Any, Dict, Optional, Set
from datetime import datetime

class ClientModel:
    """
    Stateful representation of a WebSocket client.
    Wraps the Django Channels consumer to provide high-level methods.
    """
    def __init__(self, consumer, user=None):
        self._consumer = consumer
        self.clientId = str(id(consumer))
        self.user = user
        self.connected_at = datetime.now()
        self.current_channels: Set[str] = set()

    async def send(self, event: str, data: Dict[str, Any], channelId: Optional[str] = None, msgId: Optional[str] = None):
        """
        Send a JSON message back to this specific client.
        """
        payload = {
            "event": event,
            "data": data,
            "channelId": channelId or "direct",
            "msgId": msgId or f"srv-{int(time.time() * 1000)}"
        }
        await self._consumer.send_json(payload)

    async def join(self, channel_id: str):
        """
        Add this client to a specific group/room.
        """
        if channel_id not in self.current_channels:
            await self._consumer.channel_layer.group_add(
                channel_id,
                self._consumer.channel_name
            )
            self.current_channels.add(channel_id)
            # Track membership in Redis via Manager (if needed by onJoin)
            # This is typically handled by the Manager instance

    async def leave(self, channel_id: str):
        """
        Remove this client from a specific group/room.
        """
        if channel_id in self.current_channels:
            await self._consumer.channel_layer.group_discard(
                channel_id,
                self._consumer.channel_name
            )
            self.current_channels.remove(channel_id)

    def __repr__(self):
        return f"<EDSClient id={self.clientId} user={self.user}>"
