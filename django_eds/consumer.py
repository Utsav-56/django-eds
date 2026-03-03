import json
import logging
from channels.generic.websocket import AsyncJsonWebsocketConsumer
from .registry import eds
from .models import ClientModel
from .manager import manager

logger = logging.getLogger(__name__)

class EDSConsumer(AsyncJsonWebsocketConsumer):
    """
    Main WebSocket consumer that implements the Event-Dispatcher pattern.
    Registers a ClientModel per connection and delegates events to EDSRegistry.
    """
    async def connect(self):
        """
        Handle initial WebSocket connection.
        Initialize ClientModel and trigger onConnect.
        """
        self.client = ClientModel(self, user=self.scope.get("user"))
        
        # Accept the connection
        await self.accept()
        
        # Trigger onConnect if registered (can be handled via registry or manager)
        # For simplicity, we can look for 'sys:connect' in registry
        await self._trigger_lifecycle_event("sys:connect")
        logger.info(f"Client connected: {self.client.clientId}")

    async def disconnect(self, close_code):
        """
        Handle WebSocket disconnection.
        Trigger onDisconnect and leave all active channels.
        """
        # Leave all channels gracefully
        active_channels = list(self.client.current_channels)
        for channel_id in active_channels:
            await self.client.leave(channel_id)
            await manager.track_leave(self.client, channel_id)

        await self._trigger_lifecycle_event("sys:disconnect")
        logger.info(f"Client disconnected: {self.client.clientId} (code={close_code})")

    async def receive_json(self, content):
        """
        Standard entry point for incoming JSON packets.
        Expected structure: { "event": str, "params": dict, "msgId": str }
        """
        event = content.get("event")
        params = content.get("params", {})
        msg_id = content.get("msgId")
        broadcast = content.get("broadcast", False)
        target_channel = content.get("channel")

        if not event:
            await self.client.send("error", {"message": "Missing 'event' field"}, msgId=msg_id)
            return

        # Handle built-in channel management if specified in the protocol
        # Otherwise, let developers handle join/leave via event callbacks
        
        # Dispatch to registry
        response_data = await eds.dispatch(self.client, event, params)

        if response_data is None:
            # Event not found
            await self.onUnknownEvent(event, msg_id)
            return

        # If the handler returned data, send it back with the same msgId (Ack)
        if response_data:
            await self.client.send(f"{event}:ack", response_data, msgId=msg_id)

        # Handle Broadcast if requested and authorized (logic for simple broadcast)
        if broadcast and target_channel:
             await self.channel_layer.group_send(
                target_channel,
                {
                    "type": "eds.message",
                    "payload": {
                        "event": event,
                        "data": response_data or params,
                        "channelId": target_channel,
                        "msgId": msg_id
                    }
                }
            )

    async def eds_message(self, event):
        """
        Handler for group messages (broadcasts).
        """
        payload = event["payload"]
        await self.send_json(payload)

    async def onUnknownEvent(self, event_name, msg_id):
        """
        Callback when an unregistered event is received.
        """
        await self.client.send("error", {"message": f"Unknown event: {event_name}"}, msgId=msg_id)

    async def _trigger_lifecycle_event(self, event_name):
        """
        Internal helper to trigger sys events like connect/disconnect.
        """
        await eds.dispatch(self.client, event_name, {})
