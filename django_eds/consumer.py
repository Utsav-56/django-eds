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
        
        # Trigger onConnect if registered
        eds._track_client_connected(self.client)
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

        eds._track_client_disconnected(self.client)
        await self._trigger_lifecycle_event("sys:disconnect")
        logger.info(f"Client disconnected: {self.client.clientId} (code={close_code})")

    async def receive(self, text_data=None, bytes_data=None, **kwargs):
        """
        Overridden to handle non-JSON data safely without crashing.
        """
        if text_data is not None:
            try:
                content = await self.decode_json(text_data)
                await self.receive_json(content, **kwargs)
            except json.JSONDecodeError:
                logger.warning(f"Received invalid JSON from {self.client.clientId}")
                await self.client.send("error", {"message": "Invalid JSON: The message is not a supported format."})
            except Exception as e:
                logger.error(f"Unexpected error in receive: {str(e)}")
                await self.client.send("error", {"message": "An internal error occurred processing your message."})
        else:
            # EDS primarily supports JSON. If bytes are sent, we can reject or ignore.
            await self.client.send("error", {"message": "Unsupported message type: Expected text/json."})

    async def receive_json(self, content):
        """
        Standard entry point for incoming JSON packets.
        Expected structure: { "event": str, "params": dict, "msgId": str }
        """
        if not isinstance(content, dict):
            await self.client.send("error", {"message": "Invalid format: Packet must be a JSON object {}."})
            return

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
