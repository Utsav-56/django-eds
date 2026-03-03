import asyncio
import logging
from typing import Dict, Any, Callable, Optional, Set
from channels.layers import get_channel_layer

logger = logging.getLogger(__name__)

class EDSManager:
    """
    Handles channel membership metadata, Redis persistence, and idle timeouts.
    """
    def __init__(self, idle_timeout: int = 60):
        self.idle_timeout = idle_timeout
        self.channel_layer = get_channel_layer()
        self._active_timers: Dict[str, asyncio.Task] = {}
        
        # Callbacks
        self._on_join_callback: Optional[Callable] = None
        self._on_left_callback: Optional[Callable] = None

    def onJoin(self, func: Callable):
        self._on_join_callback = func
        return func

    def onLeft(self, func: Callable):
        self._on_left_callback = func
        return func

    async def track_join(self, client, channel_id: str):
        """
        Called when a client joins a channel.
        Cancels any pending idle timeout for the channel.
        """
        # Cancel idle timer if it exists
        if channel_id in self._active_timers:
            self._active_timers[channel_id].cancel()
            del self._active_timers[channel_id]
            logger.debug(f"Idle timeout cancelled for channel: {channel_id}")

        if self._on_join_callback:
            await self._on_join_callback(client, channel_id)

    async def track_leave(self, client, channel_id: str):
        """
        Called when a client leaves a channel.
        Starts an idle timeout if the channel is empty.
        Note: True 'emptiness' check usually requires a Redis count.
        """
        if self._on_left_callback:
            await self._on_left_callback(client, channel_id)

        # Start idle timeout task
        # In a real distributed system, we would check Redis for member count here.
        # For this implementation, we start a task that can be cancelled if someone joins.
        task = asyncio.create_task(self._start_idle_timer(channel_id))
        self._active_timers[channel_id] = task

    async def _start_idle_timer(self, channel_id: str):
        """
        Wait for idle_timeout seconds and then perform cleanup if still idle.
        """
        try:
            await asyncio.sleep(self.idle_timeout)
            # If we reached here, the timer wasn't cancelled
            logger.info(f"Channel {channel_id} has been idle for {self.idle_timeout}s. Cleaning up.")
            # Perform any cleanup like clearing Redis state for this room
            if channel_id in self._active_timers:
                del self._active_timers[channel_id]
        except asyncio.CancelledError:
            # Timer was cancelled because someone joined
            pass

# Singleton manager
manager = EDSManager()
