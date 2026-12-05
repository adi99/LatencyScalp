"""Acknowledgement-driven WebSocket session with absolute phase deadlines."""
import asyncio
import json

from .protocol import require, number

FRAMES_PER_YIELD = 16


class SessionError(ConnectionError):
    def __init__(self, reason):
        self.reason = reason
        super().__init__(reason)


async def run_session(feed, socket):
    loop = asyncio.get_running_loop()
    iterator = socket.__aiter__()
    phase = 'authenticating'
    deadline = loop.time() + feed.auth_timeout
    feed.connection_state = phase
    data_frames_in_batch = 0

    async def send(payload):
        try:
            async with asyncio.timeout(feed.auth_timeout):
                await socket.send(json.dumps(payload))
        except TimeoutError as error:
            raise SessionError('send_timeout') from error

    await send({'action': 'authenticate', 'apiKey': feed.api_key})
    while True:
        receive_deadline = loop.time() + feed.receive_timeout
        expires = min(deadline, receive_deadline) if deadline is not None else receive_deadline
        if deadline is not None and loop.time() >= deadline:
            raise SessionError(phase + '_timeout')
        try:
            async with asyncio.timeout_at(expires):
                message = await iterator.__anext__()
        except TimeoutError as error:
            reason = phase + '_timeout' if deadline is not None and deadline <= receive_deadline else 'receive_timeout'
            raise SessionError(reason) from error
        except StopAsyncIteration:
            return
        feed._alive_at = feed.clock()
        received_wall = feed.wall_clock()
        frame = json.loads(message)
        require(isinstance(frame, dict), 'frame must be an object')
        kind = frame.get('type')
        if kind == 'ping':
            backlog = frame.get('buffered_max_bytes')
            if number(backlog) and backlog >= 0:
                feed.provider_backlog_bytes = backlog
                feed.provider_backlog_max_bytes = max(feed.provider_backlog_max_bytes, backlog)
            await send({'action': 'pong'})
            continue
        if kind == 'error':
            code = frame.get('code')
            if isinstance(code, str) and feed._fatal(code):
                raise SessionError('permission_rejected')
            if code == 'too_many_connections':
                raise SessionError('connection_cap')
            # Subscription errors can leave the socket open. Never wait there
            # indefinitely, including after a previously healthy subscription.
            raise SessionError('subscription_rejected' if phase == 'subscribing' else 'server_error')
        if kind == 'authenticated':
            require(phase == 'authenticating', 'unexpected authentication acknowledgement')
            phase = feed.connection_state = 'subscribing'
            deadline = loop.time() + feed.subscription_timeout
            subscription = {'action': 'subscribe', 'feeds': feed.feeds, 'mode': feed.mode}
            if feed.sports is not None:
                subscription['sports'] = feed.sports
            await send(subscription)
            continue
        if kind == 'subscribed':
            require(phase == 'subscribing' and frame.get('feed') == 'live', 'unexpected subscription acknowledgement')
            require(frame.get('mode') == feed.mode, 'subscription mode mismatch')
            sports = frame.get('sports')
            require(isinstance(sports, list) and all(isinstance(sport, str) for sport in sports)
                    and sorted(sports) == (feed.sports or []), 'subscription sports mismatch')
            phase = feed.connection_state = 'snapshot'
            deadline = loop.time() + feed.snapshot_timeout
            continue
        if kind == 'unsubscribed':
            raise SessionError('unsubscribed')
        require(phase in {'snapshot', 'ready'}, 'data before subscription acknowledgement')
        if kind == 'snapshot' and phase == 'ready':
            phase = feed.connection_state = 'snapshot'
            deadline = loop.time() + feed.snapshot_timeout
        feed.apply_frame(frame)
        feed.record_transport_timing(frame, received_wall)
        if deadline is not None and loop.time() >= deadline:
            raise SessionError(phase + '_timeout')
        if phase == 'snapshot' and 'live' in feed._snapshotted:
            phase = feed.connection_state = 'ready'
            deadline = None
            if feed._session_ready_at is None:
                feed._session_ready_at = feed.clock()
        data_frames_in_batch += 1
        if data_frames_in_batch == FRAMES_PER_YIELD:
            # A buffered socket can return immediately for consecutive reads.
            # Let the primary feed and lease timer run between data batches.
            data_frames_in_batch = 0
            await asyncio.sleep(0)
