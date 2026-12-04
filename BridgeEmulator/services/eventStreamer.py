import json
import queue
from datetime import datetime, timezone
from uuid import uuid4

from flask import Blueprint, Response, request
from HueObjects import subscribe_replay, unsubscribeEvents
import logManager

logging = logManager.logger.get_logger(__name__)
stream = Blueprint("stream", __name__)
KEEPALIVE_INTERVAL = 15


def frame(wire_id, message):
    batch = message if isinstance(message, list) else [message]
    header = f"id: {wire_id}\n" if wire_id is not None else ""
    return f"{header}data: {json.dumps(batch, separators=(',', ':'))}\n\n"


def current_light_levels(bridge):
    resources = []
    for light in list(bridge.get("lights", {}).values()):
        try:
            resources.append(light.getV2Api())
        except (KeyError, TypeError, ValueError, IndexError):
            logging.exception("Could not read light %s for Hue reconnect", light.id_v1)
    for group in list(bridge.get("groups", {}).values()):
        if group.type in ("Room", "Zone") or group.id_v1 == "0":
            resources.append(group.getV2GroupedLight())
    keys = ("id", "id_v1", "type", "owner", "service_id", "on", "dimming")
    return {"id": str(uuid4()), "type": "update",
            "creationtime": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "data": [{key: resource[key] for key in keys if key in resource} for resource in resources]}


@stream.route("/eventstream/clip/v2", strict_slashes=False)
def streamV2Events():
    from flaskUI.v2restapi import authorizeV2, bridgeConfig
    auth = authorizeV2(request.headers)
    if "user" not in auth:
        return "", 403
    last_id = request.headers.get("Last-Event-ID")

    def generate():
        events, boundary, history, mode, checkpoint = subscribe_replay(last_id, auth["user"])
        try:
            yield ": hi\n\n"
            if mode == "resume":
                for _, wire_id, message in history:
                    yield frame(wire_id, message)
            else:
                initial = [message for _, _, message in history]
                snapshot = current_light_levels(bridgeConfig)
                if snapshot["data"]:
                    initial.append(snapshot)
                if initial:
                    yield frame(checkpoint, initial)

            while True:
                try:
                    seq, wire_id, message = events.get(timeout=KEEPALIVE_INTERVAL)
                except queue.Empty:
                    yield ": keepalive\n\n"
                    continue
                if seq > boundary:
                    yield frame(wire_id, message)
        finally:
            unsubscribeEvents(events)

    return Response(generate(), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
