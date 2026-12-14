from concurrent.futures import ThreadPoolExecutor
from threading import Event
import gc
import json
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from flask import Flask
from flask_restful import Api

if not isinstance(sys.modules.get("configManager"), SimpleNamespace):
    sys.modules["configManager"] = SimpleNamespace(bridgeConfig=SimpleNamespace(yaml_config={}, mark_dirty=Mock(), save_config=Mock()))
import logManager
logManager.logger.configure_logger("CRITICAL")
from flaskUI import restful, v2restapi
from HueObjects import event_sequence, events_after, StreamEvent
from HueObjects.Group import Group
from HueObjects.Light import Light
from services import eventStreamer


class SceneEvents(unittest.TestCase):
    def setUp(self):
        self.lights = [Light({"id_v1": str(i), "name": f"Lamp {i}", "modelid": "LCT015"})
                       for i in (1, 2)]
        self.room = Group({"id_v1": "1", "type": "Room"})
        for light in self.lights:
            self.room.add_light(light)
        config = {"apiUsers": {"key": SimpleNamespace(username="key")}, "scenes": {}, "smart_scene": {},
                  "lights": {l.id_v1: l for l in self.lights}, "groups": {"1": self.room}, "sensors": {}}
        store = SimpleNamespace(bridgeConfig=SimpleNamespace(yaml_config=config, mark_dirty=Mock(), save_config=Mock()))
        self.enterContext(patch.dict(sys.modules, {"configManager": store}))
        self.users = config["apiUsers"]
        self.smart_scenes = config["smart_scene"]
        self.scenes = config["scenes"]
        self.save_config = store.bridgeConfig.save_config
        for module in (restful, v2restapi):
            self.enterContext(patch.object(module, "bridgeConfig", config))
            self.enterContext(patch.object(module, "configManager", store))
        app = Flask(__name__)
        app.register_blueprint(eventStreamer.stream)
        api = Api(app)
        self.path = "/clip/v2/resource/scene"
        api.add_resource(v2restapi.ClipV2Resource, "/clip/v2/resource/<resource>")
        api.add_resource(v2restapi.ClipV2ResourceId, "/clip/v2/resource/<resource>/<resourceid>")
        api.add_resource(restful.ResourceElements, "/api/<username>/<resource>")
        api.add_resource(restful.Element, "/api/<username>/<resource>/<resourceid>")
        api.add_resource(restful.ElementParam, "/api/<username>/<resource>/<resourceid>/<param>")
        self.app = app
        self.client = app.test_client()
        self.client.environ_base["HTTP_HUE_APPLICATION_KEY"] = "key"
        self.payload = {"metadata": {"name": "Evening"},
                        "group": {"rid": self.room.getV2Room()["id"], "rtype": "room"},
                        "actions": [{"target": {"rid": self.lights[1].id_v2, "rtype": "light"},
                                     "action": {"on": {"on": True}}}]}

    def create(self):
        response = self.client.post(self.path, json=self.payload)
        self.assertEqual(response.status_code, 200)
        return self.path + "/" + response.json["data"][0]["rid"]

    def subscribe(self, headers=None, *, resume=False, deleted=()):
        # Retire prior fixtures before their destructors can emit unrelated delete events.
        gc.collect()
        # Keep the real Flask stream open across writes. A missing event returns
        # a keepalive immediately so regressions fail without hanging the tests.
        self.enterContext(patch.object(eventStreamer, "KEEPALIVE_INTERVAL", 0.01))
        response = self.client.get("/eventstream/clip/v2", headers=headers, buffered=False)
        self.addCleanup(response.close)
        frames = iter(response.response)
        self.assertIn(b": hi", next(frames))
        if not resume:
            frame = next(frames).decode()
            self.assertRegex(frame, r"^id: [0-9]+:[0-9]+\n")
            *recovery, snapshot = json.loads(frame.split("data: ", 1)[1])
            self.assertEqual([e["type"] for e in recovery], ["delete"] * len(deleted))
            self.assertEqual([e["data"][0]["id"] for e in recovery], list(deleted))
            self.assertEqual(snapshot["type"], "update")
            self.assertEqual({r["type"] for r in snapshot["data"]}, {"light", "grouped_light"})
        return frames

    def next_event(self, frames, kind):
        frame = next(frames).decode()
        self.assertIn("data: ", frame, f"Missing {kind} event")
        event, = json.loads(frame.split("data: ", 1)[1])
        self.assertEqual(event["type"], kind)
        resource, = event["data"]
        return resource

    def test_delete_reaches_open_client_while_another_reader_holds_the_scene(self):
        path = self.create()
        held = self.scenes["1"]
        self.assertEqual(self.client.get(path).json["data"][0]["id"], held.id_v2)
        frames = self.subscribe()
        response = self.client.delete(path)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.client.get(self.path).json["data"], [])
        self.assertEqual(self.next_event(frames, "delete"),
                         {"id": held.id_v2, "id_v1": "/scenes/1", "type": "scene"})
        self.assertEqual(self.client.get(path).json["data"], [])
        self.assertEqual(response.json["errors"], [])
        cursor = event_sequence()
        del held
        gc.collect()
        self.assertFalse(any(e["type"] == "delete" and r["type"] == "scene"
                             for _, e in events_after(cursor, 0) for r in e["data"]))

    def test_reconnect_after_delete_without_checkpoint_recovers_own_scene(self):
        path = self.create()
        rid = path.rsplit("/", 1)[1]
        self.assertEqual(self.client.delete(path).status_code, 200)
        StreamEvent({"type": "update", "data": [{"id": "other", "type": "button"}]})
        for headers in (None, {"Last-Event-ID": "1:9999"}):
            frames = self.subscribe(headers, deleted=(rid,))
            self.assertIn(b": keepalive", next(frames))
        self.users["other-key"] = SimpleNamespace(username="other-key")
        other = self.subscribe({"hue-application-key": "other-key"})
        self.assertIn(b": keepalive", next(other))
        StreamEvent({"type": "add", "data": [{"id": rid, "type": "scene"}]})
        restored = self.subscribe()
        self.assertIn(b": keepalive", next(restored))

    def test_expired_deletion_is_not_replayed_on_a_fresh_subscription(self):
        path = self.create()
        with patch("HueObjects.monotonic", return_value=100):
            self.client.delete(path)
        with patch("HueObjects.monotonic", return_value=401):
            self.assertIn(b": keepalive", next(self.subscribe()))

    def test_resume_after_delete_with_its_wire_id_skips_already_seen_deletion(self):
        path = self.create()
        frames = self.subscribe()
        self.client.delete(path)
        wire_line, data_line = next(frames).decode().strip().splitlines()
        self.assertEqual(json.loads(data_line[6:])[0]["type"], "delete")
        resumed = self.subscribe({"Last-Event-ID": wire_line.removeprefix("id: ")}, resume=True)
        self.assertIn(b": keepalive", next(resumed))

    def test_smart_scene_delete_uses_its_storage_key_and_notifies_once(self):
        # Both resources have v1 id 1, with independent public v2 IDs.
        regular = self.create()
        path = "/clip/v2/resource/smart_scene"
        created = self.client.post(path, json={"metadata": {"name": "Natural light"},
            "group": self.payload["group"], "recall": {"action": "deactivate"},
            "week_timeslots": [{"timeslots": [], "recurrence": ["monday"]}]})
        self.assertEqual(created.status_code, 200)
        rid = created.json["data"][0]["rid"]
        single = path + "/" + rid
        held = self.smart_scenes["1"]
        self.assertEqual(self.client.get(single).json["data"][0]["id"], rid)
        frames = self.subscribe()
        removed = self.client.delete(single)
        self.assertEqual(removed.status_code, 200)
        self.assertEqual(removed.json, {"errors": [], "data": [{"rid": rid, "rtype": "smart_scene"}]})
        self.assertEqual(self.next_event(frames, "delete"),
                         {"id": rid, "id_v1": "/smart_scene/1", "type": "smart_scene"})
        self.save_config.assert_called_with(backup=False, resource="smart_scene", blocking=True)
        self.assertEqual(self.client.get(path).json["data"], [])
        self.assertEqual(self.client.get(single).json["data"], [])
        self.assertEqual(self.client.get(regular).json["data"][0]["type"], "scene")
        cursor = event_sequence()
        self.assertEqual(self.client.delete(single).status_code, 404)
        del held
        gc.collect()
        self.assertFalse(any(r.get("id") == rid for _, event in events_after(cursor, 0) for r in event["data"]))

    def test_recalling_a_conflicting_scene_deactivates_and_announces_the_previous_one(self):
        a = self.create()
        self.payload["actions"][0]["action"]["dimming"] = {"brightness": 90}
        b = self.create()
        for path in (a, b):
            cursor = event_sequence()
            response = self.client.put(path, json={"recall": {"action": "active"}})
            self.assertEqual(response.status_code, 200)
        self.assertEqual(self.client.get(a).json["data"][0]["status"]["active"], "inactive")
        self.assertEqual(self.client.get(b).json["data"][0]["status"]["active"], "active")
        statuses = [(r["id"], r["status"]["active"]) for _, event in events_after(cursor, 0)
                    for r in event["data"] if r["type"] == "scene"]
        self.assertEqual(statuses, [(a.rsplit("/", 1)[1], "inactive"), (b.rsplit("/", 1)[1], "active")])

    def test_failed_scene_recall_preserves_the_previous_scene(self):
        first = self.create()
        second = self.create()
        self.assertEqual(self.client.put(first, json={"recall": {"action": "active"}}).status_code, 200)
        self.lights[1].protocol = "mqtt"
        self.lights[1].protocol_cfg.update(ip="broker", command_topic="lights/second/set")
        with patch("lights.protocols.mqtt.set_light", side_effect=ConnectionError):
            self.assertEqual(self.client.put(second, json={"recall": {"action": "active"}}).status_code, 503)
        self.assertEqual(self.client.get(first).json["data"][0]["status"]["active"], "active")
        self.assertEqual(self.client.get(second).json["data"][0]["status"]["active"], "inactive")

    def test_disjoint_scene_stays_active_after_an_automation_recall(self):
        first = self.create()
        self.payload["actions"][0]["target"]["rid"] = self.lights[0].id_v2
        second = self.create()
        self.client.put(first, json={"recall": {"action": "active"}})
        self.scenes["2"].activate({"seconds": 1})
        for path in (first, second):
            self.assertEqual(self.client.get(path).json["data"][0]["status"]["active"], "active")

    def test_create_streams_only_requested_actions_and_matches_get(self):
        frames = self.subscribe()
        path = self.create()
        current, = self.client.get(path).json["data"]
        self.assertEqual(self.next_event(frames, "add"), current)
        self.assertEqual(current["actions"], self.payload["actions"])

    def test_edit_sends_changed_name_and_actions_to_open_client(self):
        path = self.create()
        frames = self.subscribe()
        edit = {"metadata": {"name": "Night"}, "actions": []}
        response = self.client.put(path, json=edit)
        self.assertEqual(response.status_code, 200)
        event = self.next_event(frames, "update")
        self.assertEqual(event, self.client.get(path).json["data"][0])
        self.assertEqual((event["metadata"]["name"], event["actions"]), ("Night", []))
        self.assertEqual(response.json["errors"], [])

    def test_overlapping_edit_and_delete_arrive_in_order(self):
        path = self.create()
        edited, release_save, deleting = Event(), Event(), Event()
        def pause_save(**kwargs):
            if not edited.is_set():
                edited.set()
                self.assertTrue(release_save.wait(2))
        def delete():
            deleting.set()
            return self.app.test_client().delete(path, headers={"hue-application-key": "key"})
        self.save_config.side_effect = pause_save
        cursor = event_sequence()
        with ThreadPoolExecutor(max_workers=2) as executor:
            edit = executor.submit(self.app.test_client().put, path, json={"metadata": {"name": "Night"}},
                                   headers={"hue-application-key": "key"})
            try:
                self.assertTrue(edited.wait(1))
                removal = executor.submit(delete)
                self.assertTrue(deleting.wait(1))
            finally:
                release_save.set()
            self.assertEqual((edit.result().status_code, removal.result().status_code), (200, 200))
        self.assertEqual([ev["type"] for _, ev in events_after(cursor, 0)], ["update", "delete"])
        self.assertEqual(self.client.get(path).json["data"], [])

    def test_image_only_edit_and_zero_speed_round_trip(self):
        path = self.create()
        frames = self.subscribe()
        image = {"rid": "public-image", "rtype": "public_image"}
        response = self.client.put(path, json={"metadata": {"image": image}, "speed": 0})
        self.assertEqual(response.status_code, 200)
        event = self.next_event(frames, "update")
        self.assertEqual(event["metadata"], {"name": "Evening", "image": image})
        self.assertEqual(self.scenes["1"].save()["speed"], 0)

    def test_v1_writes_notify_v2_clients_once_and_invalidate_scene_lookup(self):
        cursor = event_sequence()
        created = self.client.post("/api/key/scenes", json={"name": "Desk", "lights": ["1"]})
        key = created.json[0]["success"]["id"]
        held = self.scenes[key]
        path = self.path + "/" + held.id_v2
        self.assertEqual(self.client.get(path).json["data"][0]["metadata"]["name"], "Desk")
        self.assertEqual(self.client.delete("/api/key/scenes/" + key).status_code, 200)
        events = [(ev["type"], r) for _, ev in events_after(cursor, 0)
                  for r in ev["data"] if r.get("id") == held.id_v2]
        self.assertEqual([kind for kind, _ in events], ["add", "delete"])
        self.assertEqual(self.client.get(path).json["data"], [])

    def test_removed_light_is_not_switched_by_a_later_recall(self):
        created = self.client.post("/api/key/scenes", json={
            "name": "Desk", "lights": ["1", "2"],
            "lightstates": {"1": {"on": True}, "2": {"on": True}}})
        key = created.json[0]["success"]["id"]
        path = "/api/key/scenes/" + key
        with patch.object(restful, "rulesProcessor"):
            edited = self.client.put(path, json={"lights": ["1"]})
        self.assertIn("success", edited.json[0])
        self.assertEqual(self.client.get(path).json["lights"], ["1"])
        for lamp in self.lights:
            lamp.state["on"] = False
        recalled = self.client.put(self.path + "/" + self.scenes[key].id_v2,
                                   json={"recall": {"action": "active"}})
        self.assertEqual(recalled.status_code, 200)
        self.assertEqual([lamp.state["on"] for lamp in self.lights], [True, False])

    def test_scene_edit_replaces_previous_v2_targets(self):
        path = self.create()
        self.payload["actions"][0]["target"]["rid"] = self.lights[0].id_v2
        edit = self.client.put(path, json={"actions": self.payload["actions"]})
        self.assertEqual(edit.status_code, 200)
        for lamp in self.lights:
            lamp.state["on"] = False
        self.assertEqual(self.client.put(path, json={"recall": {"action": "active"}}).status_code, 200)
        self.assertEqual([lamp.state["on"] for lamp in self.lights], [True, False])

    def test_v1_scene_recall_reports_a_failed_mqtt_write(self):
        self.create()
        lamp = self.lights[1]
        lamp.protocol = "mqtt"
        lamp.protocol_cfg.update(ip="mqtt", command_topic="z2m/desk/set")
        lamp.state["on"] = False
        with patch("lights.protocols.mqtt.set_light", side_effect=ConnectionError) as send:
            result = self.client.put("/api/key/groups/1/action", json={"scene": "1"})
        send.assert_called_once()
        self.assertFalse(lamp.state["on"])
        self.assertEqual(self.scenes["1"].status, "inactive")
        self.assertIn("error", result.json[0])

    def test_grouped_light_reports_failed_delivery_to_every_member(self):
        for lamp in self.lights:
            lamp.protocol = "mqtt"
            lamp.protocol_cfg.update(ip="mqtt", command_topic=f"z2m/{lamp.id_v1}/set")
            lamp.state.update(on=True, bri=127)
        with patch("lights.protocols.mqtt.set_light", side_effect=ConnectionError) as send:
            result = self.client.put("/clip/v2/resource/grouped_light/" + self.room.id_v2,
                                     json={"dimming": {"brightness": 80}})
        send.assert_called_once()
        self.assertEqual([lamp.state["bri"] for lamp in self.lights], [127, 127])
        self.assertTrue(result.json["errors"], result.json)
        self.assertEqual(result.status_code, 503)
