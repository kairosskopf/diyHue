"""Feed Zigbee2MQTT reports to the bridge without a live broker or hardware."""
import gc
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "BridgeEmulator"))
sys.modules.setdefault("configManager", SimpleNamespace(bridgeConfig=SimpleNamespace(
    yaml_config={}, mark_dirty=Mock(), save_config=Mock())))

import logManager
logManager.logger.configure_logger("CRITICAL")
from HueObjects import event_sequence, events_after
from HueObjects.Light import Light
from sensors import discover
from services import mqtt


class DeviceReports(unittest.TestCase):
    def setUp(self):
        self.bridge = {"config": {"mqtt": {"enabled": True, "baseTopic": "home/z2m"},
                                  "alarm": {"enabled": False}},
                       "lights": {}, "groups": {}, "sensors": {}, "rules": {}, "behavior_instance": {}}
        for module in (mqtt, discover):
            self.enterContext(patch.object(module, "bridgeConfig", self.bridge))
        for name in ("devices_ids", "latestStates", "discoveredDevices"):
            self.enterContext(patch.object(mqtt, name, {}))
        self.enterContext(patch.object(mqtt, "_nested_topics", set()))
        self.rules = self.enterContext(patch.object(mqtt, "rulesProcessor"))
        self.behaviors = self.enterContext(patch.object(mqtt, "checkBehaviorInstances"))
        self.broker = Mock()

    def report(self, suffix, data):
        msg = SimpleNamespace(topic="home/z2m/" + suffix, payload=json.dumps(data).encode())
        mqtt.on_message(self.broker, None, msg)

    def announce(self, model, name):
        self.report("bridge/devices", [{"model_id": model, "definition": {"model": model},
                                       "ieee_address": "0x0017880100000022", "friendly_name": name}])


class LampReports(DeviceReports):
    def setUp(self):
        super().setUp()
        self.lamp = Light({"name": "Desk", "id_v1": "1", "modelid": "LCT015", "protocol": "mqtt",
                           "protocol_cfg": {"state_topic": "home/z2m/office/desk",
                                            "command_topic": "home/z2m/office/desk/set", "ip": "mqtt"}})
        self.bridge["lights"]["1"] = self.lamp
        self.lamp.state.update(on=True, bri=127, ct=300, colormode="ct", xy=[0.3, 0.3], reachable=True)
        self.cursor = event_sequence()

    def updates(self):
        return [r for _, event in events_after(self.cursor, 0) for r in event["data"]
                if r.get("id") == self.lamp.id_v2 and event["type"] == "update"]

    def test_partial_brightness_report_is_idempotent(self):
        for _ in range(2):
            self.report("office/desk", {"brightness": 254})
        self.assertEqual(self.lamp.state["ct"], 300)
        self.assertTrue(self.lamp.state["on"])
        self.assertEqual([r["dimming"]["brightness"] for r in self.updates()], [100])

    def test_telemetry_does_not_wake_a_switched_off_lamp(self):
        self.report("office/desk", {"state": "OFF"})
        self.report("office/desk", {"brightness": 64, "linkquality": 123})
        self.assertFalse(self.lamp.getV2Api()["on"]["on"])
        self.assertEqual(self.lamp.getV1Api()["state"]["bri"], 64)

    def test_boolean_is_not_a_brightness_level(self):
        self.report("office/desk", {"brightness": True, "state": "OFF"})
        self.assertFalse(self.lamp.state["on"])
        self.assertEqual(self.lamp.state["bri"], 127)

    def test_external_color_temperature_reaches_get_and_event(self):
        self.report("office/desk", {"color_mode": "color_temp", "color_temp": 425})
        self.assertEqual(self.lamp.getV2Api()["color_temperature"]["mirek"], 425)
        self.assertEqual([r["color_temperature"]["mirek"] for r in self.updates()], [425])

    def test_external_xy_color_replaces_temperature_mode(self):
        xy = {"x": 0.45, "y": 0.35}
        self.report("office/desk", {"color_mode": "xy", "color": xy})
        self.assertEqual(self.lamp.getV1Api()["state"]["colormode"], "xy")
        self.assertEqual(self.lamp.getV2Api()["color"]["xy"], xy)
        self.assertIsNone(self.lamp.getV2Api()["color_temperature"]["mirek"])
        self.assertEqual([r["color"]["xy"] for r in self.updates()], [xy])

    def test_reconnect_resubscribes_and_ignores_command_echo(self):
        for _ in range(2):
            self.broker.reset_mock()
            mqtt.on_connect(self.broker, None, None, 0)
            self.broker.subscribe.assert_any_call("home/z2m/office/desk")
            self.report("office/desk/set", {"state": "OFF", "brightness": 1})
        self.assertEqual(self.lamp.state["bri"], 127)
        self.assertTrue(self.lamp.state["on"])
        self.assertEqual(self.updates(), [])

    def test_replacement_at_same_topic_receives_reports_while_old_object_is_alive(self):
        self.report("office/desk", {"brightness": 100})
        self.assertEqual(self.lamp.state["bri"], 100)
        replacement = Light({"name": "Desk 2", "id_v1": "2", "modelid": "LCT015", "protocol": "mqtt",
                             "protocol_cfg": dict(self.lamp.protocol_cfg)})
        self.bridge["lights"].clear()
        self.bridge["lights"]["2"] = replacement
        self.report("office/desk", {"brightness": 175})
        self.assertEqual((self.lamp.state["bri"], replacement.state["bri"]), (100, 175))


class SensorReports(DeviceReports):
    def test_temperature_only_report_updates_motion_sensor_without_retriggering(self):
        self.announce("SML003", "hall")
        sensors = {s.type: s for s in self.bridge["sensors"].values()}
        for sensor in sensors.values():
            sensor.config["on"] = True
        self.report("hall", {"occupancy": True, "illuminance_lux": 100, "temperature": 18})
        self.assertEqual(sensors["ZLLTemperature"].state["temperature"], 1800)
        self.behaviors.assert_called_once_with(sensors["ZLLPresence"])
        self.behaviors.reset_mock()
        self.report("hall", {"temperature": 21.37})
        self.assertEqual(sensors["ZLLTemperature"].state["temperature"], 2137)
        self.assertTrue(sensors["ZLLPresence"].state["presence"])
        self.behaviors.assert_not_called()

    def test_renaming_motion_sensor_keeps_all_three_ids_and_one_device(self):
        self.announce("SML003", "hall")
        sensors = self.bridge["sensors"]
        before = {s.id_v2 for s in sensors.values()}
        self.assertEqual(len(before), 3)
        self.announce("SML003", "hall/motion")
        self.assertEqual({s.id_v2 for s in sensors.values()}, before)
        self.assertEqual({s.protocol_cfg["friendly_name"] for s in sensors.values()}, {"hall/motion"})
        self.assertEqual(mqtt.getObject("hall/motion").type, "ZLLPresence")

    def test_removing_motion_sensor_cleans_up_siblings_without_finalizer_errors(self):
        self.announce("SML003", "hall")
        self.assertEqual(len(self.bridge["sensors"]), 3)
        gc.collect()
        errors = []
        with patch.object(sys, "unraisablehook", lambda arg: errors.append(str(arg.exc_value))):
            self.bridge["sensors"].clear()
            gc.collect()
        self.assertEqual(errors, [])

    def test_tap_dial_rename_keeps_button_and_rotation_separate(self):
        self.announce("RDM002", "dial")
        parts = {s.type: s for s in self.bridge["sensors"].values()}
        self.report("dial", {"action": "button_1_press_release"})
        self.behaviors.assert_called_once_with(parts["ZLLSwitch"])
        self.behaviors.reset_mock()
        self.announce("RDM002", "office/dial")
        self.report("office/dial", {"action": "brightness_step_up"})
        self.report("office/dial", {"action": "button_2_press_release"})
        self.assertEqual([c.args[0].type for c in self.behaviors.call_args_list],
                         ["ZLLRelativeRotary", "ZLLSwitch"])
        self.assertEqual(parts["ZLLSwitch"].state["buttonevent"], 2002)

    def test_renamed_dimmer_ignores_late_release_on_old_topic(self):
        self.announce("RWL021", "desk")
        self.report("desk", {"action": "on_press_release"})
        self.behaviors.assert_called_once()
        self.behaviors.reset_mock()
        self.announce("RWL021", "office/desk")
        self.report("desk", {"action": "on_press_release"})
        self.behaviors.assert_not_called()
        self.report("office/desk", {"action": "off_press_release"})
        self.behaviors.assert_called_once()
        self.assertEqual(len(self.bridge["sensors"]), 1)


if __name__ == "__main__":
    unittest.main()
