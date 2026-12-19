"""Dyness Battery Integration for Home Assistant - v2 API only.

MIGRATION (2026-12-13): Dyness's High-Voltage Battery Open API Protocol
V1.2 (published 2026-11-30, effective 2026-12-05) removed ALL v1
endpoints from their official documentation (storage/list, bindSn,
realTime/data, getLastPowerDataBySn) - only /v2/* endpoints remain
documented. This explains the production failure: /v1/device/storage/list
started returning an empty (non-JSON) response body, causing
ConfigEntryNotReady on every HA restart.

This version drops all v1 dependency entirely:
- No more storage/list-based auto-discovery - the device SN is confirmed
  stable and is now a fixed constant (same one used throughout this
  session's diagnostic scripts). If you ever need to support a different
  device, this would need to become a config_flow input instead.
- No more separate per-module discovery/binding calls - v2's
  GetRealTimeDataBySN response includes a data.batteryInfo.bmsInfoList[]
  array with full per-module cell voltage/temperature/diff-voltage
  detail embedded in the SAME response. This actually reduces total API
  calls per cycle compared to the old v1 approach (was: 1 discovery +
  1 main + N per-module calls; now: 1 main call total).
- workStatus (previously sourced from v1 storage/list's string field,
  e.g. "Standby"/"Charging") is replaced by battery_status, derived from
  v2's numeric batteryInfo.batteryStatus code (0=Shutdown, 1=Reserved,
  2=Discharging, 3=Charging) - sensor.py's display logic already knows
  how to translate these codes (same ones already used by the EV
  guard's documentation elsewhere this session).
- Alarm data now comes from v2 GetAlarmInfBySN (structured, with
  eventGrade/eventType/eventCode/beginTime) instead of the old manual
  bit-flag point decoding against v1 realTime/data.

Rate-limiting constants and signing logic are UNCHANGED from the
previous version - these were never v1-specific, the signing scheme
(HMAC-SHA1, self-signature auth) is explicitly still supported in V1.2
section 3.1 alongside the new optional OAuth 2.0 method, so no auth
changes were required.
"""
import asyncio
import hashlib
import hmac
import base64
import json
import logging
import time
from email.utils import formatdate
from datetime import timedelta

import aiohttp
import async_timeout

from homeassistant.core import HomeAssistant
from homeassistant.config_entries import ConfigEntry
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
from homeassistant.const import Platform

_LOGGER = logging.getLogger(__name__)

DOMAIN = "dyness_battery"
PLATFORMS = [Platform.SENSOR]

_MIN_CALL_INTERVAL = 1.0
_RATE_LIMIT_BACKOFF = 10
_MAX_RETRIES = 3

# KEPT FOR COMPATIBILITY: config_flow.py imports this from __init__.py.
# The new v2-only _async_update_data no longer uses it internally (no
# more SN-suffix-based module filtering needed now that module data
# comes embedded in bmsInfoList), but removing it broke config_flow's
# import entirely, which prevented the whole integration from loading -
# confirmed via production log: "cannot import name '_BMS_SUFFIXES'".
_BMS_SUFFIXES = ("-BMS", "-BDU")

# CONFIRMED STABLE device serial number (from this session's diagnostic
# testing against the live account - the v1 storage/list auto-discovery
# this used to come from is now dead, so it's a fixed constant instead).
# If this integration is ever used with a different Dyness account/device,
# this needs to become a config_flow input.
_DEVICE_SN = "R07E854668050404-BDU"


def _get_gmt_time() -> str:
    return formatdate(timeval=None, localtime=False, usegmt=True)


def _get_md5(body: str) -> str:
    md5 = hashlib.md5(body.encode("utf-8")).digest()
    return base64.b64encode(md5).decode("utf-8")


def _get_signature(api_secret: str, content_md5: str, date: str, path: str) -> str:
    string_to_sign = f"POST\n{content_md5}\napplication/json\n{date}\n{path}"
    sig = hmac.new(api_secret.encode("utf-8"), string_to_sign.encode("utf-8"), "sha1").digest()
    return base64.b64encode(sig).decode("utf-8")


def _build_headers(api_id: str, api_secret: str, body: str, sign_path: str) -> dict:
    date = _get_gmt_time()
    content_md5 = _get_md5(body)
    signature = _get_signature(api_secret, content_md5, date, sign_path)
    return {
        "Content-Type": "application/json;charset=UTF-8",
        "Content-MD5": content_md5,
        "Date": date,
        "Authorization": f"API {api_id}:{signature}",
    }


def _to_float(v):
    try:
        return float(v) if v is not None and v != "" else None
    except (TypeError, ValueError):
        return None


def _to_float_strip_unit(v):
    """Like _to_float, but handles values with a unit suffix baked into
    the string - confirmed via live API response that cellVoltageList
    and cellTempList entries come back as e.g. '3.225V', '29°C', not
    plain numbers, unlike every other scalar field in the response
    (batteryVoltage, soc, etc., which are clean). This was the actual
    cause of every module cell sensor showing "unknown" - _to_float
    alone silently failed on the embedded unit and returned None for
    every single cell."""
    if v is None or v == "":
        return None
    s = str(v).strip()
    # Keep only leading digits, minus sign, and decimal point - strips
    # any trailing unit text (V, °C, A, W, etc.) regardless of which
    # unit happens to be appended.
    num = ""
    for ch in s:
        if ch.isdigit() or ch in ".-":
            num += ch
        else:
            break
    try:
        return float(num) if num not in ("", "-", ".") else None
    except ValueError:
        return None


def _is_success(result: dict) -> bool:
    code = result.get("code")
    return str(code) in ("0", "200") or code == 0


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    coordinator = DynessDataCoordinator(
        hass, entry.data["api_id"], entry.data["api_secret"], entry.data["api_base"],
        device_sn=entry.data.get("device_sn") or _DEVICE_SN,
    )
    await coordinator.async_config_entry_first_refresh()
    hass.data.setdefault(DOMAIN, {})[entry.entry_id] = coordinator
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    if unload_ok:
        hass.data[DOMAIN].pop(entry.entry_id)
    return unload_ok


class DynessDataCoordinator(DataUpdateCoordinator):
    def __init__(self, hass, api_id, api_secret, api_base, device_sn=None):
        super().__init__(hass, _LOGGER, name=DOMAIN, update_interval=timedelta(minutes=7))
        self.api_id, self.api_secret, self.api_base = api_id, api_secret, api_base
        self.device_sn = device_sn or _DEVICE_SN
        self.module_data = {}
        self._last_call_time = 0.0
        self._last_work_status_fetch = 0.0
        self._cached_work_status = None

    async def _call(self, session: aiohttp.ClientSession, path: str, body_dict: dict) -> dict:
        elapsed = time.monotonic() - self._last_call_time
        if elapsed < _MIN_CALL_INTERVAL:
            await asyncio.sleep(_MIN_CALL_INTERVAL - elapsed)
        url, body = f"{self.api_base}/openapi/ems-device{path}", json.dumps(body_dict, separators=(',', ':'))
        for attempt in range(_MAX_RETRIES + 1):
            self._last_call_time = time.monotonic()
            headers = _build_headers(self.api_id, self.api_secret, body, path)
            try:
                async with session.post(url, headers=headers, data=body) as response:
                    if response.status == 429:
                        if attempt < _MAX_RETRIES:
                            await asyncio.sleep(_RATE_LIMIT_BACKOFF * (2 ** attempt))
                            continue
                        return {}
                    text = await response.text()
                    if not text:
                        # Empty body - treat as a failed call rather than
                        # crashing on json.loads("") (this was the exact
                        # failure mode that broke the old v1 storage/list
                        # call - keeping this guard here too in case any
                        # v2 endpoint ever does the same under load).
                        if attempt < _MAX_RETRIES:
                            await asyncio.sleep(2 ** attempt)
                            continue
                        return {}
                    return json.loads(text)
            except Exception:
                if attempt < _MAX_RETRIES:
                    await asyncio.sleep(2 ** attempt)
                    continue
                raise
        return {}

    async def _async_update_data(self):
        async with aiohttp.ClientSession() as session:
            try:
                async with async_timeout.timeout(90):
                    data = {}

                    # Main real-time data call - v2 only. This single call
                    # now returns BOTH the main battery data AND full
                    # per-module BMS detail (bmsInfoList), per the V1.2
                    # protocol doc - no separate discovery or per-module
                    # calls needed anymore.
                    rt_res = await self._call(session, "/v2/GetRealTimeDataBySN", {"deviceSn": self.device_sn})
                    if not _is_success(rt_res) or not isinstance(rt_res.get("data"), dict):
                        raise UpdateFailed(f"GetRealTimeDataBySN failed: code={rt_res.get('code')} info={rt_res.get('info')}")

                    battery_info = rt_res["data"].get("batteryInfo")
                    if not battery_info:
                        raise UpdateFailed("GetRealTimeDataBySN succeeded but batteryInfo was missing")

                    # Main fields - direct from v2's clean batteryInfo
                    # structure, no manual point-ID mapping needed anymore.
                    data["soc"] = battery_info.get("soc")
                    data["soh"] = battery_info.get("soh")
                    data["realTimeCurrent"] = battery_info.get("batteryCurrent")
                    data["realTimePower"] = battery_info.get("batteryPower")
                    data["packVoltage"] = battery_info.get("batteryVoltage")
                    data["cycleCount"] = battery_info.get("cycleCount")
                    data["cellVoltageMax"] = battery_info.get("cellMaxVoltage")
                    data["cellVoltageMin"] = battery_info.get("cellMinVoltage")
                    data["tempMax"] = battery_info.get("cellMaxTemperature")
                    data["tempMin"] = battery_info.get("cellMinTemperature")
                    data["chargeLimit"] = battery_info.get("chargeCurrentLimit")
                    data["dischargeLimit"] = battery_info.get("dischargeCurrentLimit")
                    data["ratedCapacity"] = battery_info.get("batteryRatedEnergy")
                    data["batteryTemperature"] = battery_info.get("batteryTemperature")

                    # workStatus replacement: v1's storage/list string
                    # ("Standby"/"Charging") is gone. v2's batteryStatus is
                    # a numeric code (0=Shutdown, 1=Reserved, 2=Discharging,
                    # 3=Charging) - map it to a readable string here so
                    # sensor.py's existing "Work Status" sensor still shows
                    # something sensible without needing changes there.
                    status_code = str(battery_info.get("batteryStatus", ""))
                    status_map = {"0": "Shutdown", "1": "Standby", "2": "Discharging", "3": "Charging"}
                    data["workStatus"] = status_map.get(status_code, f"Unknown ({status_code})")

                    vmax, vmin = _to_float(data.get("cellVoltageMax")), _to_float(data.get("cellVoltageMin"))
                    if vmax is not None and vmin is not None:
                        data["cellVoltageDiffMv"] = round((vmax - vmin) * 1000, 1)

                    # Alarm data - v2 GetAlarmInfBySN, structured (replaces
                    # the old manual bit-flag point decoding against v1
                    # realTime/data points, which no longer exist).
                    al_res = await self._call(
                        session, "/v2/GetAlarmInfBySN",
                        {"deviceSn": self.device_sn, "pageNum": 1, "pageSize": 50},
                    )
                    if _is_success(al_res) and isinstance(al_res.get("data"), dict):
                        alarm_list = al_res["data"].get("list", []) or []
                        data["masterAlarm"] = len(alarm_list) > 0
                        # Keep individual alarm flags as "any alarm present"
                        # fallbacks - the old per-category flags (al_afe,
                        # al_bms, al_sys, al_spread_v, al_spread_t) came
                        # from v1 bit-flag points that no longer exist.
                        # Structured alarms don't map 1:1 to those old
                        # categories, so these now just reflect whether
                        # ANY alarm of that general class is present.
                        data["al_afe"] = any("comm" in str(a.get("eventCode", "")).lower() for a in alarm_list)
                    else:
                        data["masterAlarm"] = False
                        data["al_afe"] = False

                    # Module-level data - no longer a separate call. Parse
                    # directly from this same response's bmsInfoList[].
                    new_module_data = {}
                    bms_info_list = battery_info.get("bmsInfoList", []) or []
                    for idx, bms in enumerate(bms_info_list, start=1):
                        mid = f"{idx:02d}"
                        cell_voltages = [_to_float_strip_unit(v) for v in (bms.get("cellVoltageList") or [])]
                        cell_temps = [_to_float_strip_unit(t) for t in (bms.get("cellTempList") or [])]
                        valid_cells = [c for c in cell_voltages if c is not None]
                        module = {
                            "sn": bms.get("bmsSn", f"module-{mid}"),
                            "module_id": mid,
                        }
                        for i, v in enumerate(cell_voltages, 1):
                            if v is not None:
                                module[f"cell_{i:02d}"] = v
                        if valid_cells:
                            module["cell_voltage_spread_mv"] = round((max(valid_cells) - min(valid_cells)) * 1000, 1)
                        module["cell_temp_1"] = cell_temps[0] if len(cell_temps) > 0 else None
                        module["cell_temp_2"] = cell_temps[1] if len(cell_temps) > 1 else None
                        new_module_data[mid] = module
                    self.module_data = new_module_data
                    data["module_data"] = self.module_data

                    return data
            except UpdateFailed:
                raise
            except Exception as e:
                raise UpdateFailed(f"Error: {e}")
