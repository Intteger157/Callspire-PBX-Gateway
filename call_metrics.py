"""Call timing from Miko CDR and hangup attribution from positive evidence."""

import asyncio
import json
import logging
import re
import sqlite3
from collections import defaultdict
from datetime import datetime, timedelta

import permissions_db
from ami_client import _read_response

_LOG = logging.getLogger(__name__)
_ENDPOINT_CHANNEL = re.compile(r"(?:PJSIP|SIP)/(.+)-[0-9a-fA-F]+$")


def _endpoint(channel: str) -> str:
    match = _ENDPOINT_CHANNEL.fullmatch(channel)
    return match[1].removesuffix("-WS") if match else ""


def _digits(number: str) -> str:
    return "".join(char for char in number if char.isdigit())


def _time(value: str | None) -> datetime | None:
    try:
        # Miko timestamps are PBX wall time. Compare all legs on that clock.
        return datetime.fromisoformat(value).replace(tzinfo=None) if value else None
    except ValueError:
        return None


def _end_time(leg: dict) -> datetime | None:
    end = _time(leg.get("endtime"))
    if end is not None:
        return end
    start = _time(leg.get("start"))
    duration = int(leg.get("duration") or 0)
    return start + timedelta(seconds=duration) if start is not None and duration > 0 else None


def call_timing(legs: list[dict], direction: str, phone: str, extensions: set[str]) -> tuple[int | None, int | None]:
    """Wait and talk seconds based on legs that connect the parties."""
    if direction == "outgoing":
        # The operator's callback and Local setup legs can start before the client is dialed.
        target = _digits(phone)
        legs = [leg for leg in legs if target and _digits(leg.get("dst_num") or "") == target]
        trunk = [leg for leg in legs if _is_trunk(leg.get("dst_chan") or "", leg.get("to_account") or leg.get("trunk") or "")]
        if trunk:
            legs = trunk
    starts = [stamp for leg in legs if (stamp := _time(leg.get("start"))) is not None]
    if not starts:
        return None, None
    start = min(starts)
    answers = []
    intervals = []
    talk_lengths = []
    for leg in legs:
        if (leg.get("disposition") or "").upper() != "ANSWERED":
            continue
        if (leg.get("appname") or "").lower() in {"queue", "voicemail", "playback", "background", "ivr"}:
            continue
        channel = leg.get("dst_chan") or ""
        if direction == "incoming":
            endpoint = _endpoint(channel) if channel else (leg.get("dst_num") or "").removesuffix("-WS")
            if endpoint not in extensions and (extensions or not endpoint.isdigit()):
                continue
        if channel.upper().startswith("VOICEMAIL"):
            continue
        length = max(0, int(leg.get("billsec") or 0))
        talk_lengths.append(length)
        answer = _time(leg.get("answer"))
        if answer is not None and answer >= start:
            answers.append(answer)
            end = _end_time(leg)
            if end is None:
                end = answer + timedelta(seconds=length)
            if end >= answer:
                intervals.append((answer, end))
    if talk_lengths:
        # Merge overlapping legs from queues/transfers. With missing timestamps,
        # the longest participant leg is the conservative duration available.
        talk = _covered_seconds(intervals) if len(intervals) == len(talk_lengths) else max(talk_lengths)
        wait = int((min(answers) - start).total_seconds()) if len(answers) == len(talk_lengths) else None
        return wait, talk
    ends = [end for leg in legs if (end := _end_time(leg)) is not None and end >= start]
    wait = int((max(ends) - start).total_seconds()) if ends else None
    return wait, None


def _covered_seconds(intervals: list[tuple[datetime, datetime]]) -> int:
    total = timedelta()
    current_end = None
    for start, end in sorted(intervals):
        if current_end is not None:
            start = max(start, current_end)
        if end > start:
            total += end - start
        current_end = max(start, end)
    return int(total.total_seconds())


def _is_trunk(channel: str, account: str) -> bool:
    endpoint = _endpoint(channel).upper()
    return any(value.startswith(("SIP-", "TRUNK")) for value in (endpoint, account.upper()))


def _leg_endpoints(row: dict):
    end = _end_time(row)
    for side, account in (("src", "from_account"), ("dst", "to_account")):
        yield row.get(f"{side}_chan") or "", row.get(f"{side}_call_id") or "", row.get(account) or "", end


def apply_hangup_signals(calls: list[dict], rows: list[dict], extensions: set[str]) -> None:
    external = {call["linkedid"]: call for call in calls if call["linkedid"] and call["direction"] != "internal"}
    if not external:
        return
    by_call = defaultdict(list)
    for row in rows:
        linkedid = (row.get("linkedid") or "").strip()
        if linkedid in external:
            by_call[linkedid].extend(_leg_endpoints(row))
    pbx_signals = permissions_db.get_pbx_hangup_channels(external)
    app_signals = permissions_db.get_operator_hangups(
        {call_id for legs in by_call.values() for _, call_id, _, _ in legs if call_id}
    )
    for linkedid, call in external.items():
        roles = set()
        channels = pbx_signals.get(linkedid, set())
        legs = by_call[linkedid]
        # An operator on an earlier transfer leg can hang up while the call continues.
        # Anchor the attribution to the last leg on the customer's trunk, when present.
        trunk_ends = [end for channel, _, account, end in legs if end is not None and _is_trunk(channel, account)]
        last_end = max(trunk_ends, default=None)
        for channel, call_id, account, end in legs:
            if last_end is not None and end is not None and last_end - end > timedelta(seconds=2):
                continue
            operator_ext = _endpoint(channel)
            if operator_ext and (operator_ext in extensions or operator_ext == call["ext"]):
                if channel in channels or operator_ext in app_signals.get(call_id, set()):
                    roles.add("operator")
            elif channel in channels and _is_trunk(channel, account):
                roles.add("client")
        if len(roles) == 1:
            call["hangup_by"] = roles.pop()


def _cel_hangup(frame: dict[str, str]) -> tuple[str, str] | None:
    if frame.get("event") != "CEL" or frame.get("eventname") != "HANGUP":
        return None
    try:
        extra = json.loads(frame.get("extra", ""))
    except ValueError:
        return None
    if not isinstance(extra, dict) or extra.get("hangupcause") != 16:
        return None
    linkedid = frame.get("linkedid", "")
    channel = extra.get("hangupsource")
    if linkedid and isinstance(channel, str) and _endpoint(channel):
        return linkedid, channel
    return None


async def collect_pbx_hangups() -> None:
    """Keep a dedicated AMI connection for CEL. Reconnect after gateway/PBX restarts."""
    last_error = None
    while True:
        writer = None
        try:
            config = permissions_db.get_ami_config()
            username, secret = config["username"], config["secret"]
            if username and secret:
                if any(char in username + secret for char in "\r\n"):
                    raise ValueError("Invalid AMI credentials")
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(config["host"], config["port"]), timeout=10,
                )
                await asyncio.wait_for(reader.readline(), timeout=10)
                writer.write(
                    f"Action: Login\r\nUsername: {username}\r\nSecret: {secret}\r\nEvents: cel\r\n\r\n".encode()
                )
                await writer.drain()
                reply = await _read_response(reader, 10)
                if not reply.lower().startswith("response: success"):
                    raise ConnectionError("AMI login denied for CEL")
                last_error = None
                clock = asyncio.get_running_loop()
                next_config_check = clock.time() + 30
                while not reader.at_eof():
                    # Poll configuration on idle connections and after each frame.
                    try:
                        raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=30)
                    except asyncio.TimeoutError:
                        raw = b""
                    if clock.time() >= next_config_check:
                        if permissions_db.get_ami_config() != config:
                            break
                        next_config_check = clock.time() + 30
                    if not raw:
                        continue
                    frame = {}
                    for line in raw.decode(errors="replace").splitlines():
                        key, separator, value = line.partition(":")
                        if separator:
                            frame[key.lower()] = value.strip()
                    if evidence := _cel_hangup(frame):
                        await asyncio.to_thread(permissions_db.save_pbx_hangup, *evidence)
                if reader.at_eof():
                    raise ConnectionError("AMI CEL connection closed")
        except (OSError, EOFError, ValueError, sqlite3.Error, asyncio.LimitOverrunError) as exc:
            if str(exc) != last_error:
                _LOG.warning("Could not receive Asterisk CEL: %s", exc)
                last_error = str(exc)
        finally:
            if writer:
                writer.close()
        await asyncio.sleep(10)
