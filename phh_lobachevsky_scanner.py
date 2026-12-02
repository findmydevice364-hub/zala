
#!/usr/bin/env python3
# coding: utf-8
"""
==============================================================================
Project:         findmydevice364-hub_lab
Owner:           #Phoenix89S_Lab©
Public Name:     Phoenix Hub "Baryshnikov"

Module:          SKALA / Lobachevsky Read-Only Donor-Pool Cartographer

Version:         3.9.0-alpha.3
Version Code:    31.9.0.3
Build ID:        P3100-A3-20261202
Release:         ALPHA
Revision:        30-SOURCE-DREG-DUAL-SEMANTIC-TECH-SPLIT

OUTPUT:
    logs/SKALA_MAP.txt
    logs/SKALA_TECHNICAL.txt

REPORT 1 — SKALA_MAP.txt:
    Channel names
    tvg-id
    tvg-name
    EXTINF display names
    Name variants
    Alias hypotheses
    group-title
    Group/category membership
    Cross-group identity intersections
    Cross-source semantic intersections
    Semantic multidimensional similarity
    Semantic Poincare map
    Semantic occurrence provenance

REPORT 2 — SKALA_TECHNICAL.txt:
    Source acquisition
    HTTP status and retries
    Download sizes and line counts
    Original stream URLs
    Exact URL repetitions
    Domains and URL schemes
    File extensions and stream formats
    Technical URL indicators
    Technical warnings
    Source parsing anomalies
    Technical statistics
    Technical integrity

POLICY:
    READ-ONLY.
    No playlist modifications.
    No automatic alias merging.
    No automatic category reassignment.
    No channel deletion.
    Original occurrences and provenance are preserved.

IMPORTANT:
    MAP and TECHNICAL use one shared source inventory.
    Their analytical dimensions are strictly separated.
    Technical records are linked by occurrence number, donor and line.
    Poincare coordinates are exploratory structural coordinates.
    They are not claimed to be an isometric embedding.
==============================================================================
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import math
import os
import re
import socket
import time
import uuid
import urllib.request
import urllib.error

from collections import defaultdict, Counter
from typing import Any, Iterable, Mapping, Optional, Sequence
from urllib.parse import quote, urlsplit, urlunsplit


# =============================================================================
# VERSION AND OUTPUT
# =============================================================================

VERSION = "3.9.0-alpha.3"
VERSION_CODE = "31.9.0.3"
BUILD_ID = "P3100-A3-20261202"
RELEASE_CHANNEL = "ALPHA"
REVISION = "30-SOURCE-DREG-DUAL-SEMANTIC-TECH-SPLIT"

PROJECT_NAME = 'Phoenix Hub "Baryshnikov"'
SCRIPT_NAME = "phh_lobachevsky_scanner.py"

MAP_FILENAME = "SKALA_MAP.txt"
TECHNICAL_FILENAME = "SKALA_TECHNICAL.txt"

GENERIC_GROUP_NAMES = {
    "entertainment",
    "global",
    "general",
    "misc",
    "miscellaneous",
    "various",
    "other",
    "others",
    "uncategorized",
    "общее",
    "разное",
    "прочее",
    "прочие",
}


# =============================================================================
# COMMON HELPERS
# =============================================================================

def clean(value: Any) -> str:
    return "" if value is None else str(value).strip()


def quoted(value: Any) -> str:
    return json.dumps(
        "" if value is None else str(value),
        ensure_ascii=False,
    )


def sort_key(value: Any) -> str:
    return str(value).casefold()


def unique(values: Iterable[Any]) -> list[str]:
    result = []
    seen = set()

    for value in values:
        value = clean(value)

        if value and value not in seen:
            seen.add(value)
            result.append(value)

    return result


def normalized_name(value: str) -> str:
    value = clean(value).casefold().replace("ё", "е")
    value = re.sub(r"\s+", " ", value)
    return value.strip()


def attr(extinf: str, name: str) -> str:
    if not extinf:
        return ""

    pattern = (
        r'(?<![\w-])'
        + re.escape(name)
        + r'\s*=\s*(["\'])(.*?)\1'
    )

    match = re.search(pattern, extinf, re.IGNORECASE)

    return match.group(2).strip() if match else ""


def identity_key(
    tvg_id: str,
    tvg_name: str,
    display_name: str,
    fallback_name: str,
) -> str:
    """
    Conservative semantic identity.

    Priority:
        1. tvg-id
        2. tvg-name
        3. display-name
        4. fallback name

    This is a candidate key, not proof of channel equivalence.
    """

    if tvg_id:
        return "tvg-id:" + normalized_name(tvg_id)

    candidate = (
        tvg_name
        or display_name
        or fallback_name
    )

    candidate = normalized_name(candidate)

    return "name:" + candidate if candidate else ""


def normalize_request_url(url: str) -> str:
    """
    Prepare URL for HTTP request.

    Original URL is preserved separately in the inventory.
    """

    parts = urlsplit(clean(url))

    path = quote(
        parts.path,
        safe="/:@!$&'()*+,;=-._~%",
    )

    query = quote(
        parts.query,
        safe="=&?/:@!$'()*+,;%-._~",
    )

    return urlunsplit((
        parts.scheme,
        parts.netloc,
        path,
        query,
        parts.fragment,
    ))


def atomic_write_pair(
    map_path: str,
    map_content: str,
    technical_path: str,
    technical_content: str,
) -> None:
    """
    Prepare both complete temporary reports before replacement.

    Each os.replace is atomic individually.
    A filesystem does not provide a general atomic transaction
    spanning two independent files.
    """

    pairs = (
        (map_path, map_content),
        (technical_path, technical_content),
    )

    temporary_paths = []

    try:
        for path, content in pairs:
            directory = os.path.dirname(path) or "."
            os.makedirs(directory, exist_ok=True)

            temporary = path + ".tmp"

            with open(
                temporary,
                "w",
                encoding="utf-8",
                newline="\n",
            ) as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())

            temporary_paths.append((temporary, path))

        for temporary, destination in temporary_paths:
            os.replace(temporary, destination)

    except Exception:
        for temporary, _ in temporary_paths:
            try:
                if os.path.exists(temporary):
                    os.remove(temporary)
            except OSError:
                pass

        raise


def safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return default


# =============================================================================
# DONOR REGISTRY — 30 SOURCES
# =============================================================================

_DEFAULT_SOURCES = [
    (
        "PHOENIX_NGENIX",
        "https://raw.githubusercontent.com/Phoenix89S/IpTV_playlist_2026Ru/main/ngenix_found_1.m3u",
        False,
    ),
    (
        "FREE_TV_RUSSIA",
        "https://raw.githubusercontent.com/Free-TV/IPTV/refs/heads/master/playlists/playlist_russia.m3u8",
        False,
    ),
    (
        "PHOENIX_SUPER_RTRS",
        "https://raw.githubusercontent.com/Phoenix89S/Mir-IpTV-Ru-/main/Super_RTRS_2026.m3u",
        False,
    ),
    (
        "PHOENIX_TEST_CHANNELS",
        "https://raw.githubusercontent.com/Phoenix89S/IpTV_playlist_2026Ru/gh-pages/test_channels.m3u",
        False,
    ),
    (
        "IPTV_ORG_UA_AVTO",
        "https://iptv.org.ua/iptv/avto-full.m3u",
        False,
    ),
    (
        "SMART_IPTV_RUSSIA",
        "https://smart-iptv.ru/russia.m3u",
        False,
    ),
    (
        "DMITRYI55_RUIPTV",
        "https://raw.githubusercontent.com/Dmitryi55/ruIPTV/main/IPTVru.m3u",
        False,
    ),
    (
        "ZALA_N",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/zala_N.m3u",
        False,
    ),
    (
        "ZALA_AGGREGATED_MASTER",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/find_output/04_final/AGGREGATED_MASTER.m3u",
        False,
    ),
    (
        "CHEBUR",
        "https://raw.githubusercontent.com/spartvan/iptvrus/dh-pages/Чебур.NET_2.m3u",
        False,
    ),
    (
        "VVV1NEGRET_IPTVRU",
        "https://raw.githubusercontent.com/vvv1negret/iptvru/main/IPTVru.m3u",
        False,
    ),
    (
        "ARTEM_ART998_IPTVRU",
        "https://raw.githubusercontent.com/artem-art998/IPTVru/main/iptv126.m3u",
        False,
    ),
    (
        "DISNEY_HLS",
        "https://raw.githubusercontent.com/kanaldisneyplus/Disney_iptvRU/main/hls/playlist.m3u8",
        False,
    ),
    (
        "HVK_CONTROL",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/hvk.m3u",
        True,
    ),
    (
        "ZALA_CHANNELS_INVENTORY",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/find_output/03_channels/channels_inventory.m3u",
        False,
    ),
    (
        "ZALA_ALISKA",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/Aliska.m3u",
        False,
    ),
    (
        "VASIL_PLAYLIST",
        "https://raw.githubusercontent.com/vasil133767-afk/my-iptv/main/playlist.m3u",
        False,
    ),
    (
        "OSOBO_B",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/B.m3u",
        False,
    ),
    (
        "OSOBO_DDD",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/DDD.m3u",
        False,
    ),
    (
        "OSOBO_HH1",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/HH%20(1).m3u",
        False,
    ),
    (
        "OSOBO_HH",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/HH.m3u",
        False,
    ),
    (
        "OSOBO_PL1",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/PL1.m3u",
        False,
    ),
    (
        "OSOBO_RAPID",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/RAPID.m3u",
        False,
    ),
    (
        "OSOBO_RO",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/RO.m3u",
        False,
    ),
    (
        "OSOBO_T",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/T.m3u",
        False,
    ),
    (
        "OSOBO_CHANNELS",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/channels.m3u",
        False,
    ),
    (
        "OSOBO_LIST",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/list.m3u",
        False,
    ),
    (
        "OSOBO_PLAYLIST2",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/playlist(2).m3u",
        False,
    ),
    (
        "OSOBO_PLAYLIST",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/playlist.m3u",
        False,
    ),
    (
        "OSOBO_WET",
        "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/weT.m3u",
        False,
    ),
]


_ENV_NAMES = [
    "SOURCE_URL",
    "SECOND_SOURCE_URL",
    "THIRD_SOURCE_URL",
    "TEST_CHANNELS_URL",
    "FIFTH_SOURCE_URL",
    "SIXTH_SOURCE_URL",
    "SEVENTH_SOURCE_URL",
    "EIGHTH_SOURCE_URL",
    "NINTH_SOURCE_URL",
    "CHEBUR_SOURCE_URL",
    "ELEVENTH_SOURCE_URL",
    "TWELFTH_SOURCE_URL",
    "DISNEY_SOURCE_URL",
    "HVK_CONTROL_SOURCE_URL",
    "CHANNELS_INVENTORY_SOURCE_URL",
    "ALISKA_SOURCE_URL",
    "VASIL_SOURCE_URL",
    "OSOBO_B_SOURCE_URL",
    "OSOBO_DDD_SOURCE_URL",
    "OSOBO_HH1_SOURCE_URL",
    "OSOBO_HH_SOURCE_URL",
    "OSOBO_PL1_SOURCE_URL",
    "OSOBO_RAPID_SOURCE_URL",
    "OSOBO_RO_SOURCE_URL",
    "OSOBO_T_SOURCE_URL",
    "OSOBO_CHANNELS_SOURCE_URL",
    "OSOBO_LIST_SOURCE_URL",
    "OSOBO_PLAYLIST2_SOURCE_URL",
    "OSOBO_PLAYLIST_SOURCE_URL",
    "OSOBO_WET_SOURCE_URL",
]


SOURCES = [
    (
        name,
        os.environ.get(env_name, default_url).strip(),
        is_hvk,
    )
    for (name, default_url, is_hvk), env_name
    in zip(_DEFAULT_SOURCES, _ENV_NAMES)
]


# =============================================================================
# RUNTIME CONFIGURATION
# =============================================================================

FETCH_TIMEOUT = max(
    3,
    safe_int(os.environ.get("SKALA_FETCH_TIMEOUT", "35"), 35),
)

FETCH_ATTEMPTS = max(
    1,
    safe_int(os.environ.get("SKALA_FETCH_ATTEMPTS", "3"), 3),
)

MAX_SOURCE_WORKERS = max(
    1,
    safe_int(os.environ.get("SKALA_MAX_SOURCE_WORKERS", "10"), 10),
)

MAX_SOURCE_BYTES = max(
    1024 * 1024,
    safe_int(
        os.environ.get(
            "SKALA_MAX_SOURCE_BYTES",
            str(40 * 1024 * 1024),
        ),
        40 * 1024 * 1024,
    ),
)

LOG_DIR = os.environ.get("SKALA_LOG_DIR", "logs")


# =============================================================================
# DOWNLOAD AND M3U PARSING
# =============================================================================

def decode_payload(payload: bytes) -> str:
    if payload.startswith((b"\xff\xfe", b"\xfe\xff")):
        return payload.decode("utf-16", errors="replace")

    for encoding in ("utf-8-sig", "cp1251", "utf-16"):
        try:
            return payload.decode(encoding)
        except UnicodeDecodeError:
            continue

    return payload.decode("utf-8", errors="replace")


def parse_m3u(
    text: str,
    source_name: str,
) -> tuple[list[dict[str, Any]], dict[str, int]]:

    lines = text.splitlines()
    entries = []

    extinf_count = 0
    without_url = 0
    directive_count = 0

    index = 0

    while index < len(lines):
        line = lines[index].strip().lstrip("\ufeff")

        if not line.upper().startswith("#EXTINF:"):
            index += 1
            continue

        extinf_line = index + 1
        extinf_count += 1
        extinf = line

        next_index = index + 1
        stream_url = ""

        while next_index < len(lines):
            candidate = (
                lines[next_index]
                .strip()
                .lstrip("\ufeff")
            )

            if not candidate:
                next_index += 1
                continue

            if candidate.upper().startswith("#EXTINF:"):
                break

            if candidate.startswith("#"):
                directive_count += 1
                next_index += 1
                continue

            stream_url = candidate
            break

        if stream_url:
            display_name = (
                extinf.split(",", 1)[1].strip()
                if "," in extinf
                else ""
            )

            entries.append({
                "extinf": extinf,
                "name": display_name or attr(extinf, "tvg-name"),
                "url": stream_url,
                "source": source_name,
                "source_line": extinf_line,
            })

            index = next_index + 1

        else:
            without_url += 1
            index = max(index + 1, next_index)

    return entries, {
        "lines": len(lines),
        "extinf_records": extinf_count,
        "paired_records": len(entries),
        "extinf_without_url": without_url,
        "directives": directive_count,
    }


def fetch_one(
    source: tuple[str, str, bool],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:

    name, url, is_hvk = source

    result = {
        "name": name,
        "url": url,
        "is_hvk": bool(is_hvk),
        "status": "FAILED",
        "http_status": "",
        "bytes": 0,
        "lines": 0,
        "extinf_records": 0,
        "paired_records": 0,
        "extinf_without_url": 0,
        "directives": 0,
        "attempts": 0,
        "error": "",
    }

    if not url:
        result["error"] = "Empty source URL"
        return [], result

    request_url = normalize_request_url(url)
    last_error = ""

    for attempt in range(1, FETCH_ATTEMPTS + 1):
        result["attempts"] = attempt

        try:
            request = urllib.request.Request(
                request_url,
                headers={
                    "User-Agent": (
                        "Phoenix-Hub-SKALA-Lobachevsky/3.9 "
                        "(read-only metadata scanner)"
                    ),
                    "Accept": (
                        "application/vnd.apple.mpegurl, "
                        "audio/x-mpegurl, text/plain, */*"
                    ),
                    "Cache-Control": "no-cache",
                },
            )

            with urllib.request.urlopen(
                request,
                timeout=FETCH_TIMEOUT,
            ) as response:
                status = getattr(response, "status", 200)
                payload = response.read(MAX_SOURCE_BYTES + 1)

            if len(payload) > MAX_SOURCE_BYTES:
                raise ValueError(
                    f"Source exceeds {MAX_SOURCE_BYTES} byte limit"
                )

            result["http_status"] = status
            result["bytes"] = len(payload)

            content = decode_payload(payload)
            entries, stats = parse_m3u(content, name)

            result.update(stats)

            result["status"] = (
                "OK"
                if entries
                else "EMPTY_OR_NO_EXTINF_PAIRS"
            )

            return entries, result

        except urllib.error.HTTPError as exc:
            last_error = f"HTTP {exc.code}: {exc.reason}"
            result["http_status"] = exc.code

        except (
            urllib.error.URLError,
            TimeoutError,
            socket.timeout,
        ) as exc:
            last_error = (
                "NETWORK: "
                + str(getattr(exc, "reason", exc))
            )

        except Exception as exc:
            last_error = (
                type(exc).__name__
                + ": "
                + str(exc)
            )

        result["error"] = last_error

        if attempt < FETCH_ATTEMPTS:
            time.sleep(min(2 ** (attempt - 1), 5))

    result["error"] = last_error

    return [], result


def collect_all_sources(
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:

    all_entries = []
    results = []

    print(
        "[SKALA] Starting independent donor acquisition...",
        flush=True,
    )

    with concurrent.futures.ThreadPoolExecutor(
        max_workers=MAX_SOURCE_WORKERS,
        thread_name_prefix="SKALA-SOURCE",
    ) as pool:

        future_map = {
            pool.submit(fetch_one, source): source
            for source in SOURCES
        }

        for future in concurrent.futures.as_completed(future_map):
            source_entries, result = future.result()

            all_entries.extend(source_entries)
            results.append(result)

            print(
                f"[SKALA] {result['name']}: "
                f"{result['status']} | "
                f"{result['paired_records']} pairs | "
                f"{result['bytes']} bytes | "
                f"attempts={result['attempts']}",
                flush=True,
            )

    source_order = {
        item[0]: index
        for index, item in enumerate(SOURCES)
    }

    results.sort(
        key=lambda item: source_order.get(
            item["name"],
            10**9,
        )
    )

    print(
        f"[SKALA] Acquisition complete: {len(all_entries)} records.",
        flush=True,
    )

    return all_entries, results


# =============================================================================
# SHARED OCCURRENCE INVENTORY
# =============================================================================

def build_indexes(
    donor_entries: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:
    """
    Shared raw inventory.

    This function extracts both semantic and technical attributes.
    Report builders below are responsible for keeping the dimensions
    separate. The inventory itself does not merge or modify records.
    """

    groups = defaultdict(list)
    channels = defaultdict(list)
    source_occurrences = Counter()

    occurrences = []
    ungrouped = []
    missing_names = []

    for index, entry in enumerate(donor_entries, 1):
        if not isinstance(entry, Mapping):
            continue

        extinf = clean(entry.get("extinf", ""))
        source = clean(entry.get("source")) or "UNKNOWN_SOURCE"
        source_line = entry.get("source_line", "")
        stream_url = clean(entry.get("url", ""))

        group_title = attr(extinf, "group-title")
        tvg_name = attr(extinf, "tvg-name")
        tvg_id = attr(extinf, "tvg-id")

        display_name = (
            extinf.split(",", 1)[1].strip()
            if "," in extinf
            else ""
        )

        fallback_name = clean(entry.get("name", ""))

        visible_name = (
            display_name
            or tvg_name
            or fallback_name
        )

        channel_identity = identity_key(
            tvg_id,
            tvg_name,
            display_name,
            fallback_name,
        )

        metadata_origin = (
            "SYNTHETIC_DISNEY_HLS"
            if entry.get("hls_manifest")
            else "SOURCE_EXTINF"
        )

        record = {
            "index": index,
            "source": source,
            "source_line": source_line,

            # Semantic attributes.
            "group_title": group_title,
            "tvg_name": tvg_name,
            "tvg_id": tvg_id,
            "display_name": display_name,
            "fallback_name": fallback_name,
            "visible_name": visible_name,
            "identity": channel_identity,

            # Technical attributes.
            "url": stream_url,
            "metadata_origin": metadata_origin,
        }

        occurrences.append(record)
        source_occurrences[source] += 1

        effective_identity = (
            channel_identity
            or "unnamed-occurrence:" + str(index)
        )

        channels[effective_identity].append(record)

        if group_title:
            groups[group_title].append(record)
        else:
            ungrouped.append(record)

        if not visible_name:
            missing_names.append(record)

    return {
        "groups": groups,
        "channels": channels,
        "source_occurrences": source_occurrences,
        "occurrences": occurrences,
        "ungrouped": ungrouped,
        "missing_names": missing_names,
    }


# =============================================================================
# SEMANTIC SIMILARITY AND POINCARE GEOMETRY
# =============================================================================

def jaccard(
    left: set[str],
    right: set[str],
) -> float:

    if not left and not right:
        return 1.0

    union = left | right

    if not union:
        return 0.0

    return len(left & right) / len(union)


def poincare_distance(
    left: tuple[float, float],
    right: tuple[float, float],
) -> float:
    """
    Hyperbolic distance in the unit Poincare disk.

    d(x,y) = arcosh(
        1 + 2|x-y|² / ((1-|x|²)(1-|y|²))
    )
    """

    x1, y1 = left
    x2, y2 = right

    norm_left = x1 * x1 + y1 * y1
    norm_right = x2 * x2 + y2 * y2

    delta = (
        (x1 - x2) ** 2
        + (y1 - y2) ** 2
    )

    denominator = (
        (1.0 - norm_left)
        * (1.0 - norm_right)
    )

    denominator = max(denominator, 1e-15)

    argument = (
        1.0
        + 2.0 * delta / denominator
    )

    argument = max(1.0, argument)

    return math.acosh(argument)


def build_group_profiles(
    groups: Mapping[
        str,
        Sequence[Mapping[str, Any]]
    ],
) -> dict[str, dict[str, set[str]]]:
    """
    SEMANTIC FEATURES ONLY.

    URL, domain, codec, extension and stream format are deliberately
    excluded from the MAP similarity model.
    """

    profiles = {}

    for group_name, items in groups.items():
        profiles[group_name] = {
            "channels": {
                item["identity"]
                for item in items
                if item["identity"]
            },

            "sources": {
                item["source"]
                for item in items
                if item["source"]
            },

            "tvg_ids": {
                normalized_name(item["tvg_id"])
                for item in items
                if item["tvg_id"]
            },

            "names": {
                normalized_name(value)
                for item in items
                for value in (
                    item["display_name"],
                    item["tvg_name"],
                    item["fallback_name"],
                )
                if normalized_name(value)
            },
        }

    return profiles


def multidimensional_similarity(
    left: Mapping[str, set[str]],
    right: Mapping[str, set[str]],
) -> dict[str, float]:
    """
    Semantic similarities are reported independently.

    No arbitrary weighted sum is used as a canonical metric.
    """

    return {
        "channel_identity": jaccard(
            left["channels"],
            right["channels"],
        ),
        "source_provenance": jaccard(
            left["sources"],
            right["sources"],
        ),
        "tvg_id": jaccard(
            left["tvg_ids"],
            right["tvg_ids"],
        ),
        "channel_name": jaccard(
            left["names"],
            right["names"],
        ),
    }


def build_group_relations(
    profiles: Mapping[
        str,
        Mapping[str, set[str]]
    ],
) -> list[dict[str, Any]]:

    names = sorted(profiles, key=sort_key)
    relations = []

    for index, left_name in enumerate(names):
        for right_name in names[index + 1:]:
            left = profiles[left_name]
            right = profiles[right_name]

            components = multidimensional_similarity(
                left,
                right,
            )

            shared_channels = sorted(
                left["channels"] & right["channels"],
                key=sort_key,
            )

            exploratory_score = (
                sum(components.values())
                / len(components)
            )

            if shared_channels or exploratory_score > 0:
                relations.append({
                    "left": left_name,
                    "right": right_name,
                    "shared_channels": shared_channels,
                    "components": components,
                    "exploratory_score": exploratory_score,
                })

    relations.sort(
        key=lambda item: (
            -len(item["shared_channels"]),
            -item["exploratory_score"],
            sort_key(item["left"]),
            sort_key(item["right"]),
        )
    )

    return relations


def build_poincare_map(
    profiles: Mapping[
        str,
        Mapping[str, set[str]]
    ],
) -> tuple[
    dict[str, tuple[float, float]],
    list[dict[str, Any]],
]:
    """
    Deterministic exploratory placement.

    Radius is derived from average semantic dissimilarity.
    Angle is deterministic by sorted group order.

    This is a visualization heuristic, not an isometric embedding.
    """

    names = sorted(profiles, key=sort_key)
    coordinates = {}

    if not names:
        return coordinates, []

    count = len(names)

    for index, name in enumerate(names):
        if count == 1:
            radius = 0.0
            angle = 0.0

        else:
            similarities = []

            for other in names:
                if other == name:
                    continue

                components = multidimensional_similarity(
                    profiles[name],
                    profiles[other],
                )

                similarities.append(
                    sum(components.values())
                    / len(components)
                )

            average_similarity = (
                sum(similarities) / len(similarities)
                if similarities
                else 0.0
            )

            radius = min(
                0.82,
                max(
                    0.03,
                    0.82 * (1.0 - average_similarity),
                ),
            )

            angle = (
                2.0 * math.pi * index / count
            )

        coordinates[name] = (
            radius * math.cos(angle),
            radius * math.sin(angle),
        )

    distances = []

    for index, left in enumerate(names):
        for right in names[index + 1:]:
            distances.append({
                "left": left,
                "right": right,
                "distance": poincare_distance(
                    coordinates[left],
                    coordinates[right],
                ),
            })

    distances.sort(
        key=lambda item: (
            item["distance"],
            sort_key(item["left"]),
            sort_key(item["right"]),
        )
    )

    return coordinates, distances


# =============================================================================
# SEMANTIC IDENTITY INDEX AND ALIAS HYPOTHESES
# =============================================================================

def build_identity_index(
    channels: Mapping[
        str,
        Sequence[Mapping[str, Any]]
    ],
) -> dict[str, dict[str, Any]]:

    result = {}

    for identity, items in channels.items():
        result[identity] = {
            "items": list(items),

            "names": unique(
                value
                for item in items
                for value in (
                    item["display_name"],
                    item["tvg_name"],
                    item["fallback_name"],
                )
            ),

            "display_names": unique(
                item["display_name"]
                for item in items
            ),

            "tvg_names": unique(
                item["tvg_name"]
                for item in items
            ),

            "tvg_ids": unique(
                item["tvg_id"]
                for item in items
            ),

            "fallback_names": unique(
                item["fallback_name"]
                for item in items
            ),

            "groups": unique(
                item["group_title"] or "<БЕЗ group-title>"
                for item in items
            ),

            "sources": unique(
                item["source"]
                for item in items
            ),
        }

    return result


def build_alias_hypotheses(
    identity_index: Mapping[
        str,
        Mapping[str, Any]
    ],
) -> list[dict[str, Any]]:
    """
    Crosswalk different identity keys by exact normalized names.

    These are hypotheses only.
    No automatic merge is performed.
    """

    name_to_identities = defaultdict(set)

    for identity, data in identity_index.items():
        for name in data["names"]:
            normalized = normalized_name(name)

            if normalized:
                name_to_identities[normalized].add(identity)

    hypotheses = []

    for normalized, identities in name_to_identities.items():
        if len(identities) < 2:
            continue

        identity_list = sorted(
            identities,
            key=sort_key,
        )

        for index, left in enumerate(identity_list):
            for right in identity_list[index + 1:]:
                hypotheses.append({
                    "kind": "EXACT_NORMALIZED_NAME_CROSSWALK",
                    "confidence_class": "HYPOTHESIS",
                    "normalized_name": normalized,
                    "left": left,
                    "right": right,
                })

    hypotheses.sort(
        key=lambda item: (
            item["normalized_name"],
            item["left"],
            item["right"],
        )
    )

    return hypotheses


# =============================================================================
# MAP REPORT — SEMANTIC HALF ONLY
# =============================================================================

def build_map_report(
    indexes: Mapping[str, Any],
    group_relations: Sequence[Mapping[str, Any]],
    coordinates: Mapping[str, tuple[float, float]],
    poincare_distances: Sequence[Mapping[str, Any]],
    identity_index: Mapping[str, Mapping[str, Any]],
    alias_hypotheses: Sequence[Mapping[str, Any]],
    run_id: str,
) -> tuple[str, dict[str, int]]:

    groups = indexes["groups"]
    channels = indexes["channels"]
    occurrences = indexes["occurrences"]
    ungrouped = indexes["ungrouped"]
    missing_names = indexes["missing_names"]

    report = []

    report.extend([
        "=" * 112,
        PROJECT_NAME,
        "SKALA / LOBACHEVSKY — SEMANTIC MAP",
        "=" * 112,
        f"Version: {VERSION}",
        f"Version code: {VERSION_CODE}",
        f"Build ID: {BUILD_ID}",
        f"Revision: {REVISION}",
        f"Run ID: {run_id}",
        f"Generated: {time.strftime('%Y-%m-%dT%H:%M:%S')}",
        "",
        "REPORT SCOPE",
        "This report contains semantic channel identity only.",
        "It contains names, aliases, tvg-id, tvg-name and group-title.",
        "Stream URLs, domains, codecs and technical stream properties",
        "are deliberately excluded and belong to SKALA_TECHNICAL.txt.",
        "",
        "MODEL POLICY",
        "Conservative identities are candidate keys, not proof of identity.",
        "Exact matches, variants and hypotheses remain distinct.",
        "No automatic merging, renaming or reclassification is performed.",
        "",
        "SEMANTIC MODEL",
        "C = channel identity sets",
        "S = source provenance sets",
        "I = tvg-id sets",
        "N = normalized channel-name sets",
        "",
        "Jaccard components are reported independently.",
        "Exploratory mean is descriptive, not a proven metric.",
        "Poincare coordinates are deterministic exploratory placements.",
        "",
        "=" * 112,
        "GLOBAL SEMANTIC STATISTICS",
        "=" * 112,
        f"Occurrences: {len(occurrences)}",
        f"Groups: {len(groups)}",
        f"Candidate identities: {len(channels)}",
        f"Ungrouped occurrences: {len(ungrouped)}",
        f"Missing-name occurrences: {len(missing_names)}",
        f"Group relation pairs: {len(group_relations)}",
        f"Poincare coordinates: {len(coordinates)}",
        f"Poincare distance pairs: {len(poincare_distances)}",
        f"Alias hypotheses: {len(alias_hypotheses)}",
    ])

    # -------------------------------------------------------------------------
    # 1. COMPLETE GROUP AND CHANNEL INVENTORY
    # -------------------------------------------------------------------------

    report.extend([
        "",
        "=" * 112,
        "1. COMPLETE GROUP / CHANNEL INVENTORY",
        "=" * 112,
    ])

    inventory_rows = 0

    for group_number, group_name in enumerate(
        sorted(groups, key=sort_key),
        1,
    ):
        items = groups[group_name]
        grouped = defaultdict(list)

        for item in items:
            key = (
                item["identity"]
                or "unnamed-occurrence:" + str(item["index"])
            )

            grouped[key].append(item)

        report.extend([
            "",
            f"GROUP NUMBER: {group_number}",
            "RAW GROUP TITLE: " + quoted(group_name),
            f"OCCURRENCES: {len(items)}",
            f"CANDIDATE IDENTITIES: {len(grouped)}",
        ])

        for identity in sorted(grouped, key=sort_key):
            channel_items = grouped[identity]

            names = unique(
                value
                for item in channel_items
                for value in (
                    item["display_name"],
                    item["tvg_name"],
                    item["fallback_name"],
                )
            )

            report.extend([
                "IDENTITY: " + quoted(identity),
                "NAMES: " + quoted(" | ".join(names)),
                "OCCURRENCES: " + str(len(channel_items)),
                "TVG-ID: " + quoted(" | ".join(unique(
                    item["tvg_id"]
                    for item in channel_items
                ))),
                "TVG-NAME: " + quoted(" | ".join(unique(
                    item["tvg_name"]
                    for item in channel_items
                ))),
                "DISPLAY-NAME: " + quoted(" | ".join(unique(
                    item["display_name"]
                    for item in channel_items
                ))),
                "SOURCES: " + quoted(" | ".join(unique(
                    item["source"]
                    for item in channel_items
                ))),
                "",
            ])

            inventory_rows += 1

    # -------------------------------------------------------------------------
    # 2. GROUP AND CATEGORY INTERSECTIONS
    # -------------------------------------------------------------------------

    report.extend([
        "=" * 112,
        "2. CROSS-GROUP CHANNEL INTERSECTIONS",
        "=" * 112,
        "Exact conservative identity intersections.",
        "A shared identity does not authorize group merging.",
        "",
    ])

    exact_intersections = 0

    for relation_number, relation in enumerate(
        group_relations,
        1,
    ):
        shared = relation["shared_channels"]

        if not shared:
            continue

        exact_intersections += 1

        report.extend([
            f"[GROUP INTERSECTION {relation_number}]",
            "LEFT GROUP: " + quoted(relation["left"]),
            "RIGHT GROUP: " + quoted(relation["right"]),
            f"SHARED IDENTITIES: {len(shared)}",
        ])

        for identity in shared:
            data = identity_index.get(identity, {})

            report.append(
                "IDENTITY: " + quoted(identity)
                + " | NAMES: "
                + quoted(" | ".join(data.get("names", [])))
                + " | TVG-ID: "
                + quoted(" | ".join(data.get("tvg_ids", [])))
            )

        report.append("")

    if not exact_intersections:
        report.append(
            "No exact shared channel identities between groups."
        )

    # -------------------------------------------------------------------------
    # 3. MULTIDIMENSIONAL SEMANTIC GROUP RELATIONS
    # -------------------------------------------------------------------------

    report.extend([
        "=" * 112,
        "3. MULTIDIMENSIONAL SEMANTIC GROUP RELATIONS",
        "=" * 112,
        "All components are independent Jaccard similarities in [0,1].",
        "",
    ])

    for relation in group_relations:
        components = relation["components"]

        report.extend([
            "LEFT GROUP: " + quoted(relation["left"]),
            "RIGHT GROUP: " + quoted(relation["right"]),
            f"CHANNEL IDENTITY JACCARD: {components['channel_identity']:.6f}",
            f"SOURCE PROVENANCE JACCARD: {components['source_provenance']:.6f}",
            f"TVG-ID JACCARD: {components['tvg_id']:.6f}",
            f"CHANNEL NAME JACCARD: {components['channel_name']:.6f}",
            f"EXPLORATORY MEAN: {relation['exploratory_score']:.6f}",
            "",
        ])

    # -------------------------------------------------------------------------
    # 4. POINCARE MAP
    # -------------------------------------------------------------------------

    report.extend([
        "=" * 112,
        "4. POINCARE HYPERBOLIC MAP — SEMANTIC",
        "=" * 112,
        "Disk radius: 1.0.",
        "Generated coordinates remain inside radius 0.82.",
        "Coordinates are heuristic visualization positions.",
        "They are not an isometric embedding of the feature graph.",
        "",
    ])

    for group_name in sorted(coordinates, key=sort_key):
        x, y = coordinates[group_name]

        report.append(
            "GROUP: " + quoted(group_name)
            + f" | x={x:.9f}"
            + f" | y={y:.9f}"
            + f" | radius={math.hypot(x, y):.9f}"
        )

    report.extend([
        "",
        "HYPERBOLIC DISTANCES:",
    ])

    for item in poincare_distances:
        report.append(
            quoted(item["left"])
            + " <-> "
            + quoted(item["right"])
            + f" | dH={item['distance']:.9f}"
        )

    # -------------------------------------------------------------------------
    # 5. CROSS-SOURCE SEMANTIC INTERSECTIONS
    # -------------------------------------------------------------------------

    report.extend([
        "",
        "=" * 112,
        "5. CROSS-SOURCE CHANNEL IDENTITY INTERSECTIONS",
        "=" * 112,
        "This section compares semantic identities across donors.",
        "",
    ])

    source_intersections = 0

    for identity, data in sorted(
        identity_index.items(),
        key=lambda item: sort_key(item[0]),
    ):
        if len(data["sources"]) < 2:
            continue

        source_intersections += 1

        report.extend([
            "IDENTITY: " + quoted(identity),
            "NAMES: " + quoted(" | ".join(data["names"])),
            "GROUPS: " + quoted(" | ".join(data["groups"])),
            "SOURCES: " + quoted(" | ".join(data["sources"])),
            f"OCCURRENCES: {len(data['items'])}",
            "",
        ])

    if not source_intersections:
        report.append(
            "No identities shared by multiple sources."
        )

    # -------------------------------------------------------------------------
    # 6. IDENTITY VARIANTS
    # -------------------------------------------------------------------------

    report.extend([
        "=" * 112,
        "6. CHANNEL IDENTITY VARIANTS",
        "=" * 112,
        "Original semantic metadata values are preserved.",
        "",
    ])

    variant_count = 0

    for identity, data in sorted(
        identity_index.items(),
        key=lambda item: sort_key(item[0]),
    ):
        has_variants = (
            len(data["names"]) > 1
            or len(data["tvg_ids"]) > 1
            or len(data["tvg_names"]) > 1
            or len(data["display_names"]) > 1
        )

        if not has_variants:
            continue

        variant_count += 1

        report.extend([
            f"[IDENTITY VARIANT {variant_count}]",
            "IDENTITY: " + quoted(identity),
            "NAMES: " + quoted(" | ".join(data["names"])),
            "TVG-ID: " + quoted(" | ".join(data["tvg_ids"])),
            "TVG-NAME: " + quoted(" | ".join(data["tvg_names"])),
            "DISPLAY-NAME: " + quoted(" | ".join(data["display_names"])),
            "FALLBACK-NAME: " + quoted(" | ".join(data["fallback_names"])),
            "GROUPS: " + quoted(" | ".join(data["groups"])),
            "SOURCES: " + quoted(" | ".join(data["sources"])),
            f"OCCURRENCES: {len(data['items'])}",
            "",
        ])

    if not variant_count:
        report.append("No identity metadata variants detected.")

    # -------------------------------------------------------------------------
    # 7. ALIAS HYPOTHESES
    # -------------------------------------------------------------------------

    report.extend([
        "=" * 112,
        "7. ALIAS CROSSWALK HYPOTHESES",
        "=" * 112,
        "Exact normalized-name crosswalks between different identity keys.",
        "STATUS=HYPOTHESIS. No automatic identity merge is performed.",
        "",
    ])

    for number, item in enumerate(alias_hypotheses, 1):
        report.extend([
            f"[ALIAS HYPOTHESIS {number}]",
            "KIND: " + item["kind"],
            "STATUS: " + item["confidence_class"],
            "NORMALIZED NAME: " + quoted(item["normalized_name"]),
            "LEFT IDENTITY: " + quoted(item["left"]),
            "RIGHT IDENTITY: " + quoted(item["right"]),
            "",
        ])

    if not alias_hypotheses:
        report.append(
            "No cross-identity exact-name hypotheses detected."
        )

    # -------------------------------------------------------------------------
    # 8. SEMANTIC OCCURRENCE PROVENANCE
    # -------------------------------------------------------------------------

    report.extend([
        "=" * 112,
        "8. SEMANTIC OCCURRENCE PROVENANCE",
        "=" * 112,
        "Each semantic occurrence is listed once.",
        "Technical URLs and stream properties are excluded.",
        "",
    ])

    for number, item in enumerate(occurrences, 1):
        report.extend([
            f"[SEMANTIC OCCURRENCE {number:06d}]",
            "SOURCE: " + quoted(item["source"]),
            "SOURCE LINE: " + str(item["source_line"]),
            "IDENTITY: " + quoted(item["identity"]),
            "GROUP: " + quoted(item["group_title"]),
            "DISPLAY-NAME: " + quoted(item["display_name"]),
            "TVG-NAME: " + quoted(item["tvg_name"]),
            "TVG-ID: " + quoted(item["tvg_id"]),
            "FALLBACK-NAME: " + quoted(item["fallback_name"]),
            "",
        ])

    # -------------------------------------------------------------------------
    # 9. UNGROUPED AND NAMELESS CHANNELS
    # -------------------------------------------------------------------------

    report.extend([
        "=" * 112,
        "9. UNGROUPED CHANNEL OCCURRENCES",
        "=" * 112,
    ])

    for number, item in enumerate(ungrouped, 1):
        report.extend([
            f"[UNGROUPED {number:06d}]",
            "SOURCE: " + quoted(item["source"]),
            "SOURCE LINE: " + str(item["source_line"]),
            "IDENTITY: " + quoted(item["identity"]),
            "NAME: " + quoted(item["visible_name"]),
            "TVG-ID: " + quoted(item["tvg_id"]),
            "",
        ])

    report.extend([
        "=" * 112,
        "10. CHANNELS WITHOUT SEMANTIC NAME",
        "=" * 112,
    ])

    for number, item in enumerate(missing_names, 1):
        report.extend([
            f"[MISSING NAME {number:06d}]",
            "SOURCE: " + quoted(item["source"]),
            "SOURCE LINE: " + str(item["source_line"]),
            "IDENTITY: " + quoted(item["identity"]),
            "GROUP: " + quoted(item["group_title"]),
            "",
        ])

    # -------------------------------------------------------------------------
    # 11. MAP INTEGRITY
    # -------------------------------------------------------------------------

    grouped_count = sum(
        len(items)
        for items in groups.values()
    )

    occurrence_integrity = (
        grouped_count + len(ungrouped)
        == len(occurrences)
    )

    report.extend([
        "=" * 112,
        "11. MAP INTEGRITY",
        "=" * 112,
        f"Occurrences: {len(occurrences)}",
        f"Grouped occurrences: {grouped_count}",
        f"Ungrouped occurrences: {len(ungrouped)}",
        f"Inventory rows: {inventory_rows}",
        f"Candidate identities: {len(channels)}",
        f"Group relation pairs: {len(group_relations)}",
        f"Source intersections: {source_intersections}",
        f"Identity variants: {variant_count}",
        f"Alias hypotheses: {len(alias_hypotheses)}",
        "Occurrence consistency: "
        + ("PASS" if occurrence_integrity else "FAIL"),
        "Integrity check: "
        + ("PASS" if occurrence_integrity else "FAIL"),
        "",
        "END OF SKALA MAP",
        "=" * 112,
    ])

    stats = {
        "groups": len(groups),
        "identities": len(channels),
        "ungrouped": len(ungrouped),
        "occurrences": len(occurrences),
        "group_intersections": exact_intersections,
        "group_relation_pairs": len(group_relations),
        "source_intersections": source_intersections,
        "identity_variants": variant_count,
        "alias_candidates": len(alias_hypotheses),
        "inventory_rows": inventory_rows,
        "integrity": int(occurrence_integrity),
    }

    return "\n".join(report) + "\n", stats


# =============================================================================
# TECHNICAL HELPERS
# =============================================================================

def technical_url_data(url: str) -> dict[str, str]:
    """
    Extract technical URL properties only.

    No channel name or group metadata is used here.
    """

    try:
        parts = urlsplit(url)

        scheme = parts.scheme.casefold()
        hostname = parts.hostname or ""
        path = parts.path or ""

        extension_match = re.search(
            r"\.([A-Za-z0-9]{1,10})$",
            path,
        )

        extension = (
            extension_match.group(1).casefold()
            if extension_match
            else ""
        )

        if extension in {"m3u", "m3u8"}:
            stream_format = "M3U_PLAYLIST"
        elif extension in {"ts"}:
            stream_format = "MPEG_TS"
        elif extension in {"mp4", "m4v"}:
            stream_format = "MP4"
        elif extension in {"mkv"}:
            stream_format = "MATROSKA"
        elif extension in {"mpd"}:
            stream_format = "MPEG_DASH"
        elif extension in {"aac"}:
            stream_format = "AAC"
        elif extension in {"mp3"}:
            stream_format = "MP3"
        else:
            stream_format = "UNKNOWN_OR_EXTENSIONLESS"

        if scheme in {"http", "https"}:
            protocol_family = "HTTP"
        elif scheme == "rtsp":
            protocol_family = "RTSP"
        elif scheme == "rtmp":
            protocol_family = "RTMP"
        elif scheme == "udp":
            protocol_family = "UDP"
        elif scheme == "rtp":
            protocol_family = "RTP"
        else:
            protocol_family = "OTHER_OR_UNKNOWN"

        return {
            "scheme": scheme,
            "domain": hostname.casefold(),
            "extension": extension,
            "format": stream_format,
            "protocol_family": protocol_family,
            "has_query": "YES" if parts.query else "NO",
            "has_fragment": "YES" if parts.fragment else "NO",
        }

    except Exception:
        return {
            "scheme": "",
            "domain": "",
            "extension": "",
            "format": "URL_PARSE_ERROR",
            "protocol_family": "UNKNOWN",
            "has_query": "NO",
            "has_fragment": "NO",
        }


def technical_url_indicators(url: str) -> list[str]:
    """
    Detect technical hints from the URL string only.

    This deliberately does not inspect channel names or group titles.
    """

    folded = clean(url).casefold()
    indicators = []

    patterns = (
        ("HLS_HINT", r"\.m3u8(?:$|[?#])"),
        ("MPEG_TS_HINT", r"\.ts(?:$|[?#])"),
        ("DASH_HINT", r"\.mpd(?:$|[?#])"),
        ("HEVC_HINT", r"(?:hevc|h265|h\.265)"),
        ("UHD_HINT", r"(?:2160p|uhd|4k)"),
        ("FHD_HINT", r"(?:1080p|fhd)"),
        ("HD_HINT", r"(?:720p)"),
        ("SD_HINT", r"(?:576p|480p|sd)"),
        ("TIMESHIFT_HINT", r"(?:timeshift|archive|catchup)"),
    )

    for label, pattern in patterns:
        if re.search(pattern, folded, re.IGNORECASE):
            indicators.append(label)

    return indicators


# =============================================================================
# TECHNICAL REPORT — TECHNICAL HALF ONLY
# =============================================================================

def build_technical_report(
    indexes: Mapping[str, Any],
    sources: Sequence[Sequence[Any]],
    source_results: Sequence[Mapping[str, Any]],
    run_id: str,
    map_stats: Mapping[str, int],
) -> tuple[str, dict[str, int]]:

    occurrences = indexes["occurrences"]
    source_occurrences = indexes["source_occurrences"]

    source_urls = {
        str(item[0]): str(item[1])
        for item in sources
        if len(item) >= 2
    }

    exact_url_index = defaultdict(list)
    domain_counts = Counter()
    scheme_counts = Counter()
    extension_counts = Counter()
    format_counts = Counter()
    protocol_counts = Counter()
    indicator_counts = Counter()

    empty_url_count = 0
    invalid_url_count = 0

    technical_records = []

    for occurrence in occurrences:
        url = clean(occurrence.get("url", ""))

        data = technical_url_data(url)
        indicators = technical_url_indicators(url)

        technical_record = {
            "occurrence": occurrence["index"],
            "source": occurrence["source"],
            "source_line": occurrence["source_line"],
            "url": url,
            **data,
            "indicators": indicators,
        }

        technical_records.append(technical_record)

        if not url:
            empty_url_count += 1
            continue

        exact_url_index[url].append(technical_record)

        if not data["scheme"] or not data["domain"]:
            invalid_url_count += 1

        if data["domain"]:
            domain_counts[data["domain"]] += 1

        if data["scheme"]:
            scheme_counts[data["scheme"]] += 1

        if data["extension"]:
            extension_counts[data["extension"]] += 1

        format_counts[data["format"]] += 1
        protocol_counts[data["protocol_family"]] += 1

        for indicator in indicators:
            indicator_counts[indicator] += 1

    report = [
        "=" * 112,
        PROJECT_NAME,
        "SKALA / LOBACHEVSKY — TECHNICAL JOURNAL",
        "=" * 112,
        f"Version: {VERSION}",
        f"Version code: {VERSION_CODE}",
        f"Build ID: {BUILD_ID}",
        f"Revision: {REVISION}",
        f"Run ID: {run_id}",
        f"Generated: {time.strftime('%Y-%m-%dT%H:%M:%S')}",
        "",
        "REPORT SCOPE",
        "This report contains technical stream and acquisition data only.",
        "It contains URLs, domains, schemes, extensions, formats,",
        "technical URL indicators and acquisition diagnostics.",
        "Channel names, aliases, tvg-id and group-title are excluded.",
        "Semantic classification belongs to SKALA_MAP.txt.",
        "",
        "OCCURRENCE LINKING",
        "Technical records are linked by occurrence number, donor and line.",
        "No semantic channel identity is copied into this report.",
        "",
        "READ-ONLY POLICY",
        "No source playlist is modified.",
        "No stream URL is rewritten in the report.",
        "",
        "=" * 112,
        "1. SOURCE ACQUISITION",
        "=" * 112,
    ]

    for result in source_results:
        report.extend([
            "",
            "SOURCE: " + str(result.get("name", "UNKNOWN")),
            "STATUS: " + str(result.get("status", "UNKNOWN")),
            "HTTP STATUS: " + str(result.get("http_status", "")),
            "BYTES: " + str(result.get("bytes", 0)),
            "LINES: " + str(result.get("lines", 0)),
            "EXTINF RECORDS: " + str(result.get("extinf_records", 0)),
            "PAIRED RECORDS: " + str(result.get("paired_records", 0)),
            "EXTINF WITHOUT URL: "
            + str(result.get("extinf_without_url", 0)),
            "DIRECTIVES: " + str(result.get("directives", 0)),
            "ATTEMPTS: " + str(result.get("attempts", 0)),
            "ERROR: " + quoted(result.get("error", "")),
            "ORIGINAL SOURCE URL: " + quoted(result.get("url", "")),
        ])

    # -------------------------------------------------------------------------
    # 2. SOURCE DISTRIBUTION
    # -------------------------------------------------------------------------

    report.extend([
        "",
        "=" * 112,
        "2. SOURCE DISTRIBUTION",
        "=" * 112,
    ])

    for name in sorted(
        set(source_urls) | set(source_occurrences),
        key=sort_key,
    ):
        report.extend([
            "",
            "SOURCE: " + quoted(name),
            "CONFIGURED SOURCE URL: "
            + quoted(source_urls.get(name, "")),
            "SCANNED OCCURRENCES: "
            + str(source_occurrences.get(name, 0)),
        ])

    # -------------------------------------------------------------------------
    # 3. COMPLETE TECHNICAL URL INVENTORY
    # -------------------------------------------------------------------------

    report.extend([
        "",
        "=" * 112,
        "3. COMPLETE TECHNICAL URL INVENTORY",
        "=" * 112,
        "Every technical occurrence is listed exactly once.",
        "No channel name or group metadata is included.",
        "",
    ])

    for item in technical_records:
        report.extend([
            f"[TECHNICAL OCCURRENCE {item['occurrence']:06d}]",
            "SOURCE: " + quoted(item["source"]),
            "SOURCE LINE: " + str(item["source_line"]),
            "URL: " + quoted(item["url"]),
            "SCHEME: " + quoted(item["scheme"]),
            "PROTOCOL FAMILY: " + quoted(item["protocol_family"]),
            "DOMAIN: " + quoted(item["domain"]),
            "EXTENSION: " + quoted(item["extension"]),
            "FORMAT: " + quoted(item["format"]),
            "HAS QUERY: " + item["has_query"],
            "HAS FRAGMENT: " + item["has_fragment"],
            "TECHNICAL INDICATORS: "
            + quoted(" | ".join(item["indicators"])),
            "",
        ])

    # -------------------------------------------------------------------------
    # 4. DOMAIN DISTRIBUTION
    # -------------------------------------------------------------------------

    report.extend([
        "=" * 112,
        "4. DOMAIN DISTRIBUTION",
        "=" * 112,
    ])

    for domain, count in sorted(
        domain_counts.items(),
        key=lambda item: (-item[1], item[0]),
    ):
        report.append(
            "DOMAIN: " + quoted(domain)
            + " | occurrences=" + str(count)
        )

    if not domain_counts:
        report.append("No stream domains detected.")

    # -------------------------------------------------------------------------
    # 5. URL SCHEME AND PROTOCOL DISTRIBUTION
    # -------------------------------------------------------------------------

    report.extend([
        "",
        "=" * 112,
        "5. URL SCHEME DISTRIBUTION",
        "=" * 112,
    ])

    for scheme, count in sorted(
        scheme_counts.items(),
        key=lambda item: (-item[1], item[0]),
    ):
        report.append(
            "SCHEME: " + quoted(scheme)
            + " | occurrences=" + str(count)
        )

    report.extend([
        "",
        "=" * 112,
        "6. PROTOCOL FAMILY DISTRIBUTION",
        "=" * 112,
    ])

    for protocol, count in sorted(
        protocol_counts.items(),
        key=lambda item: (-item[1], item[0]),
    ):
        report.append(
            "PROTOCOL: " + quoted(protocol)
            + " | occurrences=" + str(count)
        )

    # -------------------------------------------------------------------------
    # 7. EXTENSION AND FORMAT DISTRIBUTION
    # -------------------------------------------------------------------------

    report.extend([
        "",
        "=" * 112,
        "7. EXTENSION DISTRIBUTION",
        "=" * 112,
    ])

    for extension, count in sorted(
        extension_counts.items(),
        key=lambda item: (-item[1], item[0]),
    ):
        report.append(
            "EXTENSION: " + quoted(extension)
            + " | occurrences=" + str(count)
        )

    report.extend([
        "",
        "=" * 112,
        "8. STREAM FORMAT DISTRIBUTION",
        "=" * 112,
    ])

    for stream_format, count in sorted(
        format_counts.items(),
        key=lambda item: (-item[1], item[0]),
    ):
        report.append(
            "FORMAT: " + quoted(stream_format)
            + " | occurrences=" + str(count)
        )

    # -------------------------------------------------------------------------
    # 9. EXACT URL REPETITIONS
    # -------------------------------------------------------------------------

    report.extend([
        "",
        "=" * 112,
        "9. EXACT URL REPETITIONS",
        "=" * 112,
        "Exact full-string equality only.",
        "No URL canonicalization or query parameter removal is performed.",
        "",
    ])

    duplicate_url_count = 0

    for url, items in sorted(
        exact_url_index.items(),
        key=lambda pair: (-len(pair[1]), pair[0]),
    ):
        if len(items) < 2:
            continue

        duplicate_url_count += 1

        report.extend([
            "URL: " + quoted(url),
            f"OCCURRENCES: {len(items)}",
            "DOMAIN: " + quoted(domain_of_url(url)),
        ])

        for item in items:
            report.append(
                "  occurrence=" + str(item["occurrence"])
                + " | source=" + quoted(item["source"])
                + " | line=" + str(item["source_line"])
            )

        report.append("")

    if not duplicate_url_count:
        report.append("No exact duplicate URLs detected.")

    # -------------------------------------------------------------------------
    # 10. TECHNICAL URL INDICATORS
    # -------------------------------------------------------------------------

    report.extend([
        "=" * 112,
        "10. TECHNICAL URL INDICATORS",
        "=" * 112,
        "Indicators are extracted from URL strings only.",
        "They are not inferred from channel names or group titles.",
        "",
    ])

    for indicator, count in sorted(
        indicator_counts.items(),
        key=lambda item: (-item[1], item[0]),
    ):
        report.append(
            "INDICATOR: " + indicator
            + " | occurrences=" + str(count)
        )

    if not indicator_counts:
        report.append("No technical URL indicators detected.")

    # -------------------------------------------------------------------------
    # 11. TECHNICAL WARNINGS
    # -------------------------------------------------------------------------

    report.extend([
        "",
        "=" * 112,
        "11. TECHNICAL WARNINGS",
        "=" * 112,
    ])

    warning_count = 0

    for item in technical_records:
        reasons = []

        if not item["url"]:
            reasons.append("EMPTY_URL")

        if item["url"] and not item["scheme"]:
            reasons.append("MISSING_OR_INVALID_SCHEME")

        if item["url"] and not item["domain"]:
            reasons.append("MISSING_DOMAIN")

        if item["format"] == "URL_PARSE_ERROR":
            reasons.append("URL_PARSE_ERROR")

        if not reasons:
            continue

        warning_count += 1

        report.extend([
            f"[TECHNICAL WARNING {warning_count:06d}]",
            "OCCURRENCE: " + str(item["occurrence"]),
            "SOURCE: " + quoted(item["source"]),
            "SOURCE LINE: " + str(item["source_line"]),
            "REASONS: " + quoted(" | ".join(reasons)),
            "URL: " + quoted(item["url"]),
            "",
        ])

    if warning_count == 0:
        report.append("No technical URL warnings detected.")

    # -------------------------------------------------------------------------
    # 12. SOURCE PARSING ANOMALIES
    # -------------------------------------------------------------------------

    report.extend([
        "",
        "=" * 112,
        "12. SOURCE PARSING ANOMALIES",
        "=" * 112,
    ])

    extinf_without_url = 0

    for result in source_results:
        count = safe_int(
            result.get("extinf_without_url", 0)
        )

        if not count:
            continue

        extinf_without_url += count

        report.extend([
            "SOURCE: " + quoted(result.get("name", "")),
            f"EXTINF WITHOUT URL: {count}",
            "ERROR: " + quoted(result.get("error", "")),
            "",
        ])

    if not extinf_without_url:
        report.append(
            "No EXTINF-without-URL records reported."
        )

    # -------------------------------------------------------------------------
    # 13. TECHNICAL STATISTICS
    # -------------------------------------------------------------------------

    total_bytes = sum(
        safe_int(item.get("bytes", 0))
        for item in source_results
    )

    total_lines = sum(
        safe_int(item.get("lines", 0))
        for item in source_results
    )

    total_extinf = sum(
        safe_int(item.get("extinf_records", 0))
        for item in source_results
    )

    total_paired = sum(
        safe_int(item.get("paired_records", 0))
        for item in source_results
    )

    total_attempts = sum(
        safe_int(item.get("attempts", 0))
        for item in source_results
    )

    ok_sources = sum(
        1 for item in source_results
        if item.get("status") == "OK"
    )

    failed_sources = sum(
        1 for item in source_results
        if item.get("status") == "FAILED"
    )

    empty_sources = sum(
        1 for item in source_results
        if item.get("status") == "EMPTY_OR_NO_EXTINF_PAIRS"
    )

    report.extend([
        "",
        "=" * 112,
        "13. TECHNICAL STATISTICS",
        "=" * 112,
        f"Configured sources: {len(sources)}",
        f"Sources OK: {ok_sources}",
        f"Sources FAILED: {failed_sources}",
        f"Sources EMPTY: {empty_sources}",
        f"Acquisition attempts: {total_attempts}",
        f"Downloaded bytes: {total_bytes}",
        f"Downloaded lines: {total_lines}",
        f"EXTINF records: {total_extinf}",
        f"Paired records: {total_paired}",
        f"Scanned technical occurrences: {len(technical_records)}",
        f"Unique exact URLs: {len(exact_url_index)}",
        f"Repeated exact URLs: {duplicate_url_count}",
        f"Empty URLs: {empty_url_count}",
        f"Invalid URL records: {invalid_url_count}",
        f"Distinct domains: {len(domain_counts)}",
        f"Distinct schemes: {len(scheme_counts)}",
        f"Distinct extensions: {len(extension_counts)}",
        f"EXTINF without URL: {extinf_without_url}",
        f"Technical warnings: {warning_count}",
    ])

    # -------------------------------------------------------------------------
    # 14. CROSS-REPORT INTEGRITY
    # -------------------------------------------------------------------------

    map_occurrences = safe_int(
        map_stats.get("occurrences", 0)
    )

    technical_occurrences = len(technical_records)

    source_occurrence_total = sum(
        source_occurrences.values()
    )

    occurrence_integrity = (
        map_occurrences == technical_occurrences
    )

    source_integrity = (
        source_occurrence_total == technical_occurrences
    )

    technical_integrity = (
        occurrence_integrity
        and source_integrity
    )

    report.extend([
        "",
        "=" * 112,
        "14. CROSS-REPORT INTEGRITY",
        "=" * 112,
        f"MAP occurrences: {map_occurrences}",
        f"TECHNICAL occurrences: {technical_occurrences}",
        f"Source occurrence total: {source_occurrence_total}",
        "Occurrence consistency: "
        + ("PASS" if occurrence_integrity else "FAIL"),
        "Source occurrence consistency: "
        + ("PASS" if source_integrity else "FAIL"),
        "Integrity check: "
        + ("PASS" if technical_integrity else "FAIL"),
        "",
        "END OF SKALA TECHNICAL JOURNAL",
        "=" * 112,
    ])

    stats = {
        "sources_ok": ok_sources,
        "sources_failed": failed_sources,
        "sources_empty": empty_sources,
        "source_bytes": total_bytes,
        "source_lines": total_lines,
        "extinf_records": total_extinf,
        "paired_records": total_paired,
        "unique_urls": len(exact_url_index),
        "duplicate_urls": duplicate_url_count,
        "domains": len(domain_counts),
        "warnings": warning_count,
        "extinf_without_url": extinf_without_url,
        "integrity": int(technical_integrity),
    }

    return "\n".join(report) + "\n", stats


def domain_of_url(url: str) -> str:
    try:
        return urlsplit(url).hostname or ""
    except Exception:
        return ""


# =============================================================================
# PUBLIC SCAN API
# =============================================================================

def run_scan(
    donor_entries: Iterable[Mapping[str, Any]],
    source_counts: Optional[Mapping[str, int]] = None,
    sources: Optional[Sequence[Sequence[Any]]] = None,
    run_id: str = "",
    version: str = VERSION,
    build_id: str = BUILD_ID,
    log_dir: str = "logs",
    source_results: Optional[Sequence[Mapping[str, Any]]] = None,
) -> dict[str, Any]:

    started = time.monotonic()

    if not run_id:
        run_id = (
            time.strftime("SKALA-%Y%m%d-%H%M%S")
            + "-"
            + uuid.uuid4().hex[:8]
        )

    print(
        "[SKALA] Building shared occurrence inventory...",
        flush=True,
    )

    indexes = build_indexes(donor_entries)

    print(
        "[SKALA] Building semantic identity crosswalk...",
        flush=True,
    )

    identity_index = build_identity_index(
        indexes["channels"]
    )

    alias_hypotheses = build_alias_hypotheses(
        identity_index
    )

    print(
        "[SKALA] Building semantic group profiles...",
        flush=True,
    )

    profiles = build_group_profiles(
        indexes["groups"]
    )

    group_relations = build_group_relations(
        profiles
    )

    print(
        "[SKALA] Calculating semantic Poincare map...",
        flush=True,
    )

    coordinates, poincare_distances = build_poincare_map(
        profiles
    )

    print(
        "[SKALA] Building semantic MAP report...",
        flush=True,
    )

    map_content, map_stats = build_map_report(
        indexes=indexes,
        group_relations=group_relations,
        coordinates=coordinates,
        poincare_distances=poincare_distances,
        identity_index=identity_index,
        alias_hypotheses=alias_hypotheses,
        run_id=run_id,
    )

    print(
        "[SKALA] Building independent TECHNICAL report...",
        flush=True,
    )

    technical_content, technical_stats = build_technical_report(
        indexes=indexes,
        sources=sources or (),
        source_results=source_results or (),
        run_id=run_id,
        map_stats=map_stats,
    )

    map_path = os.path.join(
        log_dir,
        MAP_FILENAME,
    )

    technical_path = os.path.join(
        log_dir,
        TECHNICAL_FILENAME,
    )

    print(
        "[SKALA] Writing both reports...",
        flush=True,
    )

    atomic_write_pair(
        map_path,
        map_content,
        technical_path,
        technical_content,
    )

    elapsed = time.monotonic() - started

    combined_integrity = (
        bool(map_stats["integrity"])
        and bool(technical_stats["integrity"])
        and map_stats["occurrences"]
        == len(indexes["occurrences"])
    )

    return {
        "records": map_stats["occurrences"],
        "groups": map_stats["groups"],
        "identities": map_stats["identities"],
        "ungrouped": map_stats["ungrouped"],
        "group_intersections": map_stats["group_intersections"],
        "group_relation_pairs": map_stats["group_relation_pairs"],
        "source_intersections": map_stats["source_intersections"],
        "alias_candidates": map_stats["alias_candidates"],
        "sources_ok": technical_stats["sources_ok"],
        "sources_failed": technical_stats["sources_failed"],
        "sources_empty": technical_stats["sources_empty"],
        "warnings": technical_stats["warnings"],
        "unique_urls": technical_stats["unique_urls"],
        "duplicate_urls": technical_stats["duplicate_urls"],
        "map_path": map_path,
        "technical_path": technical_path,
        "elapsed_seconds": round(elapsed, 3),
        "integrity": (
            "PASS"
            if combined_integrity
            else "FAIL"
        ),
    }


# =============================================================================
# MAIN
# =============================================================================

def main() -> int:
    global MAX_SOURCE_WORKERS
    global FETCH_TIMEOUT
    global FETCH_ATTEMPTS
    global MAX_SOURCE_BYTES

    parser = argparse.ArgumentParser(
        description=(
            "Phoenix Hub SKALA / Lobachevsky "
            "read-only semantic and technical cartographer."
        )
    )

    parser.add_argument(
        "--log-dir",
        default=LOG_DIR,
        help="Каталог для двух TXT-отчётов.",
    )

    parser.add_argument(
        "--workers",
        type=int,
        default=MAX_SOURCE_WORKERS,
        help="Количество параллельных загрузок.",
    )

    parser.add_argument(
        "--timeout",
        type=int,
        default=FETCH_TIMEOUT,
        help="HTTP timeout в секундах.",
    )

    parser.add_argument(
        "--attempts",
        type=int,
        default=FETCH_ATTEMPTS,
        help="Количество попыток загрузки.",
    )

    parser.add_argument(
        "--max-source-mb",
        type=int,
        default=max(
            1,
            MAX_SOURCE_BYTES // (1024 * 1024),
        ),
        help="Максимальный размер одного источника в мегабайтах.",
    )

    args = parser.parse_args()

    MAX_SOURCE_WORKERS = max(
        1,
        args.workers,
    )

    FETCH_TIMEOUT = max(
        3,
        args.timeout,
    )

    FETCH_ATTEMPTS = max(
        1,
        args.attempts,
    )

    MAX_SOURCE_BYTES = max(
        1024 * 1024,
        args.max_source_mb * 1024 * 1024,
    )

    run_id = (
        time.strftime("SKALA-%Y%m%d-%H%M%S")
        + "-"
        + uuid.uuid4().hex[:8]
    )

    print("=" * 76)
    print(PROJECT_NAME)
    print("SKALA / LOBACHEVSKY — SEMANTIC + TECHNICAL CARTOGRAPHER")
    print(f"Version: {VERSION} | Code: {VERSION_CODE}")
    print(f"Build: {BUILD_ID} | Run: {run_id}")
    print(f"Independent sources: {len(SOURCES)}")
    print(
        f"Workers: {MAX_SOURCE_WORKERS} | "
        f"Timeout: {FETCH_TIMEOUT}s | "
        f"Attempts: {FETCH_ATTEMPTS}"
    )
    print("Output: SKALA_MAP.txt + SKALA_TECHNICAL.txt")
    print("MAP: names / aliases / groups / categories")
    print("TECHNICAL: URLs / domains / formats / diagnostics")
    print("Mode: READ-ONLY")
    print("No collector import.")
    print("No playlist modifications.")
    print("=" * 76)

    # Every configured donor is downloaded once per scan.
    entries, source_results = collect_all_sources()

    source_counts = {
        result["name"]: result["paired_records"]
        for result in source_results
    }

    summary = run_scan(
        donor_entries=entries,
        source_counts=source_counts,
        sources=SOURCES,
        run_id=run_id,
        version=VERSION,
        build_id=BUILD_ID,
        log_dir=args.log_dir,
        source_results=source_results,
    )

    print("-" * 76)
    print(f"Sources OK: {summary['sources_ok']}/{len(SOURCES)}")
    print(f"Sources FAILED: {summary['sources_failed']}")
    print(f"Sources EMPTY: {summary['sources_empty']}")
    print(f"Channel occurrences: {summary['records']}")
    print(f"Original groups: {summary['groups']}")
    print(f"Candidate identities: {summary['identities']}")
    print(
        "Exact cross-group intersections: "
        + str(summary["group_intersections"])
    )
    print(
        "Semantic relation pairs: "
        + str(summary["group_relation_pairs"])
    )
    print(
        "Cross-source intersections: "
        + str(summary["source_intersections"])
    )
    print(
        "Alias hypotheses: "
        + str(summary["alias_candidates"])
    )
    print(f"Unique exact URLs: {summary['unique_urls']}")
    print(f"Repeated exact URLs: {summary['duplicate_urls']}")
    print(f"Technical warnings: {summary['warnings']}")
    print(f"Integrity: {summary['integrity']}")
    print("-" * 76)
    print("MAP: " + summary["map_path"])
    print("TECHNICAL: " + summary["technical_path"])
    print(f"Elapsed: {summary['elapsed_seconds']} seconds")
    print("-" * 76)
    print("Сканирование завершено.")
    print("Оригинальные плейлисты не изменялись.")
    print("Оба отчёта сформированы из одного набора вхождений.")
    print("=" * 76)

    return (
        0
        if summary["integrity"] == "PASS"
        else 2
    )


if __name__ == "__main__":
    raise SystemExit(main())
