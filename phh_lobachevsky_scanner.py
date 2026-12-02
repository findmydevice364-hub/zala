
#!/usr/bin/env python3
# coding: utf-8
"""
==============================================================================
Project:         findmydevice364-hub_lab
Owner:           #Phoenix89S_Lab©
Public Name:     Phoenix Hub "Baryshnikov"

Module:          SKALA / Lobachevsky Read-Only Donor-Pool Cartographer
Version:         3.9.0-alpha.2
Version Code:    31.9.0.2
Build ID:        P3100-A2-20261202
Release:         ALPHA
Revision:        30-SOURCE-DREG-DUAL-SKALA-MAP-TECH

OUTPUT:
    logs/SKALA_MAP.txt
    logs/SKALA_TECHNICAL.txt

MODEL:
    - Conservative channel identity.
    - Exact group/channel/source intersections.
    - Independent metadata crosswalk.
    - Alias hypotheses without automatic merging.
    - Multidimensional exploratory similarity.
    - Poincare disk coordinates and hyperbolic distances.
    - Exact URL and domain indexes.

POLICY:
    READ-ONLY. No playlist modifications.
    No automatic category reassignment.
    No automatic alias merging.
    No channel deletion.
    Original occurrences and provenance are preserved.

IMPORTANT:
    Poincare coordinates are exploratory structural coordinates.
    They are not claimed to be an isometric embedding of all features.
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

VERSION = "3.9.0-alpha.2"
VERSION_CODE = "31.9.0.2"
BUILD_ID = "P3100-A2-20261202"
RELEASE_CHANNEL = "ALPHA"
REVISION = "30-SOURCE-DREG-DUAL-SKALA-MAP-TECH"

PROJECT_NAME = 'Phoenix Hub "Baryshnikov"'
SCRIPT_NAME = "phh_skala_lobachevsky.py"

MAP_FILENAME = "SKALA_MAP.txt"
TECHNICAL_FILENAME = "SKALA_TECHNICAL.txt"

GENERIC_GROUP_NAMES = {
    "entertainment", "global", "general", "misc",
    "miscellaneous", "various", "other", "others",
    "uncategorized", "общее", "разное", "прочее", "прочие",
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
    return re.sub(r"\s+", " ", value).strip()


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
    Conservative identity:
      1. tvg-id
      2. tvg-name
      3. display-name
      4. fallback name

    This is a candidate key, not proof of broadcast equivalence.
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


def quality_tags(*values: str) -> list[str]:
    joined = " ".join(v for v in values if v)

    patterns = (
        ("4K/UHD", r"(?<!\w)(?:4k|uhd)(?!\w)"),
        ("FHD", r"(?<!\w)(?:full[\s-]?hd|fhd)(?!\w)"),
        ("HD", r"(?<!\w)hd(?!\w)"),
        ("SD", r"(?<!\w)sd(?!\w)"),
        ("HEVC/H.265", r"(?<!\w)(?:hevc|h\.?265)(?!\w)"),
    )

    tags = [
        label for label, pattern in patterns
        if re.search(pattern, joined, re.IGNORECASE)
    ]

    tags.extend(
        "TIMESHIFT:" + value
        for value in re.findall(
            r"(?<!\w)(\+\d{1,2})(?!\w)",
            joined,
        )
    )

    return list(dict.fromkeys(tags))


def normalize_request_url(url: str) -> str:
    """
    Percent-encode non-ASCII path/query characters.
    Original URL remains unchanged in provenance and reports.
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


def domain_of(url: str) -> str:
    try:
        return urlsplit(url).hostname or ""
    except Exception:
        return ""


def atomic_write_pair(
    map_path: str,
    map_content: str,
    technical_path: str,
    technical_content: str,
) -> None:
    """
    Prepare both complete temporary files before replacing destinations.

    Each os.replace is atomic individually. A filesystem does not provide
    a general atomic transaction spanning two independent files.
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


# =============================================================================
# DONOR REGISTRY — 30 SOURCES
# =============================================================================

_DEFAULT_SOURCES = [
    ("PHOENIX_NGENIX",
     "https://raw.githubusercontent.com/Phoenix89S/IpTV_playlist_2026Ru/main/ngenix_found_1.m3u", False),

    ("FREE_TV_RUSSIA",
     "https://raw.githubusercontent.com/Free-TV/IPTV/refs/heads/master/playlists/playlist_russia.m3u8", False),

    ("PHOENIX_SUPER_RTRS",
     "https://raw.githubusercontent.com/Phoenix89S/Mir-IpTV-Ru-/main/Super_RTRS_2026.m3u", False),

    ("PHOENIX_TEST_CHANNELS",
     "https://raw.githubusercontent.com/Phoenix89S/IpTV_playlist_2026Ru/gh-pages/test_channels.m3u", False),

    ("IPTV_ORG_UA_AVTO",
     "https://iptv.org.ua/iptv/avto-full.m3u", False),

    ("SMART_IPTV_RUSSIA",
     "https://smart-iptv.ru/russia.m3u", False),

    ("DMITRYI55_RUIPTV",
     "https://raw.githubusercontent.com/Dmitryi55/ruIPTV/main/IPTVru.m3u", False),

    ("ZALA_N",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/zala_N.m3u", False),

    ("ZALA_AGGREGATED_MASTER",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/find_output/04_final/AGGREGATED_MASTER.m3u", False),

    ("CHEBUR",
     "https://raw.githubusercontent.com/spartvan/iptvrus/dh-pages/Чебур.NET_2.m3u", False),

    ("VVV1NEGRET_IPTVRU",
     "https://raw.githubusercontent.com/vvv1negret/iptvru/main/IPTVru.m3u", False),

    ("ARTEM_ART998_IPTVRU",
     "https://raw.githubusercontent.com/artem-art998/IPTVru/main/iptv126.m3u", False),

    ("DISNEY_HLS",
     "https://raw.githubusercontent.com/kanaldisneyplus/Disney_iptvRU/main/hls/playlist.m3u8", False),

    ("HVK_CONTROL",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/hvk.m3u", True),

    ("ZALA_CHANNELS_INVENTORY",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/find_output/03_channels/channels_inventory.m3u", False),

    ("ZALA_ALISKA",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/Aliska.m3u", False),

    ("VASIL_PLAYLIST",
     "https://raw.githubusercontent.com/vasil133767-afk/my-iptv/main/playlist.m3u", False),

    ("OSOBO_B",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/B.m3u", False),

    ("OSOBO_DDD",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/DDD.m3u", False),

    ("OSOBO_HH1",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/HH%20(1).m3u", False),

    ("OSOBO_HH",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/HH.m3u", False),

    ("OSOBO_PL1",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/PL1.m3u", False),

    ("OSOBO_RAPID",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/RAPID.m3u", False),

    ("OSOBO_RO",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/RO.m3u", False),

    ("OSOBO_T",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/T.m3u", False),

    ("OSOBO_CHANNELS",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/channels.m3u", False),

    ("OSOBO_LIST",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/list.m3u", False),

    ("OSOBO_PLAYLIST2",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/playlist(2).m3u", False),

    ("OSOBO_PLAYLIST",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/playlist.m3u", False),

    ("OSOBO_WET",
     "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/weT.m3u", False),
]


_ENV_NAMES = [
    "SOURCE_URL", "SECOND_SOURCE_URL", "THIRD_SOURCE_URL",
    "TEST_CHANNELS_URL", "FIFTH_SOURCE_URL", "SIXTH_SOURCE_URL",
    "SEVENTH_SOURCE_URL", "EIGHTH_SOURCE_URL", "NINTH_SOURCE_URL",
    "CHEBUR_SOURCE_URL", "ELEVENTH_SOURCE_URL", "TWELFTH_SOURCE_URL",
    "DISNEY_SOURCE_URL", "HVK_CONTROL_SOURCE_URL",
    "CHANNELS_INVENTORY_SOURCE_URL", "ALISKA_SOURCE_URL",
    "VASIL_SOURCE_URL", "OSOBO_B_SOURCE_URL",
    "OSOBO_DDD_SOURCE_URL", "OSOBO_HH1_SOURCE_URL",
    "OSOBO_HH_SOURCE_URL", "OSOBO_PL1_SOURCE_URL",
    "OSOBO_RAPID_SOURCE_URL", "OSOBO_RO_SOURCE_URL",
    "OSOBO_T_SOURCE_URL", "OSOBO_CHANNELS_SOURCE_URL",
    "OSOBO_LIST_SOURCE_URL", "OSOBO_PLAYLIST2_SOURCE_URL",
    "OSOBO_PLAYLIST_SOURCE_URL", "OSOBO_WET_SOURCE_URL",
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

FETCH_TIMEOUT = max(3, int(os.environ.get("SKALA_FETCH_TIMEOUT", "35")))
FETCH_ATTEMPTS = max(1, int(os.environ.get("SKALA_FETCH_ATTEMPTS", "3")))
MAX_SOURCE_WORKERS = max(1, int(os.environ.get("SKALA_MAX_SOURCE_WORKERS", "10")))
MAX_SOURCE_BYTES = max(
    1024 * 1024,
    int(os.environ.get("SKALA_MAX_SOURCE_BYTES", str(40 * 1024 * 1024))),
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

    i = 0

    while i < len(lines):
        line = lines[i].strip().lstrip("\ufeff")

        if not line.upper().startswith("#EXTINF:"):
            i += 1
            continue

        extinf_line = i + 1
        extinf_count += 1
        extinf = line

        j = i + 1
        stream_url = ""

        while j < len(lines):
            candidate = lines[j].strip().lstrip("\ufeff")

            if not candidate:
                j += 1
                continue

            if candidate.upper().startswith("#EXTINF:"):
                break

            if candidate.startswith("#"):
                directive_count += 1
                j += 1
                continue

            stream_url = candidate
            break

        if stream_url:
            display = (
                extinf.split(",", 1)[1].strip()
                if "," in extinf else ""
            )

            entries.append({
                "extinf": extinf,
                "name": display or attr(extinf, "tvg-name"),
                "url": stream_url,
                "source": source_name,
                "source_line": extinf_line,
            })

            i = j + 1

        else:
            without_url += 1
            i = max(i + 1, j)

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
                        "Phoenix-Hub-SKALA-Lobachevsky/2.0 "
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
                "OK" if entries else "EMPTY_OR_NO_EXTINF_PAIRS"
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
            last_error = type(exc).__name__ + ": " + str(exc)

        result["error"] = last_error

        if attempt < FETCH_ATTEMPTS:
            time.sleep(min(2 ** (attempt - 1), 5))

    result["error"] = last_error
    return [], result


def collect_all_sources(
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:

    all_entries = []
    results = []

    print("[SKALA] Starting independent donor acquisition...", flush=True)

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
                f"[SKALA] {result['name']}: {result['status']} | "
                f"{result['paired_records']} pairs | "
                f"{result['bytes']} bytes | "
                f"attempts={result['attempts']}",
                flush=True,
            )

    order = {
        item[0]: index
        for index, item in enumerate(SOURCES)
    }

    results.sort(
        key=lambda item: order.get(item["name"], 10**9)
    )

    print(
        f"[SKALA] Acquisition complete: {len(all_entries)} records.",
        flush=True,
    )

    return all_entries, results


# =============================================================================
# SHARED OCCURRENCE INDEX
# =============================================================================

def build_indexes(
    donor_entries: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:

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
            if "," in extinf else ""
        )

        fallback_name = clean(entry.get("name", ""))

        visible_name = (
            display_name or tvg_name or fallback_name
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
            "group_title": group_title,
            "tvg_name": tvg_name,
            "tvg_id": tvg_id,
            "display_name": display_name,
            "fallback_name": fallback_name,
            "visible_name": visible_name,
            "identity": channel_identity,
            "url": stream_url,
            "domain": domain_of(stream_url),
            "extinf": extinf,
            "metadata_origin": metadata_origin,
            "tags": quality_tags(
                display_name,
                tvg_name,
                fallback_name,
            ),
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
# SET SIMILARITY AND HYPERBOLIC GEOMETRY
# =============================================================================

def jaccard(left: set[str], right: set[str]) -> float:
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

    d(x,y) = arcosh(1 + 2|x-y|² /
                    ((1-|x|²)(1-|y|²)))
    """

    x1, y1 = left
    x2, y2 = right

    norm_left = x1 * x1 + y1 * y1
    norm_right = x2 * x2 + y2 * y2

    delta = (x1 - x2) ** 2 + (y1 - y2) ** 2

    denominator = (
        (1.0 - norm_left)
        * (1.0 - norm_right)
    )

    denominator = max(denominator, 1e-15)

    argument = 1.0 + 2.0 * delta / denominator
    argument = max(1.0, argument)

    return math.acosh(argument)


def build_group_profiles(
    groups: Mapping[str, Sequence[Mapping[str, Any]]],
) -> dict[str, dict[str, set[str]]]:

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
            "quality": {
                tag
                for item in items
                for tag in item["tags"]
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
            "urls": {
                item["url"]
                for item in items
                if item["url"]
            },
        }

    return profiles


def multidimensional_similarity(
    left: Mapping[str, set[str]],
    right: Mapping[str, set[str]],
) -> dict[str, float]:
    """
    Independent feature similarities.

    No arbitrary weighted sum is used as a canonical metric.
    Components remain separately visible and auditable.
    """

    return {
        "channel": jaccard(left["channels"], right["channels"]),
        "source": jaccard(left["sources"], right["sources"]),
        "quality": jaccard(left["quality"], right["quality"]),
        "tvg_id": jaccard(left["tvg_ids"], right["tvg_ids"]),
        "name": jaccard(left["names"], right["names"]),
        "url": jaccard(left["urls"], right["urls"]),
    }


def build_group_relations(
    profiles: Mapping[str, Mapping[str, set[str]]],
) -> list[dict[str, Any]]:

    names = sorted(profiles, key=sort_key)
    relations = []

    for i, left_name in enumerate(names):
        for right_name in names[i + 1:]:
            left = profiles[left_name]
            right = profiles[right_name]

            components = multidimensional_similarity(left, right)

            shared_channels = sorted(
                left["channels"] & right["channels"],
                key=sort_key,
            )

            shared_urls = sorted(
                left["urls"] & right["urls"],
                key=sort_key,
            )

            # Mean is explicitly exploratory and not a proven metric.
            exploratory_score = (
                sum(components.values()) / len(components)
            )

            if (
                shared_channels
                or shared_urls
                or exploratory_score > 0
            ):
                relations.append({
                    "left": left_name,
                    "right": right_name,
                    "shared_channels": shared_channels,
                    "shared_urls": shared_urls,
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
    profiles: Mapping[str, Mapping[str, set[str]]],
) -> tuple[dict[str, tuple[float, float]], list[dict[str, Any]]]:
    """
    Deterministic exploratory placement in the Poincare disk.

    Radius is based on average dissimilarity to other groups.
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
                    sum(components.values()) / len(components)
                )

            average_similarity = (
                sum(similarities) / len(similarities)
                if similarities else 0.0
            )

            radius = min(
                0.82,
                max(0.03, 0.82 * (1.0 - average_similarity)),
            )

            angle = 2.0 * math.pi * index / count

        coordinates[name] = (
            radius * math.cos(angle),
            radius * math.sin(angle),
        )

    distances = []

    for i, left in enumerate(names):
        for right in names[i + 1:]:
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
# CHANNEL CROSSWALK AND ALIAS HYPOTHESES
# =============================================================================

def build_identity_index(
    channels: Mapping[str, Sequence[Mapping[str, Any]]],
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
                item["display_name"] for item in items
            ),
            "tvg_names": unique(
                item["tvg_name"] for item in items
            ),
            "tvg_ids": unique(
                item["tvg_id"] for item in items
            ),
            "fallback_names": unique(
                item["fallback_name"] for item in items
            ),
            "groups": unique(
                item["group_title"] or "<БЕЗ group-title>"
                for item in items
            ),
            "sources": unique(
                item["source"] for item in items
            ),
            "tags": unique(
                tag for item in items for tag in item["tags"]
            ),
        }

    return result


def build_alias_hypotheses(
    identity_index: Mapping[str, Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """
    Crosswalk different conservative identities by exact normalized names.

    These are hypotheses only. They are never merged into one identity.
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

        ids = sorted(identities, key=sort_key)

        for i, left in enumerate(ids):
            for right in ids[i + 1:]:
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
# MAP REPORT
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

    report = []

    report.extend([
        "=" * 112,
        PROJECT_NAME,
        "SKALA / LOBACHEVSKY — STRUCTURAL MAP",
        "=" * 112,
        f"Version: {VERSION}",
        f"Version code: {VERSION_CODE}",
        f"Build ID: {BUILD_ID}",
        f"Revision: {REVISION}",
        f"Run ID: {run_id}",
        f"Generated: {time.strftime('%Y-%m-%dT%H:%M:%S')}",
        "",
        "MODEL POLICY",
        "Conservative identities are candidate keys, not proof of content identity.",
        "Exact matches, similarities and hypotheses are kept distinct.",
        "No automatic merging, deletion, renaming or reclassification.",
        "All original occurrences and stream URLs are preserved below.",
        "",
        "MATHEMATICAL MODEL",
        "Group feature dimensions:",
        "  C = channel identity sets",
        "  S = contributing source sets",
        "  Q = quality/format tag sets",
        "  I = tvg-id sets",
        "  N = normalized name sets",
        "  U = exact URL sets",
        "",
        "Each Jaccard component is reported independently.",
        "Exploratory score = arithmetic mean of six components.",
        "This score is descriptive, not a proven metric.",
        "Poincare coordinates are deterministic exploratory placements.",
        "Hyperbolic distance is calculated inside the unit disk.",
        "",
        "=" * 112,
        "GLOBAL STATISTICS",
        "=" * 112,
        f"Occurrences: {len(occurrences)}",
        f"Groups: {len(groups)}",
        f"Candidate identities: {len(channels)}",
        f"Ungrouped occurrences: {len(ungrouped)}",
        f"Group relation pairs: {len(group_relations)}",
        f"Poincare coordinates: {len(coordinates)}",
        f"Poincare distance pairs: {len(poincare_distances)}",
        f"Alias hypotheses: {len(alias_hypotheses)}",
        "",
        "=" * 112,
        "1. COMPLETE GROUP / CHANNEL INVENTORY",
        "=" * 112,
        "GROUP TITLE\tCHANNEL LIST",
        "-" * 112,
    ])

    row_count = 0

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
            "GROUP TITLE\tCHANNEL LIST",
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

            line = [
                "identity=" + quoted(identity),
                "names=" + quoted(" | ".join(names)),
                "occurrences=" + str(len(channel_items)),
                "tvg-id=" + quoted(" | ".join(unique(
                    item["tvg_id"] for item in channel_items
                ))),
                "tvg-name=" + quoted(" | ".join(unique(
                    item["tvg_name"] for item in channel_items
                ))),
                "display-name=" + quoted(" | ".join(unique(
                    item["display_name"] for item in channel_items
                ))),
                "sources=" + quoted(" | ".join(unique(
                    item["source"] for item in channel_items
                ))),
                "tags=" + quoted(" | ".join(unique(
                    tag for item in channel_items for tag in item["tags"]
                ))),
            ]

            report.append(
                quoted(group_name) + "\t" + " ; ".join(line)
            )
            row_count += 1

    report.extend([
        "",
        "=" * 112,
        "2. CROSS-GROUP CHANNEL INTERSECTIONS",
        "=" * 112,
        "Exact conservative identity intersections.",
        "A shared identity does not authorize group merging.",
        "",
    ])

    exact_intersections = 0

    for number, relation in enumerate(group_relations, 1):
        shared = relation["shared_channels"]
        if not shared:
            continue

        exact_intersections += 1

        report.extend([
            f"[GROUP INTERSECTION {number}]",
            "LEFT: " + quoted(relation["left"]),
            "RIGHT: " + quoted(relation["right"]),
            f"SHARED CHANNEL IDENTITIES: {len(shared)}",
            "SHARED IDENTITIES:",
        ])

        for identity in shared:
            data = identity_index.get(identity, {})
            report.append(
                "  " + quoted(identity)
                + " | names=" + quoted(" | ".join(data.get("names", [])))
                + " | tvg-id=" + quoted(" | ".join(data.get("tvg_ids", [])))
            )

        report.append("")

    if not exact_intersections:
        report.append("No exact shared channel identities between groups.")

    report.extend([
        "=" * 112,
        "3. MULTIDIMENSIONAL GROUP RELATIONS",
        "=" * 112,
        "Components are independent Jaccard similarities in [0,1].",
        "No component is silently substituted for another.",
        "",
    ])

    for relation in group_relations:
        c = relation["components"]

        report.extend([
            "LEFT: " + quoted(relation["left"]),
            "RIGHT: " + quoted(relation["right"]),
            f"CHANNEL JACCARD: {c['channel']:.6f}",
            f"SOURCE JACCARD: {c['source']:.6f}",
            f"QUALITY JACCARD: {c['quality']:.6f}",
            f"TVG-ID JACCARD: {c['tvg_id']:.6f}",
            f"NAME JACCARD: {c['name']:.6f}",
            f"EXACT-URL JACCARD: {c['url']:.6f}",
            f"EXPLORATORY MEAN: {relation['exploratory_score']:.6f}",
            "",
        ])

    report.extend([
        "=" * 112,
        "4. POINCARE HYPERBOLIC MAP",
        "=" * 112,
        "Disk radius: 1.0; generated coordinates remain inside radius 0.82.",
        "Coordinates are heuristic visualization positions.",
        "They are not an isometric embedding of the feature graph.",
        "",
    ])

    for group_name in sorted(coordinates, key=sort_key):
        x, y = coordinates[group_name]
        report.append(
            "GROUP: " + quoted(group_name)
            + f" | x={x:.9f} | y={y:.9f}"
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

    report.extend([
        "",
        "=" * 112,
        "5. SOURCE INTERSECTIONS",
        "=" * 112,
        "Identities represented by more than one donor source.",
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
        report.append("No identities shared by multiple sources.")

    report.extend([
        "=" * 112,
        "6. IDENTITY VARIANTS",
        "=" * 112,
        "Original tvg-id, tvg-name and display-name values are preserved.",
        "",
    ])

    variant_count = 0

    for identity, data in sorted(
        identity_index.items(),
        key=lambda item: sort_key(item[0]),
    ):
        if not (
            len(data["names"]) > 1
            or len(data["tvg_ids"]) > 1
            or len(data["tvg_names"]) > 1
            or len(data["display_names"]) > 1
        ):
            continue

        variant_count += 1

        report.extend([
            "[IDENTITY VARIANT " + str(variant_count) + "]",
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
        report.append("No cross-identity exact-name hypotheses detected.")

    report.extend([
        "=" * 112,
        "8. COMPLETE OCCURRENCE PROVENANCE",
        "=" * 112,
        "Every parsed occurrence appears here exactly once.",
        "Original URL is included in this structural report.",
        "",
    ])

    for number, item in enumerate(occurrences, 1):
        report.extend([
            f"[OCCURRENCE {number:06d}]",
            "IDENTITY: " + quoted(item["identity"]),
            "GROUP: " + quoted(item["group_title"]),
            "SOURCE: " + quoted(item["source"]),
            "SOURCE LINE: " + str(item["source_line"]),
            "DISPLAY-NAME: " + quoted(item["display_name"]),
            "TVG-NAME: " + quoted(item["tvg_name"]),
            "TVG-ID: " + quoted(item["tvg_id"]),
            "FALLBACK-NAME: " + quoted(item["fallback_name"]),
            "URL: " + quoted(item["url"]),
            "DOMAIN: " + quoted(item["domain"]),
            "TAGS: " + quoted(" | ".join(item["tags"])),
            "METADATA ORIGIN: " + item["metadata_origin"],
            "ORIGINAL EXTINF: " + quoted(item["extinf"]),
            "",
        ])

    report.extend([
        "=" * 112,
        "9. UNGROUPED OCCURRENCES",
        "=" * 112,
    ])

    for number, item in enumerate(ungrouped, 1):
        report.extend([
            f"[UNGROUPED {number:06d}]",
            "SOURCE: " + quoted(item["source"]),
            "SOURCE LINE: " + str(item["source_line"]),
            "IDENTITY: " + quoted(item["identity"]),
            "NAME: " + quoted(item["visible_name"]),
            "URL: " + quoted(item["url"]),
            "EXTINF: " + quoted(item["extinf"]),
            "",
        ])

    grouped_count = sum(len(items) for items in groups.values())

    integrity = (
        grouped_count + len(ungrouped) == len(occurrences)
    )

    report.extend([
        "=" * 112,
        "10. MAP INTEGRITY",
        "=" * 112,
        f"Occurrences: {len(occurrences)}",
        f"Grouped occurrences: {grouped_count}",
        f"Ungrouped occurrences: {len(ungrouped)}",
        f"Inventory rows: {row_count}",
        f"Candidate identities: {len(channels)}",
        f"Group relation pairs: {len(group_relations)}",
        f"Source intersections: {source_intersections}",
        f"Identity variants: {variant_count}",
        f"Alias hypotheses: {len(alias_hypotheses)}",
        "Integrity: " + ("PASS" if integrity else "FAIL"),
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
        "inventory_rows": row_count,
        "integrity": int(integrity),
    }

    return "\n".join(report) + "\n", stats


# =============================================================================
# TECHNICAL REPORT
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
    empty_url_count = 0

    for item in occurrences:
        url = item["url"]

        if not url:
            empty_url_count += 1
            continue

        exact_url_index[url].append(item)

        hostname = item["domain"]
        if hostname:
            domain_counts[hostname.casefold()] += 1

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
        "This journal contains acquisition, URL and technical diagnostics.",
        "Structural group/channel relations are in SKALA_MAP.txt.",
        "No donor playlist is modified.",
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
            "EXTINF WITHOUT URL: " + str(result.get("extinf_without_url", 0)),
            "DIRECTIVES: " + str(result.get("directives", 0)),
            "ATTEMPTS: " + str(result.get("attempts", 0)),
            "ERROR: " + quoted(result.get("error", "")),
            "ORIGINAL SOURCE URL: " + quoted(result.get("url", "")),
        ])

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
            "CONFIGURED URL: " + quoted(source_urls.get(name, "")),
            "SCANNED OCCURRENCES: " + str(source_occurrences.get(name, 0)),
        ])

    report.extend([
        "",
        "=" * 112,
        "3. COMPLETE STREAM URL INVENTORY",
        "=" * 112,
        "Every occurrence URL is retained without rewriting.",
        "",
    ])

    for number, item in enumerate(occurrences, 1):
        report.extend([
            f"[STREAM {number:06d}]",
            "SOURCE: " + quoted(item["source"]),
            "SOURCE LINE: " + str(item["source_line"]),
            "GROUP: " + quoted(item["group_title"]),
            "IDENTITY: " + quoted(item["identity"]),
            "NAME: " + quoted(item["visible_name"]),
            "URL: " + quoted(item["url"]),
            "DOMAIN: " + quoted(item["domain"]),
            "",
        ])

    report.extend([
        "=" * 112,
        "4. DOMAIN DISTRIBUTION",
        "=" * 112,
    ])

    for hostname, count in sorted(
        domain_counts.items(),
        key=lambda item: (-item[1], item[0]),
    ):
        report.append(
            "DOMAIN: " + quoted(hostname)
            + " | occurrences=" + str(count)
        )

    if not domain_counts:
        report.append("No stream domains detected.")

    report.extend([
        "",
        "=" * 112,
        "5. EXACT URL REPETITIONS",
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
            "DOMAIN: " + quoted(domain_of(url)),
        ])

        for item in items:
            report.append(
                "  source=" + quoted(item["source"])
                + " | line=" + str(item["source_line"])
                + " | group=" + quoted(item["group_title"])
                + " | name=" + quoted(item["visible_name"])
            )

        report.append("")

    if not duplicate_url_count:
        report.append("No exact duplicate URLs detected.")

    report.extend([
        "=" * 112,
        "6. TECHNICAL WARNINGS",
        "=" * 112,
    ])

    warning_count = 0

    for item in indexes["ungrouped"]:
        warning_count += 1
        report.extend([
            f"[WARNING {warning_count:06d}] MISSING_GROUP_TITLE",
            "SOURCE: " + quoted(item["source"]),
            "LINE: " + str(item["source_line"]),
            "NAME: " + quoted(item["visible_name"]),
            "URL: " + quoted(item["url"]),
            "",
        ])

    for item in indexes["missing_names"]:
        warning_count += 1
        report.extend([
            f"[WARNING {warning_count:06d}] MISSING_CHANNEL_NAME",
            "SOURCE: " + quoted(item["source"]),
            "LINE: " + str(item["source_line"]),
            "URL: " + quoted(item["url"]),
            "EXTINF: " + quoted(item["extinf"]),
            "",
        ])

    generic_groups = []

    for group_name, items in indexes["groups"].items():
        folded = re.sub(
            r"\s+",
            " ",
            group_name.strip().casefold(),
        )

        if folded in GENERIC_GROUP_NAMES:
            generic_groups.append((group_name, len(items)))

    for group_name, count in generic_groups:
        warning_count += 1
        report.extend([
            f"[WARNING {warning_count:06d}] GENERIC_GROUP_REVIEW",
            "GROUP: " + quoted(group_name),
            f"OCCURRENCES: {count}",
            "",
        ])

    if warning_count == 0:
        report.append("No structural warnings detected.")

    report.extend([
        "=" * 112,
        "7. SOURCE PARSING ANOMALIES",
        "=" * 112,
    ])

    extinf_without_url = 0

    for result in source_results:
        count = int(result.get("extinf_without_url", 0) or 0)
        if count:
            extinf_without_url += count
            report.extend([
                "SOURCE: " + quoted(result.get("name", "")),
                f"EXTINF WITHOUT URL: {count}",
                "ERROR: " + quoted(result.get("error", "")),
                "",
            ])

    if not extinf_without_url:
        report.append("No EXTINF-without-URL records reported.")

    total_bytes = sum(
        int(item.get("bytes", 0) or 0)
        for item in source_results
    )

    total_lines = sum(
        int(item.get("lines", 0) or 0)
        for item in source_results
    )

    total_extinf = sum(
        int(item.get("extinf_records", 0) or 0)
        for item in source_results
    )

    total_paired = sum(
        int(item.get("paired_records", 0) or 0)
        for item in source_results
    )

    total_attempts = sum(
        int(item.get("attempts", 0) or 0)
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
        "8. TECHNICAL STATISTICS",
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
        f"Scanned occurrences: {len(occurrences)}",
        f"Unique exact URLs: {len(exact_url_index)}",
        f"Repeated exact URLs: {duplicate_url_count}",
        f"Empty URLs: {empty_url_count}",
        f"Distinct domains: {len(domain_counts)}",
        f"EXTINF without URL: {extinf_without_url}",
        f"Technical warnings: {warning_count}",
        "",
        "=" * 112,
        "9. CROSS-REPORT INTEGRITY",
        "=" * 112,
        f"MAP occurrences: {map_stats['occurrences']}",
        f"TECHNICAL occurrences: {len(occurrences)}",
        f"MAP groups: {map_stats['groups']}",
        f"MAP identities: {map_stats['identities']}",
        f"MAP alias hypotheses: {map_stats['alias_candidates']}",
        "Occurrence consistency: "
        + (
            "PASS"
            if map_stats["occurrences"] == len(occurrences)
            else "FAIL"
        ),
        "Source occurrence consistency: "
        + (
            "PASS"
            if sum(source_occurrences.values()) == len(occurrences)
            else "FAIL"
        ),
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
    }

    return "\n".join(report) + "\n", stats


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

    print("[SKALA] Building shared indexes...", flush=True)
    indexes = build_indexes(donor_entries)

    print("[SKALA] Building identity crosswalk...", flush=True)
    identity_index = build_identity_index(indexes["channels"])
    alias_hypotheses = build_alias_hypotheses(identity_index)

    print("[SKALA] Building multidimensional group profiles...", flush=True)
    profiles = build_group_profiles(indexes["groups"])
    group_relations = build_group_relations(profiles)

    print("[SKALA] Calculating Poincare map...", flush=True)
    coordinates, poincare_distances = build_poincare_map(profiles)

    print("[SKALA] Building structural map...", flush=True)
    map_content, map_stats = build_map_report(
        indexes=indexes,
        group_relations=group_relations,
        coordinates=coordinates,
        poincare_distances=poincare_distances,
        identity_index=identity_index,
        alias_hypotheses=alias_hypotheses,
        run_id=run_id,
    )

    print("[SKALA] Building technical journal...", flush=True)
    technical_content, technical_stats = build_technical_report(
        indexes=indexes,
        sources=sources or (),
        source_results=source_results or (),
        run_id=run_id,
        map_stats=map_stats,
    )

    map_path = os.path.join(log_dir, MAP_FILENAME)
    technical_path = os.path.join(log_dir, TECHNICAL_FILENAME)

    print("[SKALA] Writing both reports...", flush=True)

    atomic_write_pair(
        map_path,
        map_content,
        technical_path,
        technical_content,
    )

    elapsed = time.monotonic() - started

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
            if (
                map_stats["integrity"]
                and map_stats["occurrences"] == len(indexes["occurrences"])
            )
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
            "read-only two-journal donor cartographer."
        )
    )

    parser.add_argument(
        "--log-dir",
        default=LOG_DIR,
        help="Каталог для двух TXT-журналов.",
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
        default=max(1, MAX_SOURCE_BYTES // (1024 * 1024)),
        help="Максимальный размер одного источника в мегабайтах.",
    )

    args = parser.parse_args()

    MAX_SOURCE_WORKERS = max(1, args.workers)
    FETCH_TIMEOUT = max(3, args.timeout)
    FETCH_ATTEMPTS = max(1, args.attempts)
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
    print("SKALA / LOBACHEVSKY — MULTIDIMENSIONAL CARTOGRAPHER")
    print(f"Version: {VERSION} | Code: {VERSION_CODE}")
    print(f"Build: {BUILD_ID} | Run: {run_id}")
    print(f"Independent sources: {len(SOURCES)}")
    print(
        f"Workers: {MAX_SOURCE_WORKERS} | "
        f"Timeout: {FETCH_TIMEOUT}s | "
        f"Attempts: {FETCH_ATTEMPTS}"
    )
    print("Output: SKALA_MAP.txt + SKALA_TECHNICAL.txt")
    print("Mode: READ-ONLY")
    print("No collector import.")
    print("No playlist modifications.")
    print("=" * 76)

    # Download each configured donor exactly once.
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
    print(f"Exact cross-group intersections: {summary['group_intersections']}")
    print(f"Multidimensional relation pairs: {summary['group_relation_pairs']}")
    print(f"Cross-source intersections: {summary['source_intersections']}")
    print(f"Alias hypotheses: {summary['alias_candidates']}")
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
    print("Оба журнала сформированы из одного набора данных.")
    print("=" * 76)

    return 0 if summary["integrity"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
