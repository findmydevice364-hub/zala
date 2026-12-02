#!/usr/bin/env python3
# coding: utf-8
"""
Phoenix Hub — SKALA / Lobachevsky read-only donor-pool cartographer.

The scanner:
- reads the completed donor pool without modifying entries;
- preserves raw group-title, tvg-name, tvg-id and EXTINF display-name separately;
- writes one complete TXT journal;
- records source provenance, all group contents and all channel occurrences;
- builds an exploratory Poincare map from group/channel co-occurrence;
- reports review flags, never silently normalizes or changes categories.

The Poincare projection is an interpretable co-occurrence geometry, not a
trained semantic embedding and not an automatic classification engine.
"""

from __future__ import annotations

import json
import math
import os
import re
import time
import uuid
import argparse
import urllib.request
import urllib.error
import concurrent.futures
import socket
from collections import defaultdict
from typing import Any, Iterable, Mapping, Optional, Sequence


REPORT_FILENAME = "SKALA_Aliaces_Lobachevsky.txt"

_GENERIC_GROUP_NAMES = {
    "entertainment", "global", "general", "misc", "miscellaneous",
    "various", "other", "others", "uncategorized",
    "общее", "разное", "прочее", "прочие",
}


def _attr(extinf: str, name: str) -> str:
    """Extract one quoted EXTINF attribute without altering its value."""
    if not extinf:
        return ""
    pattern = (
        r'(?<![\w-])'
        + re.escape(name)
        + r'\s*=\s*(["\'])(.*?)\1'
    )
    match = re.search(pattern, extinf, re.IGNORECASE)
    return match.group(2).strip() if match else ""


def _quoted(value: Any) -> str:
    """JSON quoting keeps arbitrary source text unambiguous in the TXT log."""
    return json.dumps("" if value is None else str(value), ensure_ascii=False)


def _identity(
    tvg_id: str,
    tvg_name: str,
    display_name: str,
    fallback_name: str,
) -> str:
    """
    Conservative comparison key.
    Raw values are retained in every occurrence and are never overwritten.
    """
    if tvg_id:
        return "tvg-id:" + tvg_id.strip().casefold()
    candidate = tvg_name or display_name or fallback_name or ""
    candidate = re.sub(r"\s+", " ", candidate.strip().casefold())
    candidate = candidate.replace("ё", "е")
    return "name:" + candidate if candidate else ""


def _quality_tags(*values: str) -> list[str]:
    """Detect descriptive tags without removing them from source names."""
    joined = " ".join(value for value in values if value)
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
    # +1/+2 etc. are time-shift markers, not geographic regions.
    tags.extend(
        "TIMESHIFT:" + value
        for value in re.findall(r"(?<!\w)(\+\d{1,2})(?!\w)", joined)
    )
    return list(dict.fromkeys(tags))


def _poincare_distance(left: Sequence[float], right: Sequence[float]) -> float:
    """Hyperbolic distance in the unit Poincare ball."""
    if len(left) != len(right):
        raise ValueError("Poincare vectors have different dimensions")

    left_norm_sq = sum(x * x for x in left)
    right_norm_sq = sum(x * x for x in right)
    diff_sq = sum((x - y) ** 2 for x, y in zip(left, right))
    denominator = (
        max(1e-12, 1.0 - left_norm_sq)
        * max(1e-12, 1.0 - right_norm_sq)
    )
    argument = max(1.0, 1.0 + 2.0 * diff_sq / denominator)
    return math.acosh(argument)


def _atomic_write(path: str, content: str) -> None:
    """Replace the previous run's report atomically."""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    temporary = path + ".tmp"
    try:
        with open(temporary, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except Exception:
        try:
            if os.path.exists(temporary):
                os.remove(temporary)
        except OSError:
            pass
        raise


def run_scan(
    donor_entries: Iterable[Mapping[str, Any]],
    source_counts: Optional[Mapping[str, int]] = None,
    sources: Optional[Sequence[Sequence[Any]]] = None,
    run_id: str = "",
    version: str = "unknown",
    build_id: str = "unknown",
    log_dir: str = "logs",
    source_results: Optional[Sequence[Mapping[str, Any]]] = None,
) -> dict[str, Any]:
    """
    Scan a completed donor pool and write one complete TXT report.

    This function does not mutate donor_entries or any entry contained in it.
    It performs no network access and does not change playlist/category data.
    """
    started_at = time.strftime("%Y-%m-%dT%H:%M:%S")
    source_counts = dict(source_counts or {})
    source_urls = {
        str(item[0]): str(item[1])
        for item in (sources or ())
        if isinstance(item, (tuple, list)) and len(item) >= 2
    }

    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    channels: dict[str, list[dict[str, Any]]] = defaultdict(list)
    source_occurrences: dict[str, int] = defaultdict(int)
    ungrouped: list[dict[str, Any]] = []
    missing_names: list[dict[str, Any]] = []
    occurrences: list[dict[str, Any]] = []

    # Only read source dictionaries. No entry is normalized in place.
    for index, entry in enumerate(donor_entries, 1):
        if not isinstance(entry, Mapping):
            continue

        extinf = str(entry.get("extinf", "") or "")
        source = str(entry.get("source", "UNKNOWN_SOURCE") or "UNKNOWN_SOURCE")
        source_line = entry.get("source_line", "")
        stream_url = str(entry.get("url", "") or "")

        group_title = _attr(extinf, "group-title")
        tvg_name = _attr(extinf, "tvg-name")
        tvg_id = _attr(extinf, "tvg-id")
        display_name = extinf.split(",", 1)[1].strip() if "," in extinf else ""
        fallback_name = str(entry.get("name", "") or "")
        visible_name = display_name or tvg_name or fallback_name
        channel_id = _identity(tvg_id, tvg_name, display_name, fallback_name)

        record = {
            "index": index,
            "source": source,
            "source_line": source_line,
            "group_title": group_title,
            "tvg_name": tvg_name,
            "tvg_id": tvg_id,
            "display_name": display_name,
            "fallback_name": fallback_name,
            "identity": channel_id,
            "url": stream_url,
            "extinf": extinf,
            "metadata_origin": (
                "SYNTHETIC_DISNEY_HLS"
                if entry.get("hls_manifest")
                else "SOURCE_EXTINF"
            ),
            "tags": _quality_tags(display_name, tvg_name, fallback_name),
        }
        occurrences.append(record)
        source_occurrences[source] += 1
        channels[channel_id or ("unnamed-occurrence:" + str(index))].append(record)

        if group_title:
            # Exact group-title is retained. No aliases are merged.
            groups[group_title].append(record)
        else:
            ungrouped.append(record)

        if not visible_name:
            missing_names.append(record)

    # Build group/channel sets for the exploratory geometric map.
    group_names = sorted(groups, key=str.casefold)
    group_channel_sets = {
        name: {item["identity"] for item in groups[name] if item["identity"]}
        for name in group_names
    }

    vectors: dict[str, list[float]] = {}
    for group_name in group_names:
        left_set = group_channel_sets[group_name]
        profile = []
        for other_name in group_names:
            right_set = group_channel_sets[other_name]
            union = left_set | right_set
            profile.append(
                len(left_set & right_set) / len(union) if union else 0.0
            )
        norm = math.sqrt(sum(value * value for value in profile))
        if norm > 0.80:
            profile = [value * (0.80 / norm) for value in profile]
        vectors[group_name] = profile

    relations: list[dict[str, Any]] = []
    for left_index, left_name in enumerate(group_names):
        left_set = group_channel_sets[left_name]
        for right_name in group_names[left_index + 1:]:
            right_set = group_channel_sets[right_name]
            shared = len(left_set & right_set)
            union_count = len(left_set | right_set)
            jaccard = shared / union_count if union_count else 0.0
            relations.append({
                "left": left_name,
                "right": right_name,
                "shared": shared,
                "jaccard": jaccard,
                "distance": _poincare_distance(
                    vectors[left_name], vectors[right_name]
                ),
            })

    # Review flags only: never automatically reassign a group or channel.
    anomalies: list[tuple[str, str, str]] = []
    for group_name in group_names:
        folded = re.sub(r"\s+", " ", group_name.strip().casefold())
        if folded in _GENERIC_GROUP_NAMES:
            anomalies.append((
                "GENERIC_GROUP_REVIEW",
                group_name,
                "Широкая/общая исходная группа; содержимое требует ручной проверки.",
            ))

    for item in ungrouped:
        anomalies.append((
            "MISSING_GROUP_TITLE",
            item["display_name"] or item["tvg_name"] or item["fallback_name"],
            f"Источник {item['source']}, строка {item['source_line']}: group-title отсутствует.",
        ))

    for item in missing_names:
        anomalies.append((
            "MISSING_CHANNEL_NAME",
            f"{item['source']}:{item['source_line']}",
            "Нет display-name, tvg-name и fallback name.",
        ))

    for channel_id, items in channels.items():
        if not channel_id or len(items) < 2:
            continue
        distinct_groups = sorted({
            item["group_title"] or "<БЕЗ group-title>" for item in items
        })
        distinct_display = sorted({
            item["display_name"] for item in items if item["display_name"]
        })
        if len(distinct_groups) > 1:
            anomalies.append((
                "CHANNEL_IN_MULTIPLE_GROUPS",
                channel_id,
                "Исходные группы: " + " | ".join(distinct_groups),
            ))
        if len(distinct_display) > 1 and channel_id.startswith("tvg-id:"):
            anomalies.append((
                "TVG_ID_NAME_VARIANTS",
                channel_id,
                "Варианты display-name: " + " | ".join(distinct_display),
            ))

    report: list[str] = []
    report.extend([
        "=" * 100,
        "PHOENIX HUB — SKALA / LOBACHEVSKY READ-ONLY CARTOGRAPHER",
        "Единый полный журнал: " + REPORT_FILENAME,
        "=" * 100,
        "Время запуска: " + started_at,
        "Run ID: " + (run_id or "UNAVAILABLE"),
        "Version: " + str(version),
        "Build ID: " + str(build_id),
        "",
        "ПОЛИТИКА СКАНЕРА",
        "- READ-ONLY: исходные donor_entries не изменяются.",
        "- Исходные group-title сохраняются дословно; алиасы не объединяются.",
        "- group-title, tvg-name, tvg-id и EXTINF display-name рассматриваются отдельно.",
        "- HD/SD/4K/UHD/HEVC и +N фиксируются как признаки, но не удаляются.",
        "- +N является признаком timeshift, а не географическим регионом.",
        "- Геометрическая карта исследовательская; она не назначает категории.",
        "- Аномалии являются REVIEW-подсказками, не автоматическими исправлениями.",
        "",
        "ОБЩАЯ СТАТИСТИКА",
        "Записей в пуле: " + str(len(occurrences)),
        "Исходных group-title: " + str(len(groups)),
        "Записей без group-title: " + str(len(ungrouped)),
        "Идентификаторов/вариантов каналов: " + str(len(channels)),
        "Источников с записями: " + str(len(source_occurrences)),
        "Аномалий/предупреждений: " + str(len(anomalies)),
        "",
        "=" * 100,
        "1. SOURCE ACQUISITION — СОСТОЯНИЕ САМОСТОЯТЕЛЬНОЙ ЗАГРУЗКИ",
        "=" * 100,
    ])

    if not source_results:
        report.append("Данные о загрузке источников не переданы.")
    else:
        for result in source_results:
            report.extend([
                "SOURCE: " + str(result.get("name", "UNKNOWN")),
                "  status: " + str(result.get("status", "UNKNOWN")),
                "  http_status: " + str(result.get("http_status", "")),
                "  bytes: " + str(result.get("bytes", 0)),
                "  lines: " + str(result.get("lines", 0)),
                "  extinf_records: " + str(result.get("extinf_records", 0)),
                "  paired_records: " + str(result.get("paired_records", 0)),
                "  extinf_without_url: " + str(result.get("extinf_without_url", 0)),
                "  attempts: " + str(result.get("attempts", 0)),
                "  error: " + _quoted(result.get("error", "")),
                "  url: " + _quoted(result.get("url", "")),
            ])

    report.extend([
        "",
        "=" * 100,
        "2. SOURCE DISTRIBUTION — РАСПРЕДЕЛЕНИЕ ПО ИСТОЧНИКАМ",
        "=" * 100,
    ])

    for source_name in sorted(
        set(source_counts) | set(source_occurrences), key=str.casefold
    ):
        report.extend([
            "SOURCE: " + str(source_name),
            "  donor_count: " + str(source_counts.get(source_name, 0)),
            "  scanned_occurrences: " + str(source_occurrences.get(source_name, 0)),
            "  source_url: " + _quoted(source_urls.get(source_name, "")),
        ])

    report.extend([
        "",
        "=" * 100,
        "2. COMPLETE RAW GROUP INVENTORY — ПОЛНЫЙ ИСХОДНЫЙ ИНВЕНТАРЬ ГРУПП",
        "=" * 100,
    ])

    if not group_names:
        report.append("Исходные group-title не обнаружены.")

    for group_number, group_name in enumerate(group_names, 1):
        items = groups[group_name]
        source_names = sorted({item["source"] for item in items}, key=str.casefold)
        unique_ids = {item["identity"] for item in items if item["identity"]}
        report.extend([
            "",
            f"[GROUP {group_number}] RAW group-title = {_quoted(group_name)}",
            "  occurrences: " + str(len(items)),
            "  candidate_unique_channel_identities: " + str(len(unique_ids)),
            "  sources: " + ", ".join(source_names),
            "  COMPLETE CONTENTS — каждая исходная запись:",
        ])
        for item_number, item in enumerate(items, 1):
            report.extend([
                f"  {item_number:04d}. source={_quoted(item['source'])} line={item['source_line']}",
                "       display-name=" + _quoted(item["display_name"]),
                "       tvg-name=" + _quoted(item["tvg_name"]),
                "       tvg-id=" + _quoted(item["tvg_id"]),
                "       tags=" + _quoted(", ".join(item["tags"])),
                "       stream-url=" + _quoted(item["url"]),
                "       metadata-origin=" + item["metadata_origin"],
                "       original-EXTINF=" + _quoted(item["extinf"]),
            ])

    report.extend([
        "",
        "=" * 100,
        "4. UNGROUPED RECORDS — ЗАПИСИ БЕЗ group-title",
        "=" * 100,
    ])
    if not ungrouped:
        report.append("Нет.")
    for number, item in enumerate(ungrouped, 1):
        report.extend([
            f"{number:04d}. source={_quoted(item['source'])} line={item['source_line']}",
            "     display-name=" + _quoted(item["display_name"]),
            "     tvg-name=" + _quoted(item["tvg_name"]),
            "     tvg-id=" + _quoted(item["tvg_id"]),
            "     stream-url=" + _quoted(item["url"]),
            "     metadata-origin=" + item["metadata_origin"],
            "     original-EXTINF=" + _quoted(item["extinf"]),
        ])

    report.extend([
        "",
        "=" * 100,
        "5. CHANNEL INVENTORY — КАНАЛЫ И ВСЕ ИХ ВСТРЕЧИ",
        "=" * 100,
    ])
    for channel_number, channel_id in enumerate(
        sorted(channels, key=str.casefold), 1
    ):
        items = channels[channel_id]
        report.extend([
            "",
            f"[CHANNEL {channel_number}] identity={_quoted(channel_id)}",
            "  occurrences: " + str(len(items)),
        ])
        for item_number, item in enumerate(items, 1):
            report.extend([
                f"  {item_number:04d}. group-title={_quoted(item['group_title'])}"
                + f" source={_quoted(item['source'])} line={item['source_line']}",
                "       display-name=" + _quoted(item["display_name"]),
                "       tvg-name=" + _quoted(item["tvg_name"]),
                "       tvg-id=" + _quoted(item["tvg_id"]),
                "       tags=" + _quoted(", ".join(item["tags"])),
                "       stream-url=" + _quoted(item["url"]),
            ])

    report.extend([
        "",
        "=" * 100,
        "6. HYPERBOLIC RELATION MAP — ИССЛЕДОВАТЕЛЬСКАЯ КАРТА ГРУПП",
        "=" * 100,
        "Профиль группы = Jaccard-сходство её множества channel identity "
        "с множествами остальных групп.",
        "Затем рассчитывается гиперболическое расстояние Пуанкаре "
        "в единичном шаре.",
        "Это карта пересечений/структурного сходства, а не обученная "
        "семантическая модель и не классификатор.",
        "Исходные названия групп не сливаются.",
    ])

    if not relations:
        report.append("Недостаточно двух групп для попарного сравнения.")
    else:
        report.append("Полный список попарных отношений (каждая пара ровно один раз):")
        for relation in sorted(
            relations,
            key=lambda item: (
                item["distance"],
                item["left"].casefold(),
                item["right"].casefold(),
            ),
        ):
            report.append(
                "  left=" + _quoted(relation["left"])
                + " | right=" + _quoted(relation["right"])
                + f" | poincare_distance={relation['distance']:.6f}"
                + f" | shared_channel_ids={relation['shared']}"
                + f" | jaccard={relation['jaccard']:.6f}"
            )

    report.extend([
        "",
        "=" * 100,
        "7. CLASSIFICATION ANOMALIES — СИГНАЛЫ ДЛЯ РУЧНОЙ ПРОВЕРКИ",
        "=" * 100,
    ])
    if not anomalies:
        report.append("Автоматически выявленных структурных сигналов нет.")
    for number, (kind, subject, details) in enumerate(anomalies, 1):
        report.extend([
            f"{number:04d}. [{kind}] subject={_quoted(subject)}",
            "      " + details,
        ])

    grouped_count = sum(len(items) for items in groups.values())
    report.extend([
        "",
        "=" * 100,
        "8. INTEGRITY / COMPLETENESS",
        "=" * 100,
        "Scanned occurrence count: " + str(len(occurrences)),
        "Group inventory occurrence count: " + str(grouped_count),
        "Ungrouped occurrence count: " + str(len(ungrouped)),
        "Group + ungrouped total: " + str(grouped_count + len(ungrouped)),
        "Integrity check: "
        + ("PASS" if grouped_count + len(ungrouped) == len(occurrences) else "FAIL"),
        "",
        "Конец журнала.",
        "=" * 100,
    ])

    report_path = os.path.join(log_dir, REPORT_FILENAME)
    _atomic_write(report_path, "\n".join(report) + "\n")

    return {
        "records": len(occurrences),
        "groups": len(groups),
        "ungrouped": len(ungrouped),
        "channel_identities": len(channels),
        "anomalies": len(anomalies),
        "log_path": report_path,
    }




# =============================================================================
# INDEPENDENT DONOR REGISTRY — 30 SOURCES
# =============================================================================

VERSION = "3.9.0-alpha.1"
VERSION_CODE = "31.9.0.1"
BUILD_ID = "P3100-A1-20261201"
RELEASE_CHANNEL = "ALPHA"
REVISION = "30-SOURCE-DREG-DUAL-RTRS3"
PROJECT_NAME = 'Phoenix Hub "Baryshnikov"'
SCRIPT_NAME = "phh_skala_lobachevsky.py"

_DEFAULT_SOURCES = [
    ("PHOENIX_NGENIX", "https://raw.githubusercontent.com/Phoenix89S/IpTV_playlist_2026Ru/main/ngenix_found_1.m3u", False),
    ("FREE_TV_RUSSIA", "https://raw.githubusercontent.com/Free-TV/IPTV/refs/heads/master/playlists/playlist_russia.m3u8", False),
    ("PHOENIX_SUPER_RTRS", "https://raw.githubusercontent.com/Phoenix89S/Mir-IpTV-Ru-/main/Super_RTRS_2026.m3u", False),
    ("PHOENIX_TEST_CHANNELS", "https://raw.githubusercontent.com/Phoenix89S/IpTV_playlist_2026Ru/gh-pages/test_channels.m3u", False),
    ("IPTV_ORG_UA_AVTO", "https://iptv.org.ua/iptv/avto-full.m3u", False),
    ("SMART_IPTV_RUSSIA", "https://smart-iptv.ru/russia.m3u", False),
    ("DMITRYI55_RUIPTV", "https://raw.githubusercontent.com/Dmitryi55/ruIPTV/main/IPTVru.m3u", False),
    ("ZALA_N", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/zala_N.m3u", False),
    ("ZALA_AGGREGATED_MASTER", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/find_output/04_final/AGGREGATED_MASTER.m3u", False),
    ("CHEBUR", "https://raw.githubusercontent.com/spartvan/iptvrus/dh-pages/Чебур.NET_2.m3u", False),
    ("VVV1NEGRET_IPTVRU", "https://raw.githubusercontent.com/vvv1negret/iptvru/main/IPTVru.m3u", False),
    ("ARTEM_ART998_IPTVRU", "https://raw.githubusercontent.com/artem-art998/IPTVru/main/iptv126.m3u", False),
    ("DISNEY_HLS", "https://raw.githubusercontent.com/kanaldisneyplus/Disney_iptvRU/main/hls/playlist.m3u8", False),
    ("HVK_CONTROL", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/hvk.m3u", True),
    ("ZALA_CHANNELS_INVENTORY", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/find_output/03_channels/channels_inventory.m3u", False),
    ("ZALA_ALISKA", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/Aliska.m3u", False),
    ("VASIL_PLAYLIST", "https://raw.githubusercontent.com/vasil133767-afk/my-iptv/main/playlist.m3u", False),
    ("OSOBO_B", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/B.m3u", False),
    ("OSOBO_DDD", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/DDD.m3u", False),
    ("OSOBO_HH1", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/HH%20(1).m3u", False),
    ("OSOBO_HH", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/HH.m3u", False),
    ("OSOBO_PL1", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/PL1.m3u", False),
    ("OSOBO_RAPID", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/RAPID.m3u", False),
    ("OSOBO_RO", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/RO.m3u", False),
    ("OSOBO_T", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/T.m3u", False),
    ("OSOBO_CHANNELS", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/channels.m3u", False),
    ("OSOBO_LIST", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/list.m3u", False),
    ("OSOBO_PLAYLIST2", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/playlist(2).m3u", False),
    ("OSOBO_PLAYLIST", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/playlist.m3u", False),
    ("OSOBO_WET", "https://raw.githubusercontent.com/findmydevice364-hub/zala/main/osobo/weT.m3u", False),
]

# Match the collector's environment override convention, without importing it.
_ENV_NAMES = [
    "SOURCE_URL", "SECOND_SOURCE_URL", "THIRD_SOURCE_URL", "TEST_CHANNELS_URL",
    "FIFTH_SOURCE_URL", "SIXTH_SOURCE_URL", "SEVENTH_SOURCE_URL", "EIGHTH_SOURCE_URL",
    "NINTH_SOURCE_URL", "CHEBUR_SOURCE_URL", "ELEVENTH_SOURCE_URL", "TWELFTH_SOURCE_URL",
    "DISNEY_SOURCE_URL", "HVK_CONTROL_SOURCE_URL", "CHANNELS_INVENTORY_SOURCE_URL",
    "ALISKA_SOURCE_URL", "VASIL_SOURCE_URL", "OSOBO_B_SOURCE_URL", "OSOBO_DDD_SOURCE_URL",
    "OSOBO_HH1_SOURCE_URL", "OSOBO_HH_SOURCE_URL", "OSOBO_PL1_SOURCE_URL",
    "OSOBO_RAPID_SOURCE_URL", "OSOBO_RO_SOURCE_URL", "OSOBO_T_SOURCE_URL",
    "OSOBO_CHANNELS_SOURCE_URL", "OSOBO_LIST_SOURCE_URL", "OSOBO_PLAYLIST2_SOURCE_URL",
    "OSOBO_PLAYLIST_SOURCE_URL", "OSOBO_WET_SOURCE_URL",
]

SOURCES = []
for (_name, _default_url, _is_hvk), _env_name in zip(_DEFAULT_SOURCES, _ENV_NAMES):
    SOURCES.append((_name, os.environ.get(_env_name, _default_url).strip(), _is_hvk))

FETCH_TIMEOUT = max(3, int(os.environ.get("SKALA_FETCH_TIMEOUT", "35")))
FETCH_ATTEMPTS = max(1, int(os.environ.get("SKALA_FETCH_ATTEMPTS", "3")))
MAX_SOURCE_WORKERS = max(1, int(os.environ.get("SKALA_MAX_SOURCE_WORKERS", "10")))
MAX_SOURCE_BYTES = max(1024 * 1024, int(os.environ.get("SKALA_MAX_SOURCE_BYTES", str(40 * 1024 * 1024))))
LOG_DIR = os.environ.get("SKALA_LOG_DIR", "logs")
REPORT_PATH = os.path.join(LOG_DIR, REPORT_FILENAME)


def _decode_payload(payload: bytes) -> str:
    """Decode common playlist encodings without losing readable Cyrillic."""
    if payload.startswith((b"\xff\xfe", b"\xfe\xff")):
        return payload.decode("utf-16", errors="replace")
    for encoding in ("utf-8-sig", "cp1251", "utf-16"):
        try:
            return payload.decode(encoding)
        except UnicodeDecodeError:
            continue
    return payload.decode("utf-8", errors="replace")


def _parse_m3u(text: str, source_name: str) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Extract only EXTINF + following stream-URL pairs; ignore preamble URLs."""
    lines = text.splitlines()
    entries: list[dict[str, Any]] = []
    extinf_count = 0
    without_url = 0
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
                # Preserve scanning across per-entry directives (#EXTVLCOPT, #KODIPROP, etc.).
                j += 1
                continue
            stream_url = candidate
            break
        if stream_url:
            display = extinf.split(",", 1)[1].strip() if "," in extinf else ""
            entries.append({
                "extinf": extinf,
                "name": display or _attr(extinf, "tvg-name"),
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
    }


def _fetch_one(source: tuple[str, str, bool]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    name, url, is_hvk = source
    result: dict[str, Any] = {
        "name": name, "url": url, "is_hvk": bool(is_hvk), "status": "FAILED",
        "http_status": "", "bytes": 0, "lines": 0, "extinf_records": 0,
        "paired_records": 0, "extinf_without_url": 0, "attempts": 0, "error": "",
    }
    if not url:
        result["error"] = "Пустой URL: проверьте переменную окружения для источника."
        return [], result

    last_error = ""
    for attempt in range(1, FETCH_ATTEMPTS + 1):
        result["attempts"] = attempt
        try:
            request = urllib.request.Request(url, headers={
                "User-Agent": "Phoenix-Hub-SKALA-Lobachevsky/1.0 (+read-only playlist metadata scanner)",
                "Accept": "application/vnd.apple.mpegurl, audio/x-mpegurl, text/plain, */*",
                "Cache-Control": "no-cache",
            })
            with urllib.request.urlopen(request, timeout=FETCH_TIMEOUT) as response:
                status = getattr(response, "status", 200)
                payload = response.read(MAX_SOURCE_BYTES + 1)
            if len(payload) > MAX_SOURCE_BYTES:
                raise ValueError(f"Источник превышает лимит {MAX_SOURCE_BYTES} байт; загрузка остановлена")
            result["http_status"] = status
            result["bytes"] = len(payload)
            content = _decode_payload(payload)
            entries, stats = _parse_m3u(content, name)
            result.update(stats)
            result["status"] = "OK" if entries else "EMPTY_OR_NO_EXTINF_PAIRS"
            return entries, result
        except urllib.error.HTTPError as exc:
            last_error = f"HTTP {exc.code}: {exc.reason}"
            result["http_status"] = exc.code
        except (urllib.error.URLError, TimeoutError, socket.timeout) as exc:
            last_error = f"NETWORK: {getattr(exc, 'reason', exc)}"
        except Exception as exc:
            last_error = f"{type(exc).__name__}: {exc}"
        result["error"] = last_error
        if attempt < FETCH_ATTEMPTS:
            time.sleep(min(2 ** (attempt - 1), 5))
    return [], result


def collect_all_sources() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Fetch all configured donors independently and retain per-source failures."""
    all_entries: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_SOURCE_WORKERS) as pool:
        future_map = {pool.submit(_fetch_one, source): source for source in SOURCES}
        for future in concurrent.futures.as_completed(future_map):
            source_entries, result = future.result()
            all_entries.extend(source_entries)
            results.append(result)
            print(
                f"[SKALA] {result['name']}: {result['status']} | "
                f"{result['paired_records']} pairs | {result['bytes']} bytes",
                flush=True,
            )
    order = {item[0]: index for index, item in enumerate(SOURCES)}
    results.sort(key=lambda item: order.get(item["name"], 10**9))
    return all_entries, results


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Standalone read-only Phoenix Hub SKALA / Lobachevsky donor metadata scanner."
    )
    global MAX_SOURCE_WORKERS, FETCH_TIMEOUT, FETCH_ATTEMPTS
    parser.add_argument("--log-dir", default=LOG_DIR, help="Каталог для единственного TXT-отчёта")
    parser.add_argument("--workers", type=int, default=MAX_SOURCE_WORKERS, help="Параллельная загрузка доноров")
    parser.add_argument("--timeout", type=int, default=FETCH_TIMEOUT, help="Таймаут одного HTTP-запроса, секунд")
    parser.add_argument("--attempts", type=int, default=FETCH_ATTEMPTS, help="Число попыток загрузки каждого источника")
    args = parser.parse_args()

    MAX_SOURCE_WORKERS = max(1, args.workers)
    FETCH_TIMEOUT = max(3, args.timeout)
    FETCH_ATTEMPTS = max(1, args.attempts)

    run_id = time.strftime("SKALA-%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]
    print("=" * 72)
    print("PHOENIX HUB — SKALA / LOBACHEVSKY")
    print(f"Version: {VERSION} | Build: {BUILD_ID} | Run: {run_id}")
    print(f"Independent sources: {len(SOURCES)} | workers: {MAX_SOURCE_WORKERS}")
    print("Mode: READ-ONLY; no collector import; no playlist modifications")
    print("=" * 72)

    entries, source_results = collect_all_sources()
    source_counts = {result["name"]: result["paired_records"] for result in source_results}
    summary = run_scan(
        entries,
        source_counts=source_counts,
        sources=SOURCES,
        run_id=run_id,
        version=VERSION,
        build_id=BUILD_ID,
        log_dir=args.log_dir,
        source_results=source_results,
    )

    ok_sources = sum(1 for item in source_results if item["status"] == "OK")
    failed_sources = len(source_results) - ok_sources
    print("-" * 72)
    print(f"Sources OK: {ok_sources}/{len(SOURCES)} | failed/empty: {failed_sources}")
    print(f"Channel records: {summary['records']} | raw groups: {summary['groups']}")
    print(f"Ungrouped: {summary['ungrouped']} | review flags: {summary['anomalies']}")
    print(f"REPORT: {summary['log_path']}")
    print("Сканирование завершено. Исходные плейлисты не изменялись.")
    return 0 if ok_sources else 2


if __name__ == "__main__":
    raise SystemExit(main())
