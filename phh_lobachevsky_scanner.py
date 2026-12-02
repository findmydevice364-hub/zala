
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

Purpose:
    Independent donor-pool scanner and metadata cartographer.

OUTPUT ARCHITECTURE:
    1. SKALA_MAP.txt
       - Two-column GROUP TITLE / CHANNEL LIST inventory.
       - Complete original group inventory.
       - Cross-group channel intersections.
       - Source intersections.
       - tvg-id / tvg-name / display-name variants.
       - Alias candidates.
       - All original channel occurrences and provenance.

    2. SKALA_TECHNICAL.txt
       - Source acquisition and HTTP results.
       - Source distribution.
       - Stream URL inventory.
       - Domain distribution.
       - Parsing warnings.
       - Technical errors.
       - Processing statistics.
       - Integrity checks.

POLICY:
    - READ-ONLY.
    - No donor playlist modifications.
    - No automatic category reassignment.
    - No automatic alias merging.
    - No automatic channel deletion.
    - Exact original metadata is preserved.
    - All source occurrences are retained.
    - Both reports are generated from one scan.
    - No repeated source downloads for report generation.

The group comparison uses exact conservative channel identities.
A matching identity is a review candidate, not proof of identical
broadcast content.

==============================================================================
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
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
# REPORT CONFIGURATION
# =============================================================================

MAP_FILENAME = "SKALA_MAP.txt"
TECHNICAL_FILENAME = "SKALA_TECHNICAL.txt"

VERSION = "3.9.0-alpha.2"
VERSION_CODE = "31.9.0.2"
BUILD_ID = "P3100-A2-20261202"

RELEASE_CHANNEL = "ALPHA"
REVISION = "30-SOURCE-DREG-DUAL-SKALA-MAP-TECH"

PROJECT_NAME = 'Phoenix Hub "Baryshnikov"'
SCRIPT_NAME = "phh_skala_lobachevsky.py"

_GENERIC_GROUP_NAMES = {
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
    """Unambiguous UTF-8 JSON representation for TXT reports."""

    if value is None:
        value = ""

    return json.dumps(
        str(value),
        ensure_ascii=False,
    )


def _clean_text(value: Any) -> str:
    if value is None:
        return ""

    return str(value).strip()


def _sort_key(value: Any) -> str:
    return str(value).casefold()


def _unique(values: Iterable[Any]) -> list[str]:
    """Preserve first occurrence while removing exact repeated values."""

    result = []
    seen = set()

    for value in values:
        value = _clean_text(value)

        if not value or value in seen:
            continue

        seen.add(value)
        result.append(value)

    return result


def _identity(
    tvg_id: str,
    tvg_name: str,
    display_name: str,
    fallback_name: str,
) -> str:
    """
    Conservative comparison identity.

    Priority:
        1. tvg-id
        2. tvg-name
        3. display-name
        4. fallback name

    Original fields remain untouched in the occurrence records.
    """

    if tvg_id:
        return "tvg-id:" + tvg_id.strip().casefold()

    candidate = (
        tvg_name
        or display_name
        or fallback_name
        or ""
    )

    candidate = re.sub(
        r"\s+",
        " ",
        candidate.strip().casefold(),
    )

    candidate = candidate.replace("ё", "е")

    return "name:" + candidate if candidate else ""


def _quality_tags(*values: str) -> list[str]:
    """Detect quality and timeshift markers without modifying names."""

    joined = " ".join(
        value for value in values if value
    )

    patterns = (
        ("4K/UHD", r"(?<!\w)(?:4k|uhd)(?!\w)"),
        ("FHD", r"(?<!\w)(?:full[\s-]?hd|fhd)(?!\w)"),
        ("HD", r"(?<!\w)hd(?!\w)"),
        ("SD", r"(?<!\w)sd(?!\w)"),
        ("HEVC/H.265", r"(?<!\w)(?:hevc|h\.?265)(?!\w)"),
    )

    tags = [
        label
        for label, pattern in patterns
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


def _normalize_request_url(url: str) -> str:
    """
    Encode non-ASCII URL characters.

    This handles source URLs containing Cyrillic path components,
    including the CHEBUR filename.

    The original URL is retained separately in source provenance.
    """

    url = _clean_text(url)

    if not url:
        return ""

    parts = urlsplit(url)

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


def _domain(url: str) -> str:
    try:
        return urlsplit(url).hostname or ""
    except Exception:
        return ""


def _atomic_write(path: str, content: str) -> None:
    """Write a report through a temporary file and atomic replacement."""

    directory = os.path.dirname(path) or "."

    os.makedirs(
        directory,
        exist_ok=True,
    )

    temporary = path + ".tmp"

    try:
        with open(
            temporary,
            "w",
            encoding="utf-8",
            newline="\n",
        ) as handle:

            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())

        os.replace(
            temporary,
            path,
        )

    except Exception:

        try:
            if os.path.exists(temporary):
                os.remove(temporary)
        except OSError:
            pass

        raise


def _atomic_write_pair(
    map_path: str,
    map_content: str,
    technical_path: str,
    technical_content: str,
) -> None:
    """
    Prepare both complete reports before replacing either destination.

    Each destination is replaced atomically.
    A filesystem cannot guarantee a truly atomic two-file transaction,
    but this prevents publishing partially written report contents.
    """

    paths = (
        (map_path, map_content),
        (technical_path, technical_content),
    )

    temporary_paths = []

    try:

        for path, content in paths:

            directory = os.path.dirname(path) or "."

            os.makedirs(
                directory,
                exist_ok=True,
            )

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

            temporary_paths.append(
                (temporary, path)
            )

        for temporary, destination in temporary_paths:
            os.replace(
                temporary,
                destination,
            )

    except Exception:

        for temporary, _ in temporary_paths:

            try:
                if os.path.exists(temporary):
                    os.remove(temporary)
            except OSError:
                pass

        raise


# =============================================================================
# SCAN AND BUILD DATA INDEXES
# =============================================================================

def _build_indexes(
    donor_entries: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:
    """
    Build all analytical indexes in one pass.

    Original donor dictionaries are never modified.
    Every valid occurrence is retained.
    """

    groups = defaultdict(list)
    channels = defaultdict(list)
    source_occurrences = Counter()

    ungrouped = []
    missing_names = []
    occurrences = []

    for index, entry in enumerate(donor_entries, 1):

        if not isinstance(entry, Mapping):
            continue

        extinf = _clean_text(
            entry.get("extinf", "")
        )

        source = (
            _clean_text(entry.get("source"))
            or "UNKNOWN_SOURCE"
        )

        source_line = entry.get(
            "source_line",
            "",
        )

        stream_url = _clean_text(
            entry.get("url", "")
        )

        group_title = _attr(
            extinf,
            "group-title",
        )

        tvg_name = _attr(
            extinf,
            "tvg-name",
        )

        tvg_id = _attr(
            extinf,
            "tvg-id",
        )

        display_name = (
            extinf.split(",", 1)[1].strip()
            if "," in extinf
            else ""
        )

        fallback_name = _clean_text(
            entry.get("name", "")
        )

        visible_name = (
            display_name
            or tvg_name
            or fallback_name
        )

        channel_id = _identity(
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
            "identity": channel_id,
            "url": stream_url,
            "extinf": extinf,
            "metadata_origin": metadata_origin,
            "tags": _quality_tags(
                display_name,
                tvg_name,
                fallback_name,
            ),
        }

        occurrences.append(record)

        source_occurrences[source] += 1

        # Every occurrence remains available, even without an identity.
        effective_identity = (
            channel_id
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
        "ungrouped": ungrouped,
        "missing_names": missing_names,
        "occurrences": occurrences,
    }


# =============================================================================
# GROUP AND CHANNEL RELATIONS
# =============================================================================

def _build_group_identities(
    groups: Mapping[str, Sequence[Mapping[str, Any]]],
) -> dict[str, set[str]]:

    result = {}

    for group_name, items in groups.items():

        result[group_name] = {
            item["identity"]
            for item in items
            if item["identity"]
        }

    return result


def _build_group_relations(
    group_identities: Mapping[str, set[str]],
) -> list[dict[str, Any]]:
    """
    Calculate exact pairwise channel intersections.

    Uses sparse sets instead of a dense group-by-group embedding matrix.
    """

    group_names = sorted(
        group_identities,
        key=_sort_key,
    )

    relations = []

    for left_index, left_name in enumerate(group_names):

        left_set = group_identities[left_name]

        for right_name in group_names[left_index + 1:]:

            right_set = group_identities[right_name]

            shared_ids = left_set & right_set

            if not shared_ids:
                continue

            union_count = len(
                left_set | right_set
            )

            relations.append({
                "left": left_name,
                "right": right_name,
                "shared": len(shared_ids),
                "jaccard": (
                    len(shared_ids) / union_count
                    if union_count
                    else 0.0
                ),
                "shared_ids": sorted(
                    shared_ids,
                    key=_sort_key,
                ),
            })

    relations.sort(
        key=lambda item: (
            -item["shared"],
            -item["jaccard"],
            _sort_key(item["left"]),
            _sort_key(item["right"]),
        )
    )

    return relations


def _build_identity_groups(
    channels: Mapping[str, Sequence[Mapping[str, Any]]],
) -> dict[str, dict[str, Any]]:
    """
    Build a global identity index.

    No identity is discarded.
    Names and identifiers are preserved as separate values.
    """

    result = {}

    for channel_id, items in channels.items():

        names = []
        tvg_names = []
        tvg_ids = []
        display_names = []
        fallback_names = []
        groups = []
        sources = []
        tags = []

        for item in items:

            names.extend([
                item["display_name"],
                item["tvg_name"],
                item["fallback_name"],
            ])

            display_names.append(
                item["display_name"]
            )

            tvg_names.append(
                item["tvg_name"]
            )

            tvg_ids.append(
                item["tvg_id"]
            )

            fallback_names.append(
                item["fallback_name"]
            )

            groups.append(
                item["group_title"]
                or "<БЕЗ group-title>"
            )

            sources.append(
                item["source"]
            )

            tags.extend(
                item["tags"]
            )

        result[channel_id] = {
            "items": list(items),
            "names": _unique(names),
            "display_names": _unique(display_names),
            "tvg_names": _unique(tvg_names),
            "tvg_ids": _unique(tvg_ids),
            "fallback_names": _unique(fallback_names),
            "groups": _unique(groups),
            "sources": _unique(sources),
            "tags": _unique(tags),
        }

    return result


# =============================================================================
# MAP REPORT
# =============================================================================

def _build_map_report(
    indexes: Mapping[str, Any],
    group_relations: Sequence[Mapping[str, Any]],
    run_id: str,
    source_counts: Mapping[str, int],
) -> tuple[str, dict[str, int]]:

    groups = indexes["groups"]
    channels = indexes["channels"]
    ungrouped = indexes["ungrouped"]
    occurrences = indexes["occurrences"]

    identity_index = _build_identity_groups(
        channels
    )

    group_names = sorted(
        groups,
        key=_sort_key,
    )

    report = []

    report.extend([
        "=" * 110,
        'PHOENIX HUB "BARYSHNIKOV"',
        "SKALA / LOBACHEVSKY — GROUP AND CHANNEL MAP",
        "=" * 110,
        "Version: " + VERSION,
        "Build ID: " + BUILD_ID,
        "Run ID: " + run_id,
        "Generated: " + time.strftime("%Y-%m-%dT%H:%M:%S"),
        "",
        "DOCUMENT PURPOSE",
        "Complete group/channel identity and coincidence map.",
        "All original channel occurrences are preserved.",
        "No playlist records are modified or deleted.",
        "No automatic channel normalization is performed.",
        "",
        "IDENTITY POLICY",
        "1. tvg-id has comparison priority.",
        "2. tvg-name is used when tvg-id is absent.",
        "3. display-name is used when both identifiers are absent.",
        "4. Original metadata values are never overwritten.",
        "5. Different names under one tvg-id are recorded as variants.",
        "6. Matching identities are review candidates, not proof of identical streams.",
        "",
        "GLOBAL STATISTICS",
        "Total channel occurrences: " + str(len(occurrences)),
        "Original group-title count: " + str(len(groups)),
        "Ungrouped occurrences: " + str(len(ungrouped)),
        "Candidate channel identities: " + str(len(channels)),
        "Identity groups with multiple occurrences: "
        + str(sum(1 for value in channels.values() if len(value) > 1)),
        "Groups with at least one intersection: "
        + str(len({
            name
            for relation in group_relations
            for name in (relation["left"], relation["right"])
        })),
        "Non-empty group intersection pairs: "
        + str(len(group_relations)),
        "",
        "=" * 110,
        "1. COMPLETE GROUP / CHANNEL INVENTORY",
        "=" * 110,
        "TWO-COLUMN FORMAT:",
        "GROUP TITLE\tCHANNEL LIST",
        "-" * 110,
    ])

    total_group_channel_rows = 0

    for group_number, group_name in enumerate(group_names, 1):

        items = groups[group_name]

        identity_groups = defaultdict(list)

        for item in items:

            identity = (
                item["identity"]
                or "unnamed-occurrence:" + str(item["index"])
            )

            identity_groups[identity].append(item)

        report.extend([
            "",
            f"GROUP NUMBER: {group_number}",
            "RAW GROUP TITLE: " + _quoted(group_name),
            "TOTAL OCCURRENCES: " + str(len(items)),
            "CANDIDATE IDENTITIES: " + str(len(identity_groups)),
            "SOURCE COUNT: " + str(len({
                item["source"] for item in items
            })),
            "",
            "GROUP TITLE\tCHANNEL LIST",
        ])

        for channel_id in sorted(
            identity_groups,
            key=_sort_key,
        ):

            channel_items = identity_groups[channel_id]

            channel_data = identity_index[channel_id]

            primary_names = (
                channel_data["display_names"]
                or channel_data["tvg_names"]
                or channel_data["fallback_names"]
            )

            primary_name = (
                primary_names[0]
                if primary_names
                else "<NO NAME>"
            )

            aliases = _unique(
                channel_data["names"]
            )

            channel_details = [
                "channel=" + _quoted(primary_name),
                "identity=" + _quoted(channel_id),
                "occurrences=" + str(len(channel_items)),
                "tvg-id=" + _quoted(
                    ", ".join(channel_data["tvg_ids"])
                ),
                "tvg-name=" + _quoted(
                    ", ".join(channel_data["tvg_names"])
                ),
                "display-name-variants=" + _quoted(
                    " | ".join(channel_data["display_names"])
                ),
                "aliases=" + _quoted(
                    " | ".join(aliases)
                ),
                "sources=" + _quoted(
                    " | ".join(_unique(
                        item["source"]
                        for item in channel_items
                    ))
                ),
                "source-lines=" + _quoted(
                    " | ".join(
                        str(item["source_line"])
                        for item in channel_items
                    )
                ),
                "tags=" + _quoted(
                    ", ".join(channel_data["tags"])
                ),
            ]

            report.append(
                _quoted(group_name)
                + "\t"
                + " ; ".join(channel_details)
            )

            total_group_channel_rows += 1

    report.extend([
        "",
        "=" * 110,
        "2. CROSS-GROUP CHANNEL INTERSECTIONS",
        "=" * 110,
        "Only groups with at least one shared candidate identity are listed.",
        "All original group titles remain separate.",
        "A shared identity is not an instruction to merge groups.",
        "",
    ])

    if not group_relations:
        report.append(
            "No shared channel identities found between different groups."
        )

    for number, relation in enumerate(group_relations, 1):

        report.extend([
            f"[INTERSECTION {number}]",
            "LEFT GROUP: " + _quoted(relation["left"]),
            "RIGHT GROUP: " + _quoted(relation["right"]),
            "SHARED IDENTITIES: " + str(relation["shared"]),
            "JACCARD: " + f"{relation['jaccard']:.6f}",
            "SHARED CHANNEL IDENTITIES:",
        ])

        for channel_id in relation["shared_ids"]:

            channel_data = identity_index[channel_id]

            report.append(
                "  identity=" + _quoted(channel_id)
                + " | names=" + _quoted(
                    " | ".join(channel_data["names"])
                )
                + " | tvg-id=" + _quoted(
                    " | ".join(channel_data["tvg_ids"])
                )
                + " | sources=" + _quoted(
                    " | ".join(channel_data["sources"])
                )
            )

        report.append("")

    report.extend([
        "=" * 110,
        "3. SOURCE INTERSECTIONS",
        "=" * 110,
        "Lists the sources contributing occurrences of the same identity.",
        "Source intersections are descriptive and do not imply stream equivalence.",
        "",
    ])

    source_intersection_count = 0

    for channel_id in sorted(
        identity_index,
        key=_sort_key,
    ):

        data = identity_index[channel_id]

        if len(data["sources"]) < 2:
            continue

        source_intersection_count += 1

        report.extend([
            "IDENTITY: " + _quoted(channel_id),
            "CHANNEL NAMES: " + _quoted(
                " | ".join(data["names"])
            ),
            "GROUPS: " + _quoted(
                " | ".join(data["groups"])
            ),
            "SOURCES: " + _quoted(
                " | ".join(data["sources"])
            ),
            "OCCURRENCES: " + str(len(data["items"])),
            "",
        ])

    if not source_intersection_count:
        report.append(
            "No identities shared by multiple sources."
        )

    report.extend([
        "=" * 110,
        "4. NAME VARIANTS AND ALIAS CANDIDATES",
        "=" * 110,
        "Names are listed without automatic merging or normalization.",
        "An alias candidate is a metadata relationship requiring review.",
        "",
    ])

    alias_count = 0

    for channel_id in sorted(
        identity_index,
        key=_sort_key,
    ):

        data = identity_index[channel_id]

        has_variants = (
            len(data["names"]) > 1
            or len(data["tvg_ids"]) > 1
            or len(data["tvg_names"]) > 1
            or len(data["display_names"]) > 1
        )

        if not has_variants:
            continue

        alias_count += 1

        report.extend([
            "[ALIAS CANDIDATE " + str(alias_count) + "]",
            "IDENTITY: " + _quoted(channel_id),
            "ALL NAMES: " + _quoted(
                " | ".join(data["names"])
            ),
            "DISPLAY-NAME: " + _quoted(
                " | ".join(data["display_names"])
            ),
            "TVG-NAME: " + _quoted(
                " | ".join(data["tvg_names"])
            ),
            "TVG-ID: " + _quoted(
                " | ".join(data["tvg_ids"])
            ),
            "FALLBACK NAMES: " + _quoted(
                " | ".join(data["fallback_names"])
            ),
            "GROUPS: " + _quoted(
                " | ".join(data["groups"])
            ),
            "SOURCES: " + _quoted(
                " | ".join(data["sources"])
            ),
            "TAGS: " + _quoted(
                ", ".join(data["tags"])
            ),
            "OCCURRENCES: " + str(len(data["items"])),
            "",
        ])

    if not alias_count:
        report.append(
            "No multiple-name or identifier variants detected."
        )

    report.extend([
        "=" * 110,
        "5. COMPLETE GLOBAL CHANNEL OCCURRENCE PROVENANCE",
        "=" * 110,
        "Each original occurrence is represented exactly once in this section.",
        "URL values are kept in the separate technical journal.",
        "",
    ])

    for number, item in enumerate(occurrences, 1):

        report.extend([
            f"[OCCURRENCE {number:06d}]",
            "IDENTITY: " + _quoted(item["identity"]),
            "GROUP: " + _quoted(item["group_title"]),
            "SOURCE: " + _quoted(item["source"]),
            "SOURCE LINE: " + str(item["source_line"]),
            "DISPLAY-NAME: " + _quoted(item["display_name"]),
            "TVG-NAME: " + _quoted(item["tvg_name"]),
            "TVG-ID: " + _quoted(item["tvg_id"]),
            "FALLBACK-NAME: " + _quoted(item["fallback_name"]),
            "TAGS: " + _quoted(", ".join(item["tags"])),
            "METADATA ORIGIN: " + item["metadata_origin"],
            "",
        ])

    report.extend([
        "=" * 110,
        "6. UNGROUPED CHANNEL OCCURRENCES",
        "=" * 110,
        "Records without an original group-title are not discarded.",
        "",
    ])

    if not ungrouped:
        report.append("No ungrouped records.")

    for number, item in enumerate(ungrouped, 1):

        report.extend([
            f"[UNGROUPED {number:06d}]",
            "SOURCE: " + _quoted(item["source"]),
            "SOURCE LINE: " + str(item["source_line"]),
            "IDENTITY: " + _quoted(item["identity"]),
            "DISPLAY-NAME: " + _quoted(item["display_name"]),
            "TVG-NAME: " + _quoted(item["tvg_name"]),
            "TVG-ID: " + _quoted(item["tvg_id"]),
            "FALLBACK-NAME: " + _quoted(item["fallback_name"]),
            "ORIGINAL EXTINF: " + _quoted(item["extinf"]),
            "",
        ])

    grouped_count = sum(
        len(items)
        for items in groups.values()
    )

    report.extend([
        "=" * 110,
        "7. MAP INTEGRITY",
        "=" * 110,
        "Total scanned occurrences: " + str(len(occurrences)),
        "Grouped occurrences: " + str(grouped_count),
        "Ungrouped occurrences: " + str(len(ungrouped)),
        "Group/channel inventory rows: " + str(total_group_channel_rows),
        "Global identity entries: " + str(len(identity_index)),
        "Source intersection identities: " + str(source_intersection_count),
        "Alias/variant candidates: " + str(alias_count),
        "Group intersection pairs: " + str(len(group_relations)),
        "Integrity: "
        + (
            "PASS"
            if grouped_count + len(ungrouped) == len(occurrences)
            else "FAIL"
        ),
        "",
        "END OF SKALA MAP",
        "=" * 110,
    ])

    stats = {
        "groups": len(groups),
        "identities": len(channels),
        "ungrouped": len(ungrouped),
        "occurrences": len(occurrences),
        "group_intersections": len(group_relations),
        "source_intersections": source_intersection_count,
        "alias_candidates": alias_count,
        "group_channel_rows": total_group_channel_rows,
    }

    return "\n".join(report) + "\n", stats


# =============================================================================
# TECHNICAL REPORT
# =============================================================================

def _build_technical_report(
    indexes: Mapping[str, Any],
    source_counts: Mapping[str, int],
    sources: Optional[Sequence[Sequence[Any]]],
    source_results: Optional[Sequence[Mapping[str, Any]]],
    run_id: str,
    map_stats: Mapping[str, int],
) -> tuple[str, dict[str, int]]:

    occurrences = indexes["occurrences"]
    source_occurrences = indexes["source_occurrences"]
    ungrouped = indexes["ungrouped"]
    missing_names = indexes["missing_names"]

    source_urls = {
        str(item[0]): str(item[1])
        for item in (sources or ())
        if isinstance(item, (tuple, list))
        and len(item) >= 2
    }

    report = []

    report.extend([
        "=" * 110,
        'PHOENIX HUB "BARYSHNIKOV"',
        "SKALA / LOBACHEVSKY — TECHNICAL JOURNAL",
        "=" * 110,
        "Version: " + VERSION,
        "Build ID: " + BUILD_ID,
        "Run ID: " + run_id,
        "Generated: " + time.strftime("%Y-%m-%dT%H:%M:%S"),
        "",
        "DOCUMENT PURPOSE",
        "Technical acquisition, parsing, URL and integrity journal.",
        "Channel identity and alias analysis is stored in SKALA_MAP.txt.",
        "This journal does not modify donor playlists.",
        "",
        "=" * 110,
        "1. SOURCE ACQUISITION",
        "=" * 110,
    ])

    if not source_results:

        report.append(
            "Source acquisition results were not provided."
        )

    else:

        for result in source_results:

            report.extend([
                "",
                "SOURCE: " + str(
                    result.get("name", "UNKNOWN")
                ),
                "STATUS: " + str(
                    result.get("status", "UNKNOWN")
                ),
                "HTTP STATUS: " + str(
                    result.get("http_status", "")
                ),
                "BYTES: " + str(
                    result.get("bytes", 0)
                ),
                "LINES: " + str(
                    result.get("lines", 0)
                ),
                "EXTINF RECORDS: " + str(
                    result.get("extinf_records", 0)
                ),
                "PAIRED RECORDS: " + str(
                    result.get("paired_records", 0)
                ),
                "EXTINF WITHOUT URL: " + str(
                    result.get("extinf_without_url", 0)
                ),
                "ATTEMPTS: " + str(
                    result.get("attempts", 0)
                ),
                "ERROR: " + _quoted(
                    result.get("error", "")
                ),
                "ORIGINAL SOURCE URL: " + _quoted(
                    result.get("url", "")
                ),
            ])

    report.extend([
        "",
        "=" * 110,
        "2. SOURCE DISTRIBUTION",
        "=" * 110,
    ])

    all_source_names = (
        set(source_counts)
        | set(source_occurrences)
        | set(source_urls)
    )

    for source_name in sorted(
        all_source_names,
        key=_sort_key,
    ):

        report.extend([
            "",
            "SOURCE: " + _quoted(source_name),
            "DONOR COUNT: " + str(
                source_counts.get(source_name, 0)
            ),
            "SCANNED OCCURRENCES: " + str(
                source_occurrences.get(source_name, 0)
            ),
            "SOURCE URL: " + _quoted(
                source_urls.get(source_name, "")
            ),
        ])

    # -------------------------------------------------------------------------
    # Stream URL and domain inventory
    # -------------------------------------------------------------------------

    report.extend([
        "",
        "=" * 110,
        "3. STREAM URL INVENTORY",
        "=" * 110,
        "Every original stream URL occurrence is retained.",
        "URLs are not merged or rewritten in the report.",
        "",
    ])

    domain_counts = Counter()
    empty_url_count = 0
    exact_url_counts = Counter()

    for item in occurrences:

        url = item["url"]

        if not url:
            empty_url_count += 1
            continue

        exact_url_counts[url] += 1

        hostname = _domain(url)

        if hostname:
            domain_counts[hostname.casefold()] += 1

    for number, item in enumerate(occurrences, 1):

        report.extend([
            f"[STREAM {number:06d}]",
            "SOURCE: " + _quoted(item["source"]),
            "SOURCE LINE: " + str(item["source_line"]),
            "GROUP: " + _quoted(item["group_title"]),
            "IDENTITY: " + _quoted(item["identity"]),
            "DISPLAY-NAME: " + _quoted(item["display_name"]),
            "STREAM URL: " + _quoted(item["url"]),
            "DOMAIN: " + _quoted(_domain(item["url"])),
            "METADATA ORIGIN: " + item["metadata_origin"],
            "",
        ])

    report.extend([
        "=" * 110,
        "4. DOMAIN DISTRIBUTION",
        "=" * 110,
    ])

    for hostname, count in sorted(
        domain_counts.items(),
        key=lambda item: (-item[1], item[0]),
    ):

        report.append(
            "DOMAIN: " + _quoted(hostname)
            + " | occurrences=" + str(count)
        )

    if not domain_counts:
        report.append("No stream domains detected.")

    # -------------------------------------------------------------------------
    # Exact URL repetitions
    # -------------------------------------------------------------------------

    report.extend([
        "",
        "=" * 110,
        "5. EXACT STREAM URL REPETITIONS",
        "=" * 110,
        "Exact string equality only.",
        "Different URLs are not treated as identical streams.",
        "",
    ])

    duplicate_url_count = 0

    for url, count in sorted(
        exact_url_counts.items(),
        key=lambda item: (-item[1], item[0]),
    ):

        if count < 2:
            continue

        duplicate_url_count += 1

        report.extend([
            "URL: " + _quoted(url),
            "OCCURRENCES: " + str(count),
            "DOMAIN: " + _quoted(_domain(url)),
        ])

        for item in occurrences:

            if item["url"] != url:
                continue

            report.append(
                "  source=" + _quoted(item["source"])
                + " | line=" + str(item["source_line"])
                + " | group=" + _quoted(item["group_title"])
                + " | name=" + _quoted(item["display_name"])
            )

        report.append("")

    if not duplicate_url_count:
        report.append("No exact duplicate stream URLs detected.")

    # -------------------------------------------------------------------------
    # Technical warnings
    # -------------------------------------------------------------------------

    report.extend([
        "=" * 110,
        "6. TECHNICAL WARNINGS",
        "=" * 110,
    ])

    warning_count = 0

    for item in ungrouped:

        warning_count += 1

        report.extend([
            f"[WARNING {warning_count:06d}] MISSING_GROUP_TITLE",
            "SOURCE: " + _quoted(item["source"]),
            "SOURCE LINE: " + str(item["source_line"]),
            "CHANNEL: " + _quoted(item["display_name"]),
            "URL: " + _quoted(item["url"]),
            "",
        ])

    for item in missing_names:

        warning_count += 1

        report.extend([
            f"[WARNING {warning_count:06d}] MISSING_CHANNEL_NAME",
            "SOURCE: " + _quoted(item["source"]),
            "SOURCE LINE: " + str(item["source_line"]),
            "URL: " + _quoted(item["url"]),
            "EXTINF: " + _quoted(item["extinf"]),
            "",
        ])

    generic_groups = []

    for group_name, items in indexes["groups"].items():

        folded = re.sub(
            r"\s+",
            " ",
            group_name.strip().casefold(),
        )

        if folded in _GENERIC_GROUP_NAMES:
            generic_groups.append((
                group_name,
                len(items),
            ))

    for group_name, count in generic_groups:

        warning_count += 1

        report.extend([
            f"[WARNING {warning_count:06d}] GENERIC_GROUP_REVIEW",
            "GROUP: " + _quoted(group_name),
            "OCCURRENCES: " + str(count),
            "DETAIL: Broad or generic source group; manual review recommended.",
            "",
        ])

    if not warning_count:
        report.append("No technical or structural warnings detected.")

    # -------------------------------------------------------------------------
    # Acquisition parsing warnings
    # -------------------------------------------------------------------------

    report.extend([
        "=" * 110,
        "7. SOURCE PARSING ANOMALIES",
        "=" * 110,
    ])

    extinf_without_url_total = 0

    if source_results:

        for result in source_results:

            count = int(
                result.get("extinf_without_url", 0) or 0
            )

            if count <= 0:
                continue

            extinf_without_url_total += count

            report.extend([
                "SOURCE: " + _quoted(
                    result.get("name", "UNKNOWN")
                ),
                "EXTINF WITHOUT URL: " + str(count),
                "STATUS: REVIEW REQUIRED",
                "ERROR: " + _quoted(
                    result.get("error", "")
                ),
                "",
            ])

    if not extinf_without_url_total:
        report.append(
            "No EXTINF-without-URL records reported by acquisition."
        )

    # -------------------------------------------------------------------------
    # Technical statistics
    # -------------------------------------------------------------------------

    total_source_bytes = sum(
        int(item.get("bytes", 0) or 0)
        for item in (source_results or ())
    )

    total_source_lines = sum(
        int(item.get("lines", 0) or 0)
        for item in (source_results or ())
    )

    total_extinf = sum(
        int(item.get("extinf_records", 0) or 0)
        for item in (source_results or ())
    )

    total_paired = sum(
        int(item.get("paired_records", 0) or 0)
        for item in (source_results or ())
    )

    total_attempts = sum(
        int(item.get("attempts", 0) or 0)
        for item in (source_results or ())
    )

    ok_sources = sum(
        1
        for item in (source_results or ())
        if item.get("status") == "OK"
    )

    failed_sources = sum(
        1
        for item in (source_results or ())
        if item.get("status") == "FAILED"
    )

    empty_sources = sum(
        1
        for item in (source_results or ())
        if item.get("status") == "EMPTY_OR_NO_EXTINF_PAIRS"
    )

    report.extend([
        "",
        "=" * 110,
        "8. TECHNICAL STATISTICS",
        "=" * 110,
        "Configured sources: " + str(len(sources or ())),
        "Sources OK: " + str(ok_sources),
        "Sources FAILED: " + str(failed_sources),
        "Sources EMPTY: " + str(empty_sources),
        "Total acquisition attempts: " + str(total_attempts),
        "Total downloaded bytes: " + str(total_source_bytes),
        "Total downloaded lines: " + str(total_source_lines),
        "Total EXTINF records: " + str(total_extinf),
        "Total paired records: " + str(total_paired),
        "Total scanned occurrences: " + str(len(occurrences)),
        "Total unique exact URLs: " + str(len(exact_url_counts)),
        "Exact URLs repeated: " + str(duplicate_url_count),
        "Empty stream URLs: " + str(empty_url_count),
        "Distinct domains: " + str(len(domain_counts)),
        "EXTINF without URL: " + str(extinf_without_url_total),
        "Technical warnings: " + str(warning_count),
        "",
        "=" * 110,
        "9. CROSS-REPORT INTEGRITY",
        "=" * 110,
        "Map occurrence count: " + str(map_stats["occurrences"]),
        "Technical occurrence count: " + str(len(occurrences)),
        "Map group count: " + str(map_stats["groups"]),
        "Map identity count: " + str(map_stats["identities"]),
        "Map ungrouped count: " + str(map_stats["ungrouped"]),
        "Map intersection count: " + str(map_stats["group_intersections"]),
        "Map alias candidates: " + str(map_stats["alias_candidates"]),
        "Cross-report occurrence consistency: "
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
        "END OF TECHNICAL JOURNAL",
        "=" * 110,
    ])

    stats = {
        "sources_ok": ok_sources,
        "sources_failed": failed_sources,
        "sources_empty": empty_sources,
        "source_bytes": total_source_bytes,
        "source_lines": total_source_lines,
        "extinf_records": total_extinf,
        "paired_records": total_paired,
        "unique_urls": len(exact_url_counts),
        "duplicate_urls": duplicate_url_count,
        "domains": len(domain_counts),
        "warnings": warning_count,
        "extinf_without_url": extinf_without_url_total,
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
    """
    Scan a completed donor pool and create two complete TXT reports.

    One indexing pass is used for both reports.
    No network access occurs inside this function.
    No donor entry is modified.
    """

    started = time.monotonic()

    source_counts = dict(source_counts or {})

    if not run_id:
        run_id = (
            time.strftime("SKALA-%Y%m%d-%H%M%S")
            + "-"
            + uuid.uuid4().hex[:8]
        )

    print(
        "[SKALA] Building shared indexes...",
        flush=True,
    )

    indexes = _build_indexes(
        donor_entries
    )

    print(
        "[SKALA] Calculating group intersections...",
        flush=True,
    )

    group_identities = _build_group_identities(
        indexes["groups"]
    )

    group_relations = _build_group_relations(
        group_identities
    )

    print(
        "[SKALA] Building group/channel map...",
        flush=True,
    )

    map_content, map_stats = _build_map_report(
        indexes=indexes,
        group_relations=group_relations,
        run_id=run_id,
        source_counts=source_counts,
    )

    print(
        "[SKALA] Building technical journal...",
        flush=True,
    )

    technical_content, technical_stats = _build_technical_report(
        indexes=indexes,
        source_counts=source_counts,
        sources=sources,
        source_results=source_results,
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

    _atomic_write_pair(
        map_path,
        map_content,
        technical_path,
        technical_content,
    )

    elapsed = time.monotonic() - started

    return {
        "records": len(indexes["occurrences"]),
        "groups": map_stats["groups"],
        "identities": map_stats["identities"],
        "ungrouped": map_stats["ungrouped"],
        "group_intersections": map_stats["group_intersections"],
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
            if map_stats["occurrences"]
            == len(indexes["occurrences"])
            else "FAIL"
        ),
    }


# =============================================================================
# INDEPENDENT DONOR REGISTRY — 30 SOURCES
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


# =============================================================================
# ENVIRONMENT OVERRIDES
# =============================================================================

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


SOURCES = []

for (_name, _default_url, _is_hvk), _env_name in zip(
    _DEFAULT_SOURCES,
    _ENV_NAMES,
):

    SOURCES.append((
        _name,
        os.environ.get(
            _env_name,
            _default_url,
        ).strip(),
        _is_hvk,
    ))


# =============================================================================
# RUNTIME CONFIGURATION
# =============================================================================

FETCH_TIMEOUT = max(
    3,
    int(os.environ.get("SKALA_FETCH_TIMEOUT", "35")),
)

FETCH_ATTEMPTS = max(
    1,
    int(os.environ.get("SKALA_FETCH_ATTEMPTS", "3")),
)

MAX_SOURCE_WORKERS = max(
    1,
    int(os.environ.get("SKALA_MAX_SOURCE_WORKERS", "10")),
)

MAX_SOURCE_BYTES = max(
    1024 * 1024,
    int(
        os.environ.get(
            "SKALA_MAX_SOURCE_BYTES",
            str(40 * 1024 * 1024),
        )
    ),
)

LOG_DIR = os.environ.get(
    "SKALA_LOG_DIR",
    "logs",
)


# =============================================================================
# DOWNLOAD AND DECODING
# =============================================================================

def _decode_payload(payload: bytes) -> str:
    """Decode common playlist encodings without losing readable Cyrillic."""

    if payload.startswith((
        b"\xff\xfe",
        b"\xfe\xff",
    )):
        return payload.decode(
            "utf-16",
            errors="replace",
        )

    for encoding in (
        "utf-8-sig",
        "cp1251",
        "utf-16",
    ):

        try:
            return payload.decode(encoding)

        except UnicodeDecodeError:
            continue

    return payload.decode(
        "utf-8",
        errors="replace",
    )


def _parse_m3u(
    text: str,
    source_name: str,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """
    Extract EXTINF + following stream URL pairs.

    URLs before the first EXTINF are ignored.
    Intervening directives are preserved by not treating them as URLs.
    """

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
                if "," in extinf
                else ""
            )

            entries.append({
                "extinf": extinf,
                "name": display or _attr(
                    extinf,
                    "tvg-name",
                ),
                "url": stream_url,
                "source": source_name,
                "source_line": extinf_line,
            })

            i = j + 1

        else:

            without_url += 1

            i = max(
                i + 1,
                j,
            )

    return entries, {
        "lines": len(lines),
        "extinf_records": extinf_count,
        "paired_records": len(entries),
        "extinf_without_url": without_url,
        "directives": directive_count,
    }


# =============================================================================
# SINGLE SOURCE FETCH
# =============================================================================

def _fetch_one(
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

        result["error"] = (
            "Пустой URL: проверьте переменную окружения источника."
        )

        return [], result

    request_url = _normalize_request_url(url)

    last_error = ""

    for attempt in range(
        1,
        FETCH_ATTEMPTS + 1,
    ):

        result["attempts"] = attempt

        try:

            request = urllib.request.Request(
                request_url,
                headers={
                    "User-Agent": (
                        "Phoenix-Hub-SKALA-Lobachevsky/2.0 "
                        "(read-only playlist metadata scanner)"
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

                status = getattr(
                    response,
                    "status",
                    200,
                )

                payload = response.read(
                    MAX_SOURCE_BYTES + 1
                )

            if len(payload) > MAX_SOURCE_BYTES:

                raise ValueError(
                    "Источник превышает лимит "
                    + str(MAX_SOURCE_BYTES)
                    + " байт; загрузка остановлена."
                )

            result["http_status"] = status

            result["bytes"] = len(payload)

            content = _decode_payload(payload)

            entries, stats = _parse_m3u(
                content,
                name,
            )

            result.update(stats)

            result["status"] = (
                "OK"
                if entries
                else "EMPTY_OR_NO_EXTINF_PAIRS"
            )

            return entries, result

        except urllib.error.HTTPError as exc:

            last_error = (
                f"HTTP {exc.code}: {exc.reason}"
            )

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

            time.sleep(
                min(
                    2 ** (attempt - 1),
                    5,
                )
            )

    return [], result


# =============================================================================
# COLLECT ALL DONORS
# =============================================================================

def collect_all_sources(
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """
    Fetch configured donors independently.

    Results are sorted into registry order after parallel completion.
    """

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
            pool.submit(
                _fetch_one,
                source,
            ): source
            for source in SOURCES
        }

        for future in concurrent.futures.as_completed(
            future_map
        ):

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

    order = {
        item[0]: index
        for index, item in enumerate(SOURCES)
    }

    results.sort(
        key=lambda item: order.get(
            item["name"],
            10**9,
        )
    )

    print(
        "[SKALA] Acquisition complete: "
        + str(len(all_entries))
        + " paired records.",
        flush=True,
    )

    return all_entries, results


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
            "Standalone read-only Phoenix Hub SKALA / "
            "Lobachevsky two-journal donor cartographer."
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
        help="Количество параллельных загрузок доноров.",
    )

    parser.add_argument(
        "--timeout",
        type=int,
        default=FETCH_TIMEOUT,
        help="Таймаут одного HTTP-запроса в секундах.",
    )

    parser.add_argument(
        "--attempts",
        type=int,
        default=FETCH_ATTEMPTS,
        help="Количество попыток загрузки каждого источника.",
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

    print(
        'PHOENIX HUB "BARYSHNIKOV"'
    )

    print(
        "SKALA / LOBACHEVSKY"
    )

    print(
        f"Version: {VERSION} | "
        f"Version code: {VERSION_CODE}"
    )

    print(
        f"Build: {BUILD_ID} | "
        f"Run: {run_id}"
    )

    print(
        f"Independent sources: {len(SOURCES)}"
    )

    print(
        f"Workers: {MAX_SOURCE_WORKERS} | "
        f"Timeout: {FETCH_TIMEOUT}s | "
        f"Attempts: {FETCH_ATTEMPTS}"
    )

    print(
        "Output: SKALA_MAP.txt + SKALA_TECHNICAL.txt"
    )

    print(
        "Mode: READ-ONLY"
    )

    print(
        "No collector import."
    )

    print(
        "No playlist modifications."
    )

    print("=" * 76)

    # -------------------------------------------------------------------------
    # 1. Acquire donor pool once.
    # -------------------------------------------------------------------------

    entries, source_results = collect_all_sources()

    source_counts = {
        result["name"]: result["paired_records"]
        for result in source_results
    }

    # -------------------------------------------------------------------------
    # 2. Generate both reports from the same donor pool.
    # -------------------------------------------------------------------------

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

    # -------------------------------------------------------------------------
    # 3. Final console summary.
    # -------------------------------------------------------------------------

    print("-" * 76)

    print(
        "Sources OK: "
        + str(summary["sources_ok"])
        + "/"
        + str(len(SOURCES))
    )

    print(
        "Sources FAILED: "
        + str(summary["sources_failed"])
    )

    print(
        "Sources EMPTY: "
        + str(summary["sources_empty"])
    )

    print(
        "Channel occurrences: "
        + str(summary["records"])
    )

    print(
        "Original groups: "
        + str(summary["groups"])
    )

    print(
        "Candidate identities: "
        + str(summary["identities"])
    )

    print(
        "Cross-group intersections: "
        + str(summary["group_intersections"])
    )

    print(
        "Cross-source intersections: "
        + str(summary["source_intersections"])
    )

    print(
        "Alias candidates: "
        + str(summary["alias_candidates"])
    )

    print(
        "Exact duplicate URLs: "
        + str(summary["duplicate_urls"])
    )

    print(
        "Technical warnings: "
        + str(summary["warnings"])
    )

    print(
        "Integrity: "
        + str(summary["integrity"])
    )

    print("-" * 76)

    print(
        "MAP: "
        + summary["map_path"]
    )

    print(
        "TECHNICAL: "
        + summary["technical_path"]
    )

    print(
        "Elapsed: "
        + str(summary["elapsed_seconds"])
        + " seconds"
    )

    print("-" * 76)

    print(
        "Сканирование завершено."
    )

    print(
        "Оригинальные плейлисты не изменялись."
    )

    print(
        "Оба журнала сформированы из одного набора данных."
    )

    print("=" * 76)

    # Acquisition failure does not invalidate successfully generated reports.
    return (
        0
        if summary["integrity"] == "PASS"
        else 2
    )


if __name__ == "__main__":
    raise SystemExit(main())
