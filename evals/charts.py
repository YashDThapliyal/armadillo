"""Charts for the eval harness, written as plain SVG with the standard library only.

No plotting dependency is present in the project, and the brief asks to prefer one that is, so these
are hand-built SVG files. An SVG is text, renders in any browser, and needs no display, so the
charts render headless by construction. Each series carries a spread (the standard deviation across
seeds) drawn as an error bar, because Part 10 asks for the spread, never a single run.
"""

from __future__ import annotations

import html
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from statistics import mean, pstdev

WIDTH = 720
HEIGHT = 420
MARGIN_LEFT = 70
MARGIN_RIGHT = 180
MARGIN_TOP = 50
MARGIN_BOTTOM = 60
PALETTE = ("#2563eb", "#dc2626", "#059669", "#d97706", "#7c3aed", "#0891b2")


@dataclass(frozen=True)
class Point:
    """One x position with the mean and spread of the y values measured there."""

    x: float
    values: tuple[float, ...]

    @property
    def mean(self) -> float:
        return mean(self.values) if self.values else 0.0

    @property
    def spread(self) -> float:
        return pstdev(self.values) if len(self.values) > 1 else 0.0


@dataclass(frozen=True)
class Series:
    name: str
    points: tuple[Point, ...]


def _bounds(series: Sequence[Series]) -> tuple[float, float, float, float]:
    xs = [point.x for line in series for point in line.points]
    highs = [point.mean + point.spread for line in series for point in line.points]
    lows = [point.mean - point.spread for line in series for point in line.points]
    x_min, x_max = (min(xs), max(xs)) if xs else (0.0, 1.0)
    y_max = max([*highs, 0.0]) if highs else 1.0
    y_min = min([*lows, 0.0]) if lows else 0.0
    if x_min == x_max:
        x_max = x_min + 1.0
    if y_min == y_max:
        y_max = y_min + 1.0
    return x_min, x_max, y_min, y_max


class _Mapper:
    """Maps data coordinates onto the SVG canvas, flipping y so larger is higher."""

    def __init__(self, bounds: tuple[float, float, float, float]) -> None:
        self.x_min, self.x_max, self.y_min, self.y_max = bounds

    def x(self, value: float) -> float:
        span = self.x_max - self.x_min
        return MARGIN_LEFT + (value - self.x_min) / span * (WIDTH - MARGIN_LEFT - MARGIN_RIGHT)

    def y(self, value: float) -> float:
        span = self.y_max - self.y_min
        return (
            HEIGHT
            - MARGIN_BOTTOM
            - (value - self.y_min) / span * (HEIGHT - MARGIN_TOP - MARGIN_BOTTOM)
        )


def _axes(mapper: _Mapper, x_label: str, y_label: str) -> list[str]:
    left, right = MARGIN_LEFT, WIDTH - MARGIN_RIGHT
    top, bottom = MARGIN_TOP, HEIGHT - MARGIN_BOTTOM
    parts = [
        f'<line x1="{left}" y1="{bottom}" x2="{right}" y2="{bottom}" stroke="#94a3b8"/>',
        f'<line x1="{left}" y1="{top}" x2="{left}" y2="{bottom}" stroke="#94a3b8"/>',
    ]
    for fraction in (0.0, 0.25, 0.5, 0.75, 1.0):
        value = mapper.y_min + fraction * (mapper.y_max - mapper.y_min)
        y = mapper.y(value)
        parts.append(f'<line x1="{left}" y1="{y:.1f}" x2="{right}" y2="{y:.1f}" stroke="#e2e8f0"/>')
        parts.append(
            f'<text x="{left - 8}" y="{y + 4:.1f}" text-anchor="end" font-size="11" '
            f'fill="#475569">{value:.3g}</text>'
        )
    mid_x = (left + right) / 2
    parts.append(
        f'<text x="{mid_x}" y="{HEIGHT - 18}" text-anchor="middle" font-size="12" '
        f'fill="#334155">{html.escape(x_label)}</text>'
    )
    parts.append(
        f'<text x="18" y="{(top + bottom) / 2}" text-anchor="middle" font-size="12" '
        f'fill="#334155" transform="rotate(-90 18 {(top + bottom) / 2})">'
        f"{html.escape(y_label)}</text>"
    )
    return parts


def _series_marks(mapper: _Mapper, series: Series, colour: str) -> list[str]:
    parts: list[str] = []
    coordinates = [(mapper.x(p.x), mapper.y(p.mean)) for p in series.points]
    line = " ".join(f"{x:.1f},{y:.1f}" for x, y in coordinates)
    parts.append(f'<polyline points="{line}" fill="none" stroke="{colour}" stroke-width="2"/>')
    for point, (px, py) in zip(series.points, coordinates, strict=True):
        if point.spread > 0:
            top = mapper.y(point.mean + point.spread)
            bottom = mapper.y(point.mean - point.spread)
            parts.append(
                f'<line x1="{px:.1f}" y1="{top:.1f}" x2="{px:.1f}" y2="{bottom:.1f}" '
                f'stroke="{colour}" stroke-width="1" opacity="0.6"/>'
            )
        parts.append(f'<circle cx="{px:.1f}" cy="{py:.1f}" r="3.5" fill="{colour}"/>')
    return parts


def _x_ticks(mapper: _Mapper, series: Sequence[Series]) -> list[str]:
    xs = sorted({point.x for line in series for point in line.points})
    bottom = HEIGHT - MARGIN_BOTTOM
    return [
        f'<text x="{mapper.x(value):.1f}" y="{bottom + 18}" text-anchor="middle" '
        f'font-size="11" fill="#475569">{value:g}</text>'
        for value in xs
    ]


def _legend(series: Sequence[Series]) -> list[str]:
    parts: list[str] = []
    x = WIDTH - MARGIN_RIGHT + 16
    for index, line in enumerate(series):
        y = MARGIN_TOP + index * 22
        colour = PALETTE[index % len(PALETTE)]
        parts.append(f'<rect x="{x}" y="{y - 10}" width="12" height="12" fill="{colour}"/>')
        parts.append(
            f'<text x="{x + 18}" y="{y}" font-size="12" fill="#334155">'
            f"{html.escape(line.name)}</text>"
        )
    return parts


def line_chart(
    path: Path, *, title: str, x_label: str, y_label: str, series: Sequence[Series]
) -> None:
    """Write a multi-series line chart with mean points and error bars to ``path``."""
    mapper = _Mapper(_bounds(series))
    body = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{HEIGHT}" '
        f'viewBox="0 0 {WIDTH} {HEIGHT}" font-family="system-ui, sans-serif">',
        f'<rect width="{WIDTH}" height="{HEIGHT}" fill="white"/>',
        f'<text x="{WIDTH / 2}" y="26" text-anchor="middle" font-size="16" '
        f'fill="#0f172a">{html.escape(title)}</text>',
        *_axes(mapper, x_label, y_label),
        *_x_ticks(mapper, series),
    ]
    for index, line in enumerate(series):
        body.extend(_series_marks(mapper, line, PALETTE[index % len(PALETTE)]))
    body.extend(_legend(series))
    body.append("</svg>")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(body) + "\n", encoding="utf-8")
