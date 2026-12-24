# MIT License
#
# Copyright (c) 2026 Abhishek Ulayil
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

"""SAS table and chart results as Spark DataFrames."""

import html
import json
import math

from pyspark.sql import Window, functions as F


def _col(name):
    return F.col("`" + name.replace("`", "``") + "`")


def _key(name, chars):
    value = _col(name)
    return F.rtrim(F.coalesce(value, F.lit(""))) if name in chars else value


def _order(terms):
    return [_col(name).desc_nulls_last() if descending else _col(name).asc_nulls_first()
            for name, descending in terms]


def _prepare(frame, keys, chars, missing):
    if keys:
        frame = frame.withColumns({k: _key(k, chars) for k in keys})
    if not missing:
        for k in keys:
            frame = frame.where(_col(k) != "" if k in chars else _col(k).isNotNull())
    return frame


def _measures(frame, groups, stats):
    if not stats:
        return frame.select(*[_col(n) for n in groups]).distinct()
    expressions = []
    for name, method, result in stats:
        x = _col(name) if name else F.lit(1)
        if method == "NMiss":
            value = F.count(F.when(x.isNull(), 1))
        else:
            value = {"Sum": F.sum, "N": F.count, "Mean": F.avg, "Min": F.min, "Max": F.max,
                     "Std": F.stddev_samp, "Var": F.var_samp}[method](x)
        expressions.append(value.cast("double").alias(result))
    return frame.groupBy(*[_col(n) for n in groups]).agg(*expressions)


def report_print(frame, cfg):
    by, sums = cfg["by"], cfg["sums"]
    obs = cfg.get("obs")
    if by:
        frame = _prepare(frame, by, cfg["chars"], True)
    fields = [_col(name) for name, _ in cfg["fields"]]
    outputs = [_col(name).alias(heading) for name, heading in cfg["fields"]]
    if obs:
        numbering = Window.orderBy(*_order(cfg["order"]))
        fields.insert(0, F.row_number().over(numbering).alias(obs))
        outputs.insert(0, _col(obs))
    result = frame.select(*fields)
    ordering = []
    if sums:
        result = result.withColumn("_BREAK_", F.lit(""))
        for group in ([by, []] if by else [[]]):
            subtotal = frame.groupBy(*[_col(n) for n in group]).agg(*[F.sum(_col(n)).alias(n) for n in sums])
            subtotal = subtotal.withColumn("_BREAK_", F.lit(group[-1] if group else "_RBREAK_"))
            result = result.unionByName(subtotal, allowMissingColumns=True)
        ordering.append(_col("_BREAK_") == "_RBREAK_")
        outputs.append(_col("_BREAK_"))
    ordering.extend(_col(n) for n in by)
    if sums:
        ordering.append(_col("_BREAK_") != "")
    if obs:
        ordering.append(_col(obs))
    if ordering:
        result = result.orderBy(*ordering)
    return result.select(*outputs)


def report_table(frame, cfg):
    by, keys, stats = cfg["by"], cfg["keys"], cfg["stats"]
    frame = _prepare(frame, by, cfg["chars"], True)
    frame = _prepare(frame, keys, cfg["chars"], cfg["missing"])
    result = _measures(frame, by + keys, stats) if cfg["summary"] else frame
    fields = [_col(name).alias(heading) for name, heading in cfg["fields"]]
    ordering = [_col(n) for n in by]
    if cfg["breaks"]:
        result = result.select(*[_col(name) for name, _ in cfg["fields"]]).withColumn("_BREAK_", F.lit(""))
        fields.append(_col("_BREAK_"))
    if cfg["total"]:
        totals = _measures(frame, by, stats).withColumn("_BREAK_", F.lit("_RBREAK_"))
        result = result.unionByName(totals, allowMissingColumns=True)
        ordering.append(_col("_BREAK_") != "")
    ordering.extend(_order(cfg["order"]))
    if ordering:
        result = result.orderBy(*ordering)
    return result.select(*fields)


def report_tabulate(frame, cfg):
    by, keys = cfg["by"], cfg["class"]
    frame = _prepare(frame, by, cfg["chars"], True)
    frame = _prepare(frame, keys, cfg["chars"], cfg["missing"])
    result = _measures(frame, by + keys, cfg["stats"])
    order = [_col(n) for n in by]
    if cfg["aux"]:
        result = result.withColumn("_TYPE_", F.lit("1" * len(keys)))
        if cfg["total"]:
            total = _measures(frame, by, cfg["stats"]).withColumn("_TYPE_", F.lit("0" * len(keys)))
            result = result.unionByName(total, allowMissingColumns=True)
            order.append(_col("_TYPE_").desc())
        result = result.withColumns({"_PAGE_": F.lit(1.), "_TABLE_": F.lit(1.)})
    order.extend(_col(n) for n in keys)
    return result.orderBy(*order) if order else result


def _panels(frame, cfg):
    return _prepare(frame, cfg["panels"], cfg["chars"], False)


def _panel_fields(cfg):
    return [_col(k).alias(f"p{i}") for i, k in enumerate(cfg["panels"])]


def _xml(value):
    # Strip control characters that XML 1.0 forbids, including embedded NULs.
    return html.escape("".join(c for c in str(value) if c >= " " and c not in "\ufffe\uffff"))


def _surface(title, width, height):
    return [f'<svg xmlns="http://www.w3.org/2000/svg" role="img" width="{width}" height="{height}" '
            f'viewBox="0 0 {width} {height}" font-family="sans-serif" fill="#183045" font-size="13">',
            f'<title>{_xml(title)}</title><rect width="100%" height="100%" fill="#ffffff"/>',
            f'<text x="25" y="29" font-size="17" font-weight="bold">{_xml(title)}</text>']


def _chart(frame, cfg, points, render):
    # Only summarized bars or an explicitly bounded set of marks leave Spark.
    # Failing over the limit prevents silent truncation.
    panels = cfg["panels"]
    rows = points.orderBy(*points.columns).limit(4097).collect()
    if len(rows) > 4096:
        raise ValueError("Chart exceeds 4096 marks. Aggregate the input or split the panels.")
    groups = {}
    for row in rows:
        key = tuple(row[:len(panels)])
        x, y = row[-2:]
        if y is None:
            continue
        if not math.isfinite(y) or isinstance(x, float) and not math.isfinite(x):
            raise ValueError("Chart coordinates must be finite")
        groups.setdefault(key, []).append((x, float(y)))
    if len(groups) > 128:
        raise ValueError("Chart exceeds 128 panels")
    charts = []
    for key, marks in groups.items():
        title = cfg.get("stat", cfg["kind"]).title()
        if "y" in cfg:
            title += " " + cfg["y"]
        title += " by " + cfg["x"]
        if panels:
            title += "  ·  " + ", ".join(f"{k}={v}" for k, v in zip(panels, key))
        group = json.dumps(dict(zip(panels, key)), ensure_ascii=False, default=str)
        data = json.dumps(marks, ensure_ascii=False, default=str, allow_nan=False)
        charts.append((group, data, render(title, cfg, marks)))
    return frame.sparkSession.createDataFrame(charts, "panel string, data string, svg string")


def _bar_svg(title, cfg, marks):
    horizontal = cfg["kind"] == "HBAR"
    histogram = cfg["kind"] == "HISTOGRAM"
    width = 760 if horizontal else max(660, 110 + (16 if histogram else 62) * len(marks))
    height = max(230, 96 + 34 * len(marks)) if horizontal else 396
    out = _surface(title, width, height)
    left, top, right, bottom = (155 if horizontal else 72), 62, width - 55, height - 60
    low = min(0, min(y for _, y in marks))
    high = max(0, max(y for _, y in marks))
    span = high - low or 1
    if horizontal:
        def scale(y):
            return left + (y - low) / span * (right - left)
    else:
        def scale(y):
            return bottom - (y - low) / span * (bottom - top)
    baseline = scale(0)
    for tick in range(6):
        v = low + span * tick / 5
        p = scale(v)
        line = (p, top, p, bottom) if horizontal else (left, p, right, p)
        text = (p, bottom+23, "middle") if horizontal else (left-10, p+4, "end")
        out.extend(['<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="#dae4ec"/>' % line,
                    '<text x="%.1f" y="%.1f" text-anchor="%s">%.4g</text>' % (*text, v)])
    step = ((bottom-top) if horizontal else (right-left)) / len(marks)
    for i, (label, y) in enumerate(marks):
        mid = (top if horizontal else left) + (i + .5) * step
        thick = .98 * step if histogram else min(52, .72 * step)
        start, size = min(baseline, scale(y)), abs(scale(y) - baseline)
        if horizontal:
            rect = (start, mid-thick/2, size, thick)
            text = (left-10, mid+4, "end")
        else:
            rect = (mid-thick/2, start, thick, size)
            text = (mid, bottom+24, "middle")
        category = f"{label:.5g}" if isinstance(label, float) else str(label)
        if label is None or not category:
            category = "(blank)"
        if len(category) > (18 if horizontal else 10):
            category = category[:15 if horizontal else 7] + "…"
        color = "#116f80" if y >= 0 else "#bc5738"
        out.append(('<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" fill="%s">' % (*rect, color))
                   + f'<title>{_xml(label)} = {y:.7g}</title></rect>')
        if not histogram or i % math.ceil(len(marks)/9) == 0:
            out.append(('<text x="%.1f" y="%.1f" text-anchor="%s">' % text) + _xml(category) + '</text>')
    return "".join(out) + "</svg>"


def report_bars(frame, cfg):
    rows = _panels(frame, cfg)
    fields = _panel_fields(cfg)
    x = _key(cfg["x"], cfg["chars"])
    if not cfg["missing"]:
        rows = rows.where(x != "" if cfg["x"] in cfg["chars"] else x.isNotNull())
    y = _col(cfg["y"]) if "y" in cfg else F.lit(1)
    aggregate = {"FREQ": F.count, "SUM": F.sum, "MEAN": F.avg}[cfg["stat"]]
    points = rows.groupBy(*fields, x.alias("category")).agg(aggregate(y).alias("value"))
    return _chart(frame, cfg, points, _bar_svg)


def report_histogram(frame, cfg):
    rows = _panels(frame, cfg)
    x = _col(cfg["x"]).cast("double")
    rows = rows.where(x.isNotNull())
    minimum, maximum, n = rows.agg(F.min(x), F.max(x), F.count(x)).first()
    width = cfg.get("width")
    if not width:
        width = (maximum - minimum) / (1 + math.ceil(math.log2(n))) if n and maximum > minimum else 1.
    origin = minimum if n else 0.
    if not math.isfinite(width) or width <= 0 or (n and (maximum-minimum)/width > 4096):
        raise ValueError("Use a finite histogram range and at most 4096 bins")
    # Common left-closed bins start at the minimum. Include the observed
    # maximum in the last bin when using generated boundaries.
    index = F.floor((x - origin) / width)
    if "width" not in cfg and n:
        index = F.least(index, F.lit(math.ceil(math.log2(n))))
    p = _panel_fields(cfg)
    counts = rows.groupBy(*p, index.alias("idx")).agg(F.count("*").alias("n"))
    cols = [f"p{i}" for i in range(len(p))]
    last = math.floor((maximum-origin)/width) if n else 0
    if "width" not in cfg and n:
        last = min(last, math.ceil(math.log2(n)))
    panels = counts.select(*cols).distinct() if cols else None
    panel_count = panels.limit(129).count() if cols else 1
    if panel_count > 128 or panel_count * (last+1) > 4096:
        raise ValueError("Histogram exceeds 128 panels or 4096 marks")
    if cols:
        bins = panels.crossJoin(frame.sparkSession.range(last+1).toDF("idx"))
    else:
        bins = frame.sparkSession.range(last+1).toDF("idx").where(F.lit(n > 0))
    counts = bins.join(counts, cols+["idx"], "left").fillna(0, ["n"])
    value = F.col("n").cast("double")
    if cfg["stat"] != "COUNT":
        value = value / F.sum("n").over(Window.partitionBy(*cols))
        if cfg["stat"] == "PERCENT":
            value = value * 100.
    mid = (F.col("idx") + .5) * width + origin
    return _chart(frame, cfg, counts.select(*cols, mid.alias("mid"), value.alias("value")), _bar_svg)


def _point_svg(title, cfg, marks):
    out = _surface(title, 720, 400)
    lo, hi = marks[0][0], marks[-1][0]
    low, high = min(y for _, y in marks), max(y for _, y in marks)
    if hi == lo:
        radius = .05 * abs(lo) or 1.
        lo, hi = lo-radius, hi+radius
    if high == low:
        radius = .05 * abs(low) or 1.
        low, high = low-radius, high+radius
    positions = []
    for i in range(6):
        x, y = 78 + 118*i, 345 - 56*i
        out.extend([f'<path d="M78 {y}H668" stroke="#dae4ec"/>',
                    f'<text x="68" y="{y+4}" text-anchor="end">{low + i*(high-low)/5:.5g}</text>',
                    f'<text x="{x}" y="370" text-anchor="middle">{lo + i*(hi-lo)/5:.5g}</text>'])
    for x, y in marks:
        px = 78 + 590*(x-lo)/(hi-lo) if hi > lo else 373
        py = 345 - 280*(y-low)/(high-low) if high > low else 205
        positions.append(f"{px:.2f},{py:.2f}")
    if cfg["kind"] == "SERIES":
        if len({x for x, _ in marks}) < len(marks):
            raise ValueError("SERIES requires distinct X coordinates within each panel")
        out.append('<polyline fill="none" stroke="#116f80" stroke-width="2" points="' + " ".join(positions) + '"/>')
    for (x,y), position in zip(marks, positions):
        px, py = position.split(",")
        out.append(f'<circle cx="{px}" cy="{py}" r="3.5" fill="#116f80"><title>{x:.6g}, {y:.6g}</title></circle>')
    return "".join(out) + "</svg>"


def report_points(frame, cfg):
    rows = _panels(frame, cfg)
    x, y = _col(cfg["x"]).cast("double"), _col(cfg["y"]).cast("double")
    points = rows.where(x.isNotNull() & y.isNotNull()).select(*_panel_fields(cfg), x.alias("x"), y.alias("y"))
    return _chart(frame, cfg, points, _point_svg)
