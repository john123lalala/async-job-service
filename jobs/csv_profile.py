"""第 1 步：CSV 列统计。

只用 Python 标准库。写完后在项目根目录运行：
    python3 -m unittest discover -s tests -v
"""
from __future__ import annotations


import csv
import io
import math
import statistics


def profile_csv(text: str, *, max_rows: int = 100_000, max_columns: int = 200) -> dict:
    reader = csv.reader(io.StringIO(text), strict=True)
    headers = next(reader, [])
    if not headers or len(headers) > max_columns or any(not h.strip() for h in headers):
        raise ValueError(f"CSV 需要 1–{max_columns} 个非空列名")
    if len(set(headers)) != len(headers):
        raise ValueError("CSV 列名不能重复")

    values = {h: [] for h in headers}
    missing = dict.fromkeys(headers, 0)
    nonnumeric = dict.fromkeys(headers, 0)
    rows = 0
    for row in reader:
        if len(row) != len(headers):
            raise ValueError(f"CSV 第 {rows + 2} 行有 {len(row)} 个字段，应为 {len(headers)} 个")
        rows += 1
        if rows > max_rows:
            raise ValueError(f"CSV 数据行超过 {max_rows} 行")
        for name, cell in zip(headers, row):
            if not cell.strip():
                missing[name] += 1
                continue
            try:
                number = float(cell)
            except ValueError:
                nonnumeric[name] += 1
                continue
            if math.isfinite(number):
                values[name].append(number)
            else:
                nonnumeric[name] += 1

    columns = {}
    for name, numbers in values.items():
        columns[name] = {
            "numeric_count": len(numbers),
            "missing_count": missing[name],
            "nonnumeric_count": nonnumeric[name],
            "min": min(numbers) if numbers else None,
            "max": max(numbers) if numbers else None,
            "mean": statistics.fmean(numbers) if numbers else None,
            "population_stddev": statistics.pstdev(numbers) if numbers else None,
        }
    return {"row_count": rows, "column_count": len(headers), "columns": columns}
