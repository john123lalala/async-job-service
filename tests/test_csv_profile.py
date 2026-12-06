"""第 1 步的测试。全部通过就算完成。"""
import json
import math
import unittest

from jobs.csv_profile import profile_csv


class TestStatistics(unittest.TestCase):
    def test_counts_and_basic_stats(self):
        r = profile_csv("batch,latency\na,10\nb,20\nc,30\n")
        self.assertEqual(r["row_count"], 3)
        self.assertEqual(r["column_count"], 2)
        lat = r["columns"]["latency"]
        self.assertEqual(lat["numeric_count"], 3)
        self.assertEqual(lat["missing_count"], 0)
        self.assertEqual(lat["nonnumeric_count"], 0)
        self.assertEqual(lat["min"], 10.0)
        self.assertEqual(lat["max"], 30.0)
        self.assertAlmostEqual(lat["mean"], 20.0)
        # 总体标准差（除以 n），不是样本标准差（除以 n-1）
        self.assertAlmostEqual(lat["population_stddev"], math.sqrt(200 / 3))

    def test_text_column_has_no_numeric_stats(self):
        r = profile_csv("batch,latency\na,10\nb,20\n")
        b = r["columns"]["batch"]
        self.assertEqual(b["numeric_count"], 0)
        self.assertEqual(b["nonnumeric_count"], 2)
        for key in ("min", "max", "mean", "population_stddev"):
            self.assertIsNone(b[key])

    def test_blank_and_whitespace_cells_are_missing(self):
        r = profile_csv("a,b\n1, \n,2\n3,4\n")
        self.assertEqual(r["columns"]["a"]["missing_count"], 1)
        self.assertEqual(r["columns"]["a"]["numeric_count"], 2)
        self.assertEqual(r["columns"]["b"]["missing_count"], 1)
        self.assertAlmostEqual(r["columns"]["b"]["mean"], 3.0)

    def test_nan_and_infinity_count_as_nonnumeric(self):
        r = profile_csv("x\n1\nNaN\ninf\n-Infinity\n2\n")
        x = r["columns"]["x"]
        self.assertEqual(x["numeric_count"], 2)
        self.assertEqual(x["nonnumeric_count"], 3)
        self.assertAlmostEqual(x["mean"], 1.5)

    def test_negative_and_scientific_notation(self):
        x = profile_csv("x\n-1.5\n2e3\n")["columns"]["x"]
        self.assertEqual(x["min"], -1.5)
        self.assertEqual(x["max"], 2000.0)

    def test_quoted_fields_may_contain_commas(self):
        r = profile_csv('name,score\n"Zhang, Xin",90\n"Li, Wei",80\n')
        self.assertEqual(r["row_count"], 2)
        self.assertEqual(r["columns"]["name"]["nonnumeric_count"], 2)
        self.assertAlmostEqual(r["columns"]["score"]["mean"], 85.0)

    def test_header_only_table(self):
        r = profile_csv("a,b\n")
        self.assertEqual(r["row_count"], 0)
        self.assertIsNone(r["columns"]["a"]["mean"])

    def test_result_is_strict_json(self):
        r = profile_csv("x,y\n1,NaN\ninf,2\n,abc\n")
        json.dumps(r, allow_nan=False)  # 结果里出现 NaN/Infinity 会报错


class TestValidation(unittest.TestCase):
    def test_empty_input(self):
        with self.assertRaises(ValueError):
            profile_csv("")

    def test_blank_header_name(self):
        with self.assertRaises(ValueError):
            profile_csv("a,,c\n1,2,3\n")

    def test_duplicate_headers(self):
        with self.assertRaises(ValueError):
            profile_csv("a,a\n1,2\n")

    def test_ragged_row_reports_csv_line_number(self):
        # 表头是第 1 行，"3" 这一行是第 3 行
        with self.assertRaisesRegex(ValueError, r"\b3\b"):
            profile_csv("a,b\n1,2\n3\n")

    def test_too_many_rows(self):
        with self.assertRaises(ValueError):
            profile_csv("x\n1\n2\n3\n", max_rows=2)

    def test_exactly_max_rows_is_allowed(self):
        self.assertEqual(profile_csv("x\n1\n2\n3\n", max_rows=3)["row_count"], 3)

    def test_too_many_columns(self):
        with self.assertRaises(ValueError):
            profile_csv("a,b,c,d,e\n1,2,3,4,5\n", max_columns=4)


if __name__ == "__main__":
    unittest.main()
