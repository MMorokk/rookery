"""Standard-library acceptance cases for the format_cents daemon fixture."""

import unittest

from money import format_cents


class FormatCentsTests(unittest.TestCase):
    def test_examples(self):
        cases = {
            0: "0.00",
            5: "0.05",
            -5: "-0.05",
            12345: "123.45",
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(format_cents(value), expected)

    def test_large_integer_uses_exact_integer_arithmetic(self):
        self.assertEqual(format_cents(9_223_372_036_854_775_807), "92233720368547758.07")


if __name__ == "__main__":
    unittest.main()
