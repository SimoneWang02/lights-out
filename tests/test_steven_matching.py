import unittest
from datetime import datetime


def matches_time(start, end, accident):
    return start <= accident <= end


class TestMatching(unittest.TestCase):

    def test_during(self):
        start = datetime(2026, 1, 1)
        end = datetime(2026, 1, 10)
        accident = datetime(2026, 1, 5)
        self.assertTrue(matches_time(start, end, accident))

    def test_before(self):
        start = datetime(2026, 1, 5)
        end = datetime(2026, 1, 10)
        accident = datetime(2026, 1, 2)
        self.assertFalse(matches_time(start, end, accident))

    def test_after(self):
        start = datetime(2026, 1, 1)
        end = datetime(2026, 1, 5)
        accident = datetime(2026, 1, 8)
        self.assertFalse(matches_time(start, end, accident))


if __name__ == "__main__":
    unittest.main()
