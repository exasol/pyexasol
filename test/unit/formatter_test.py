import pytest

from pyexasol import ExaFormatter


class TestSafeFloat:
    @pytest.mark.parametrize(
        "value,expected",
        [
            (None, "NULL"),
            (0, "0"),
            (0.1, "0.1"),
            (1.5e-07, "1.5e-07"),
            (1.5e300, "1.5e+300"),
            # str() of these floats has an exponent, but no decimal point
            (1e-05, "1e-05"),
            (-1e-07, "-1e-07"),
            (1e16, "1e+16"),
            (5e-324, "5e-324"),
            # the sign of the exponent is optional
            ("1e5", "1e5"),
            ("1.5E5", "1.5E5"),
        ],
    )
    def test_accepts_float_literals(self, value, expected):
        assert ExaFormatter.safe_float(value) == expected

    @pytest.mark.parametrize(
        "value",
        [
            float("nan"),
            float("inf"),
            float("-inf"),
            "",
            "abc",
            "e5",
            "1e",
            "1e+",
            "1e1.5",
            "1e5e5",
            "1e5 OR 1=1",
        ],
    )
    def test_rejects_other_values(self, value):
        with pytest.raises(ValueError, match="is not a safe float"):
            ExaFormatter.safe_float(value)
