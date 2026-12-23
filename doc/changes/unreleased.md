# Unreleased

## Summary

## Bugfixes

* Fixed `ExaFormatter.safe_float()` (placeholder `!f`) rejecting floats whose string representation has an exponent but no decimal point, such as `1e-07` and `1e+16`
