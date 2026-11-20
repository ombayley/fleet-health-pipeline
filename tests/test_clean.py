"""
test_clean.py
Author: O. Bayley
Description: pytest for the silver (clean) step using a local SparkSession
and a small hand-built DataFrame.

TODO:
  - impossible values get flagged
  - duplicate rows are removed
  - gap detection fires on a synthetic 30-min hole
"""
