"""Analytic worker fixture for scheduler qualification. Entry ranges are half-open."""


def moments(start, stop):
    """Count entries, signed weight and squared weight for alternating +2 and -1."""
    if type(start) is not int or type(stop) is not int or not 0 <= start < stop:
        raise ValueError("Invalid fixture interval")
    even = (stop + 1) // 2 - (start + 1) // 2
    odd = stop - start - even
    return stop - start, float(2 * even - odd), float(4 * even + odd)
