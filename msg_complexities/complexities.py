import math

def compute_complexity(n: int, f: int):
    Q = math.ceil((n + f + 1) / 2)
    optimized_bracha = (Q + f) + (Q + f) * (3 * f + 1) + (3 * f + 1) * n
    streamlined_brb = (Q + f) + (Q + f) * (2 * f + 1) + (2 * f + 1) * (3 * f + 1) + (3 * f + 1) * n
    optimistic_streamlined_brb = n + (Q) * (f + 1) + (f + 1) * (2 * f + 1) + (2 * f + 1) * n

    return optimized_bracha, streamlined_brb, optimistic_streamlined_brb