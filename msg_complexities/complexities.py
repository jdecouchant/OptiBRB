import math

def compute_complexity(n: int, f: int):
    Q = math.ceil((n + f + 1) / 2)
    
    # Bonomi et al., MBD.11
    mbd_11 = (Q + f) + (Q + f) * (3 * f + 1) + (3 * f + 1) * n
    
    # Our work
    streamlined_brb = (Q + f) + (Q + f) * (2 * f + 1) + (2 * f + 1) * (3 * f + 1) + (3 * f + 1) * n
    
    # Our work
    optimistic_streamlined_brb = n + (Q) * (f + 1) + (f + 1) * (2 * f + 1) + (2 * f + 1) * n

    # Our work
    optibrb_recovery = n + (n * n) + ((Q + f) * (2 * f + 1)) + ((2 * f + 1) * (3 * f + 1)) + ((3 * f + 1) * n)
    
    # 1987 Bracha
    bracha = n + (n * n) + (n * n)
    
    # Shrestha et al., 2025
    propose = n
    echoes = n * n
    votes = n * n
    readies = n * n
    shrestha_et_al = propose + echoes + votes + readies

    # Optimistic Bonomi et al., MBD.11
    optimistic_mbd11 = n + Q * (2 * f + 1) + (2 * f + 1) * n

    return mbd_11, streamlined_brb, optimistic_streamlined_brb, bracha, shrestha_et_al, optimistic_mbd11, optibrb_recovery