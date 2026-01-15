import math

def generate_table():
    f = 1
    start_n = 4
    end_n = 150
    
    print(f"{'N, f':<15} | {'New bracha':<15} | {'Streamlined':<15} | {'Optimistic Streamlined':<15}")
    print("-" * 50)

    for n in range(start_n, end_n + 1):
        Q = math.ceil((n + f + 1) / 2)
        col1 = (Q + f) + (Q + f) * (3 * f + 1) + (3 * f + 1) * n
        col2 = (Q + f) + (Q + f) * (2 * f + 1) + (2 * f + 1) * (3 * f + 1) + (3 * f + 1) * n
        col3 = (Q) + (Q) * (f + 1) + (f + 1) * (2 * f + 1) + (2 * f + 1) * n
        
        row_label = f"N={n}, f={f}"
        
        print(f"{row_label:<15} | {col1:<15} | {col2:<15} | {col3:<15}")

if __name__ == "__main__":
    generate_table()