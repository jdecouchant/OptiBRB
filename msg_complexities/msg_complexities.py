import math
import matplotlib.pyplot as plt
import argparse

def generate_and_plot(f):
    start_n = 3 * f + 1
    end_n = 150
    
    n_values = []
    col1_values = []
    col2_values = []
    col3_values = []
    crossover_n = None

    print(f"{'N, f':<15} | {'New bracha':<15} | {'Streamlined':<15} | {'Optimistic Streamlined':<15}")
    print("-" * 50)

    for n in range(start_n, end_n + 1):
        Q = math.ceil((n + f + 1) / 2)
        col1 = (Q + f) + (Q + f) * (3 * f + 1) + (3 * f + 1) * n
        col2 = (Q + f) + (Q + f) * (2 * f + 1) + (2 * f + 1) * (3 * f + 1) + (3 * f + 1) * n
        col3 = (Q) + (Q) * (f + 1) + (f + 1) * (2 * f + 1) + (2 * f + 1) * n

        n_values.append(n)
        col1_values.append(col1)
        col2_values.append(col2)
        col3_values.append(col3)
        
        if crossover_n is None and col2 < col1:
            crossover_n = n

        row_label = f"N={n}, f={f}"
        print(f"{row_label:<15} | {col1:<15} | {col2:<15} | {col3:<15}")

    plt.figure(figsize=(10, 6))
    plt.plot(n_values, col1_values, label='New Bracha')
    plt.plot(n_values, col2_values, label='Streamlined', linestyle='--')
    plt.plot(n_values, col3_values, label='Optimistic Streamlined', linestyle='-.')

    if crossover_n is not None:
        plt.axvline(x=crossover_n, color='red', linestyle=':', label=f'Streamlined < New Bracha (N={crossover_n})')

    plt.title(f'Message Complexity vs N (f={f})')
    plt.xlabel('Number of Nodes (N)')
    plt.ylabel('Message Complexity')
    plt.legend()
    plt.grid(True)
    
    plt.show()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Plot Protocol Complexities")
    parser.add_argument("-f", type=int, default=1, help="The fault tolerance value (used when varying N)")
    args = parser.parse_args()
    generate_and_plot(args.f)