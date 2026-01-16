import math
import matplotlib.pyplot as plt

def plot_varying_f():
    fixed_n = 150
    start_f = 1
    end_f = 49
    
    f_values = []
    col1_values = []
    col2_values = []
    col3_values = []

    print(f"{'f':<5} | {'New bracha':<15} | {'Streamlined':<15} | {'Optimistic':<15}")
    print("-" * 55)

    for f in range(start_f, end_f + 1):
        Q = math.ceil((fixed_n + f + 1) / 2)
        col1 = (Q + f) + (Q + f) * (3 * f + 1) + (3 * f + 1) * fixed_n
        col2 = (Q + f) + (Q + f) * (2 * f + 1) + (2 * f + 1) * (3 * f + 1) + (3 * f + 1) * fixed_n
        col3 = (Q) + (Q) * (f + 1) + (f + 1) * (2 * f + 1) + (2 * f + 1) * fixed_n
        
        f_values.append(f)
        col1_values.append(col1)
        col2_values.append(col2)
        col3_values.append(col3)
        
        if f % 10 == 0 or f == 1 or f == 49:
            print(f"{f:<5} | {col1:<15} | {col2:<15} | {col3:<15}")

    plt.figure(figsize=(10, 6))    
    plt.plot(f_values, col1_values, label='New Bracha', linewidth=2)
    plt.plot(f_values, col2_values, label='Streamlined', linestyle='--', linewidth=2)
    plt.plot(f_values, col3_values, label='Optimistic Streamlined', linestyle='-.', linewidth=2)

    plt.title(f'Message Complexity vs Fault Tolerance f (N={fixed_n})')
    plt.xlabel('Fault Tolerance (f)')
    plt.ylabel('Message Complexity')
    plt.legend()
    plt.grid(True, alpha=0.3)
    
    plt.tight_layout()
    plt.show()

if __name__ == "__main__":
    plot_varying_f()