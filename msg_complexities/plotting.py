import matplotlib.pyplot as plt
from complexities import compute_complexity
from typing import Dict, List, Tuple, Literal, Any

# Configuration for which protocols to plot and their styling
# Each entry maps a protocol name to:
#   - index: position in compute_complexity return tuple (0-indexed)
#   - label: display name for the legend
#   - linestyle: matplotlib linestyle
#   - linewidth: line width for the plot
PROTOCOL_CONFIG: Dict[str, Dict[str, Any]] = {
    # OptiBRB - Our work
    'streamlined_brb': {
        'index': 1,
        'label': 'Streamlined',
        'linestyle': '--',
        'linewidth': 3.5
    },
    'optimistic_streamlined_brb': {
        'index': 2,
        'label': 'OptiBRB (Our Work)',
        'linestyle': '--',
        'linewidth': 3.5
    },
    'optibrb_with_recovery': {
        'index': 6,
        'label': 'OptiBRB With Recovery (Our Work)',
        'linestyle': 'dotted',
        'linewidth': 3.5
    },

    # Bracha
    'mbd_11': {
        'index': 0,
        'label': 'Bonomi et al., MBD.11',
        'linestyle': '-',
        'linewidth': 3.5
    },
    'bracha': {
        'index': 3,
        'label': '1987 Bracha',
        'linestyle': ':',
        'linewidth': 3.5
    },
     'optimistic_mbd_11': {
        'index': 5,
        'label': 'Bonomi et al., Optimistic MBD.11',
        'linestyle': '-.',
        'linewidth': 3.5
    },

    # Optimistic, signature-free reliable broadcast, shrestha et al.
    'shrestha_et_al': {
        'index': 4,
        'label': 'Shrestha et al., 2025',
        'linestyle': '-',
        'linewidth': 3.5
    }
}

PROTOCOLS_TO_PLOT = [
    'optimistic_streamlined_brb',
    'optibrb_with_recovery',
    'mbd_11',
    'bracha'
]

def generate_plots(plot_type: Literal['varying_n', 'varying_f'], 
                   fixed_n: int = 150,
                   fixed_f: int = 1,
                   start_n: int = None,
                   end_n: int = 150,
                   start_f: int = 1,
                   end_f: int = 49,
                   show_crossover: bool = True):
    """
    Generate plots for message complexity analysis.
    
    Args:
        plot_type: Either 'varying_n' or 'varying_f' to determine what to vary
        fixed_n: Fixed value of n when varying f
        fixed_f: Fixed value of f when varying n
        start_n: Starting value of n (defaults to 3*f+1 if None)
        end_n: Ending value of n
        start_f: Starting value of f
        end_f: Ending value of f
        show_crossover: Whether to show crossover point when varying n
    """
    if plot_type == 'varying_f':
        _plot_varying_f(fixed_n, start_f, end_f)
    elif plot_type == 'varying_n':
        if start_n is None:
            start_n = 3 * fixed_f + 1
        _plot_varying_n(fixed_f, start_n, end_n, show_crossover)
    else:
        raise ValueError(f"plot_type must be 'varying_n' or 'varying_f', got '{plot_type}'")


def _plot_varying_f(fixed_n: int, start_f: int, end_f: int):
    """Internal function to plot when varying f."""
    f_values = []
    protocol_values = {key: [] for key in PROTOCOLS_TO_PLOT}
    
    header_parts = ['f']
    for key in PROTOCOLS_TO_PLOT:
        header_parts.append(PROTOCOL_CONFIG[key]['label'])
    header = ' | '.join(f"{part:<15}" for part in header_parts)
    print(header)
    print("-" * len(header))
    
    for f in range(start_f, end_f + 1):
        complexity_results = compute_complexity(fixed_n, f)
        f_values.append(f)
        
        for key in PROTOCOLS_TO_PLOT:
            idx = PROTOCOL_CONFIG[key]['index']
            protocol_values[key].append(complexity_results[idx])
        
        if f % 10 == 0 or f == start_f or f == end_f:
            row_parts = [str(f)]
            for key in PROTOCOLS_TO_PLOT:
                idx = PROTOCOL_CONFIG[key]['index']
                row_parts.append(str(complexity_results[idx]))
            row = ' | '.join(f"{part:<15}" for part in row_parts)
            print(row)
    
    plt.figure(figsize=(10, 6))
    for key in PROTOCOLS_TO_PLOT:
        config = PROTOCOL_CONFIG[key]
        plt.plot(f_values, protocol_values[key], 
                label=config['label'],
                linestyle=config['linestyle'],
                linewidth=config['linewidth'])
    
    plt.title(f'Message Complexity vs Fault Tolerance f (N={fixed_n})', fontsize=18, fontweight='bold')
    plt.xlabel('Fault Tolerance (f)', fontsize=18, fontweight='bold')
    plt.ylabel('Message Complexity', fontsize=18, fontweight='bold')
    plt.ylim(top=12000)
    plt.legend(fontsize=50, prop={'weight': 'bold'})
    plt.tick_params(labelsize=22)
    plt.grid(True, alpha=0.3)
    plt.tight_layout()
    plt.show()


def _plot_varying_n(fixed_f: int, start_n: int, end_n: int, show_crossover: bool):
    """Internal function to plot when varying n."""
    target_n_values = [31, 60, 90, 120, 150]
    n_values = [n for n in target_n_values if start_n <= n <= end_n]
    protocol_values = {key: [] for key in PROTOCOLS_TO_PLOT}
    crossover_n = None
    
    header_parts = ['N, f']
    for key in PROTOCOLS_TO_PLOT:
        header_parts.append(PROTOCOL_CONFIG[key]['label'])
    header = ' | '.join(f"{part:<15}" for part in header_parts)
    print(header)
    print("-" * len(header))
    
    for n in n_values:
        complexity_results = compute_complexity(n, fixed_f)
        
        for key in PROTOCOLS_TO_PLOT:
            idx = PROTOCOL_CONFIG[key]['index']
            protocol_values[key].append(complexity_results[idx])
        
        if show_crossover and crossover_n is None:
            if 'streamlined_brb' in PROTOCOLS_TO_PLOT and 'optimized_bracha' in PROTOCOLS_TO_PLOT:
                streamlined_idx = PROTOCOL_CONFIG['streamlined_brb']['index']
                optimized_idx = PROTOCOL_CONFIG['optimized_bracha']['index']
                if complexity_results[streamlined_idx] < complexity_results[optimized_idx]:
                    crossover_n = n
        
        row_label = f"N={n}, f={fixed_f}"
        row_parts = [row_label]
        for key in PROTOCOLS_TO_PLOT:
            idx = PROTOCOL_CONFIG[key]['index']
            row_parts.append(str(complexity_results[idx]))
        row = ' | '.join(f"{part:<15}" for part in row_parts)
        print(row)
    
    plt.figure(figsize=(12, 8))
    for key in PROTOCOLS_TO_PLOT:
        config = PROTOCOL_CONFIG[key]
        plt.plot(n_values, protocol_values[key],
                label=config['label'],
                linestyle=config['linestyle'],
                linewidth=config['linewidth'])
    
    if show_crossover and crossover_n is not None:
        plt.axvline(x=crossover_n, color='red', linestyle=':', 
                   linewidth=3.5,
                   label=f'Streamlined < Bonomi et al. MBD.11 (N={crossover_n})')
    
    plt.xlabel('Number of Nodes (N)', fontsize=22, fontweight='bold')
    plt.ylabel('Message Complexity', fontsize=22, fontweight='bold')
    plt.ylim(top=32000)
    legend = plt.legend(prop={'weight': 'bold'})
    for text in legend.get_texts():
        text.set_fontsize(18)
    plt.xticks(n_values)
    plt.tick_params(labelsize=22)
    plt.grid(True)
    plt.tight_layout()
    plt.savefig('plots/message_complexity_vs_n.svg', format='svg')
    plt.close()
