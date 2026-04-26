import matplotlib.pyplot as plt
from complexities import compute_complexity

protocols = {
    'mbd_11':           {'index': 0, 'label': 'Bonomi et al., MBD.11',        'linestyle': '-',              'linewidth': 3.5},
    'optibrb':          {'index': 2, 'label': 'OptiBRB (Our Work)',            'linestyle': '--',             'linewidth': 3.5},
    'optibrb_recovery': {'index': 6, 'label': 'OptiBRB Recovery (Our Work)',   'linestyle': (0, (5, 1, 1, 1)), 'linewidth': 3.5},
    'bracha':           {'index': 3, 'label': '1987 Bracha (baseline)',        'linestyle': ':',              'linewidth': 3.5},
    'shrestha_et_al':   {'index': 4, 'label': 'Shrestha et al., 2025',        'linestyle': '-.',             'linewidth': 3.5},
}

f_values = list(range(1, 26))
ratios = {key: [] for key in protocols}

for f in f_values:
    n = 4 * f + 1
    results = compute_complexity(n, f)
    bracha = results[protocols['bracha']['index']]
    for key, cfg in protocols.items():
        ratios[key].append(results[cfg['index']] / bracha)

plt.figure(figsize=(10, 6))
for key, cfg in protocols.items():
    plt.plot(f_values, ratios[key],
             label=cfg['label'],
             linestyle=cfg['linestyle'],
             linewidth=cfg['linewidth'])

plt.title('Relative Message Complexity vs Fault Tolerance f (N=4f+1)', fontsize=18, fontweight='bold')
plt.xlabel('Fault Tolerance (f)', fontsize=18, fontweight='bold')
plt.ylabel('Message Complexity Relative to 1987 Bracha', fontsize=18, fontweight='bold')
plt.xticks(f_values)
plt.tick_params(labelsize=14)
plt.grid(True, alpha=0.3)
legend = plt.legend(prop={'weight': 'bold'})
for text in legend.get_texts():
    text.set_fontsize(14)
plt.tight_layout()
plt.savefig('plots/relative_improvement.svg', format='svg')
plt.show()
