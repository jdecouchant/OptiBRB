import argparse
from plotting import generate_plots

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Plot Protocol Complexities")
    parser.add_argument("-f", type=int, default=1, help="The fault tolerance value (used when varying N)")
    args = parser.parse_args()
    generate_plots('varying_n', fixed_f=args.f, end_n=150)