EPSILON_FLOOR = 0.05
NUMBER_OF_COMMITTEES = 100
ALL_METRICS = (
    "echo_expected",
    "echo_actual",
    "q_echo_expected",
    "q_echo_actual",
    "ready_expected",
    "ready_actual",
    "equiv",
    "observed",
    "recovery_rate",
    "avg_echo_latency",
    "avg_q_echo_latency",
    "avg_ready_latency",
    "echo_jitter",
    "q_echo_jitter",
    "ready_jitter",
    "wrong_content"
)

DRIFT_STATE_FILE = "drift_state.pkl"
DRIFT_LEGACY_STATE_FILE = "pht_state.pkl"
DRIFT_REL_ERROR_THRESHOLD = 0.05
DRIFT_COOLDOWN_EPOCHS = 5

LAMBDA_DECAY = 0.9
LAMBDA_IDLE = 0.98

SELECTED_PROCESSES_FILE = "selected_processes_{process_id}.csv"

NUM_CANDIDATES = 100
BETA_PRIOR_0 = 1.0

TOP_CANDIDATE_FRACTION = 0.2
TOP_CANDIDATE_TEMP_FLOOR = 1e-6

COMMITTEE_ROLES = ["s_send_opt", "s_send_rec", "s_echo_opt", "s_echo_rec", "s_q_echo_opt", "s_q_echo_rec"]

LATENCY_TOLERANCE_FACTOR = 0.15
LATENCY_TAU_GENTLE_FACTOR = 1.0
LATENCY_TAU_AGGRESSIVE_FACTOR = 0.2

REPUTATION_EXCLUSION_THRESHOLD = 0.3
REPUTATION_REENTRY_THRESHOLD = 0.4
NUM_PHASE_COMMITTEES = 1000

# Seed offset for the epsilon-exploration coin, so its rng stream is independent
# of the committee-sampling rng (which uses the raw seed).
EXPLORATION_SEED_OFFSET = 104729

