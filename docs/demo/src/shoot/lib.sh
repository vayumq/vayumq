# Sourced by the recorded sessions: print a prompt, type the command at human speed, then run it.
# The command that runs is exactly the text typed on screen.
export PATH=/var/tmp/vayu-demo/bin:$PATH VAYU_BOOTSTRAP=localhost:9492 VAYU_CONSOLE_CONFIG=/var/tmp/vayu-demo/console.toml PGPASSWORD=vayu-demo
cd /var/tmp/vayu-demo || exit 1
prompt() { printf '\033[38;5;215m$\033[0m '; }
typed() { local s="$*" i; prompt; sleep 0.4; for ((i = 0; i < ${#s}; i++)); do printf '%s' "${s:i:1}"; sleep 0.03; done; sleep 0.35; printf '\n'; }
run() { typed "$*"; eval "$*"; }
note() { printf '\033[38;5;244m# %s\033[0m\n' "$*"; sleep "${2:-0.6}"; }
