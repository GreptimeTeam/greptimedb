#!/usr/bin/env bash
# Temporary diagnostics for the Linux solver experiment in #11502.
cgroup=/sys/fs/cgroup$(awk -F: '$1 == "0" {print $3}' /proc/self/cgroup)
sample_memory() {
    date -u '+%FT%TZ'
    grep -E '^(MemAvailable|SwapFree):' /proc/meminfo
    grep '^oom_kill ' /proc/vmstat
    if [[ -r "$cgroup/memory.events" ]]; then
        grep -E '^(oom|oom_kill) ' "$cgroup/memory.events" | sed 's/^/cgroup /'
    fi
    # Print only crate names, never the full compiler invocation.
    ps -eo pid,rss,comm,args --sort=-rss | awk '
        $3 == "rustc" || $3 == "clippy-driver" {
            crate = "unknown"
            for (i = 4; i < NF; i++) if ($i == "--crate-name") crate = $(i+1)
            print "pid=" $1, "rss_kib=" $2, $3, crate, ($0 ~ / --test( |$)/ ? "test" : "lib")
            if (++count == 5) exit
        }'
}

while true; do
    sample_memory
    sleep 10 >/dev/null 2>&1
done &
monitor=$!
trap 'kill "$monitor" 2>/dev/null || true; sample_memory' EXIT
"$@"
