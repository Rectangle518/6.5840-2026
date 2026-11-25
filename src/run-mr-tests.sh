#!/usr/bin/env bash
set -u

# 在仓库根目录或 src/ 下运行。默认跑 3 次，可用第一个参数指定次数。
runs=${1:-3}
if [[ ! $runs =~ ^[1-9][0-9]*$ ]]; then
    printf '运行次数必须是正整数。\n' >&2
    exit 2
fi

if [[ -f src/Makefile && -f src/mr/mr_test.go ]]; then
    cd src || exit 1
fi

if [[ ! -f Makefile || ! -f mr/mr_test.go ]]; then
    printf '请在仓库根目录或 src/ 下运行此脚本。\n' >&2
    exit 2
fi

log_dir=$(mktemp -d "$PWD/mr/mr-test-logs.XXXXXX") || exit 1
printf '日志目录 %s\n' "$log_dir"

exit_status=0
for ((run = 1; run <= runs; run++)); do
    log_file="$log_dir/run-$run.log"
    make_status=0

    make mr >"$log_file" 2>&1 || make_status=$?

    printf '第 %d 轮（退出码 %d） ' "$run" "$make_status"
    tail -n 1 "$log_file"

    if ((make_status != 0)); then
        exit_status=1
    fi
done

exit "$exit_status"