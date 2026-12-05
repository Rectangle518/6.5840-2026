#!/usr/bin/env bash
set -u

# 默认跑 3 轮，可用第一个参数指定轮数。
runs=${1-3}
if (( $# > 1 )) || [[ ! $runs =~ ^[1-9][0-9]*$ ]]; then
    printf '用法 %s [运行轮数]，轮数必须是正整数。\n' "$0" >&2
    exit 2
fi

CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" || exit 1

log_dir=$(mktemp -d "$PWD/kvsrv1/lab2-test-logs.XXXXXX") || exit 1
printf '日志目录 %s\n' "$log_dir"

# 让 Go 实际重跑测试，同时保留调用方传入的 RUN 参数。
test_args="${RUN:+$RUN }-count=1"
exit_status=0
for ((run = 1; run <= runs; run++)); do
    for target in kvsrv1 lock1; do
        log_file="$log_dir/run-$run-$target.log"
        make_status=0

        make "$target" RUN="$test_args" >"$log_file" 2>&1 || make_status=$?

        printf '第 %d/%s 轮 %s（退出码 %d） ' "$run" "$runs" "$target" "$make_status"
        tail -n 1 "$log_file"

        if ((make_status != 0)); then
            exit_status=1
        fi
    done
done

exit "$exit_status"
