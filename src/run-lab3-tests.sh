#!/usr/bin/env bash
set -u

# 默认跑 3 轮。可用 RUN="-run 3A" 只跑 Lab 3A。
runs=${1-3}
if (( $# > 1 )) || [[ ! $runs =~ ^[1-9][0-9]*$ ]]; then
    printf '用法 %s [运行轮数]，轮数必须是正整数。\n' "$0" >&2
    exit 2
fi

CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" || exit 1

log_dir=$(mktemp -d "$PWD/raft1/lab3-test-logs.XXXXXX") || exit 1
printf '日志目录 %s\n' "$log_dir"

# 保留调用方指定的测试筛选，并关闭 Go 测试结果缓存。
test_args="${RUN:+$RUN }-count=1"
# 让 make 保留正则表达式里的 $。
test_args=${test_args//\$/\$\$}
exit_status=0
for ((run = 1; run <= runs; run++)); do
    log_file="$log_dir/run-$run.log"
    make_status=0

    make raft1 RUN="$test_args" >"$log_file" 2>&1 || make_status=$?

    printf '第 %d/%s 轮 raft1（退出码 %d） ' "$run" "$runs" "$make_status"
    tail -n 1 "$log_file"

    if ((make_status != 0)); then
        exit_status=1
    fi
done

exit "$exit_status"
