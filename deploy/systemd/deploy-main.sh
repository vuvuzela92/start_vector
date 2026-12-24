#!/usr/bin/env bash
# Запускается пользовательским systemd из рабочей копии start_vector.
set -euo pipefail
export GIT_TERMINAL_PROMPT=0
state="$HOME/.local/state/start-vector"
mkdir -p "$state"
exec 9>"$state/deploy.lock"
flock -n 9 || exit 0
trap 'echo "Ошибка обновления на строке $LINENO. Таймер повторит попытку." >&2' ERR
[[ $(git branch --show-current) == main ]] || exit 1
git fetch -q origin refs/heads/main:refs/remotes/origin/main 2>/dev/null
target=$(git rev-parse origin/main)
current=$(git rev-parse HEAD)
pending="$state/deploy.pending"
if [[ ! -f $pending ]]; then
    [[ $target != "$current" ]] || exit 0
    git merge-base --is-ancestor "$current" "$target" || exit 1
    api=https://api.github.com/repos/vuvuzela92/start_vector/actions/workflows/ci.yml/runs
    result=$(curl -fsS --max-time 20 --retry 2 \
        "$api?branch=main&event=push&head_sha=$target&per_page=1" |
        python3 -c 'import json, sys
runs = json.load(sys.stdin)["workflow_runs"]
print(runs[0]["conclusion"] if runs and runs[0]["head_sha"] == sys.argv[1] else None)' "$target")
    if [[ $result != success ]]; then
        echo "Деплой $target отложен. Результат CI — $result."
        exit 0
    fi
    echo "$current $target" > "$pending.tmp"
    mv "$pending.tmp" "$pending"
fi

# При сбое после обновления кода повторяем синхронизацию и запуск служб.
read -r base revision < "$pending"
if [[ $current == "$base" && $revision != "$target" ]]; then
    mv "$pending" "$state/deploy.superseded"
    exit 0
fi
[[ $current == "$base" || $current == "$revision" ]] || exit 1
busy=$(systemctl --user list-units 'start-vector@*.service' \
    --state=activating,running --no-legend --plain)
if [[ -n $busy ]]; then
    echo "Обновление отложено до завершения задач."
    exit 0
fi
if [[ $current == "$base" ]]; then
    # Серверные журналы и кэш остаются на месте. При пересечении Git остановит слияние.
    git diff --cached --quiet || exit 1
    git diff --quiet -- . ':!logs/changed_purchase_prices.csv' \
        ':!src_oop/jobs/fbs_stocks/files/telegram_notification_cache.json' || exit 1
    git merge -q --ff-only --no-overwrite-ignore "$revision" >/dev/null
fi
if ! git diff --quiet "$base" "$revision" -- pyproject.toml uv.lock; then
    "$HOME/.local/bin/uv" sync --locked --inexact --no-dev >/dev/null 2>&1
fi
if ! git diff --quiet "$base" "$revision" -- main.py src src_oop apps pyproject.toml uv.lock; then
    bots=(start-vector-access-bot.service start-vector-add-new-items-bot.service)
    systemctl --user restart "${bots[@]}"
    sleep 5
    for bot in "${bots[@]}"; do
        systemctl --user is-active --quiet "$bot" || exit 1
    done
fi
mv "$pending" "$state/deploy.last"
echo "Обновление до $revision завершено."
