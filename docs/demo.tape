# Records docs/demo.gif. Render it from the repo root:
#
#   docker pull postgres:18
#   vhs docs/demo.tape
#
# Needs:
#   - vhs (https://github.com/charmbracelet/vhs; syntax checked against v2.0.0), Docker, jq and Python 3.11+ with venv
#   - a POSIX system whose /usr/share/zoneinfo is IANA 2026b or newer
#   - a postgres:18 image whose tzdata is 2026b or newer (pull it again if yours is old)
#   - network access, because the demo installs packages from PyPI
#
# tzskew is installed from this checkout, so the GIF shows the code it ships with.
# If a render is aborted, look for a leftover container and remove it by name:
#   docker ps --filter name=tzskew-vhs-

Output docs/demo.gif

Require bash
Require docker
Require jq
Require python3

Set Shell "bash"
Set FontSize 18
Set Width 1100
Set Height 840
Set Padding 20
Set TypingSpeed 20ms

Hide
# Each line ends in && so that a failed step stops at the Wait below and is never recorded.
Type@5ms "export PIP_DISABLE_PIP_VERSION_CHECK=1 PYTHONTZPATH='' demo=tzskew-vhs-$$ &&" Enter
Type@5ms "tmp=$(mktemp -d) &&" Enter
Type@5ms `cleanup() { docker rm -fv "$demo"; rm -rf "$tmp"; } && trap cleanup EXIT &&` Enter
# Trust authentication is safe here: the port is random and bound to loopback.
Type@5ms "docker run -d --pull=never --name $demo -p 127.0.0.1::5432 \" Enter
Type@5ms "  -e POSTGRES_HOST_AUTH_METHOD=trust postgres:18 &&" Enter
Type@5ms `python3 -m venv "$tmp/venv" && PATH="$tmp/venv/bin:$PATH" &&` Enter
Type@5ms "pip install -q . tzdata==2025.2 &&" Enter
# Over TCP, because the image's temporary init server only listens on its Unix socket.
Type@5ms "until docker exec $demo pg_isready -qh 127.0.0.1; do sleep 1; done &&" Enter
Type@5ms "addr=$(docker port $demo 5432) &&" Enter
Type@5ms "export TZSKEW_DSN=postgresql://postgres@$addr/postgres &&" Enter
# The quotes keep the typed command from matching the marker it prints.
Type@5ms "echo setup-''ready" Enter
Wait+Screen@300s /setup-ready/
Type@5ms "clear" Enter
Wait
Show

Type "# Python has tzdata 2025.2, PostgreSQL has newer rules" Enter
Type "tzskew check --zone America/Vancouver examples/vancouver.csv | jq .moved_transactions" Enter
Wait
Sleep 3s

Type "# Which rows and amounts would a tzdata upgrade move?" Enter
Type "tzskew upgrade-check examples/vancouver-zones.csv --zone-col zone \" Enter
Type "  --amount-col amount_minor --old tzdata --new /usr/share/zoneinfo |" Enter
Type "  jq -c '(.moved_rows[] | {id, old_date, new_date, amount_minor})," Enter
Type "    (.daily_impact[] | {date, amount_delta_minor})'" Enter
Wait
Sleep 3s

Type "# Which rules changed, and does it happen every year?" Enter
Type "tzskew diff-rules --old tzdata --new /usr/share/zoneinfo \" Enter
Type "  --zone America/Vancouver --start 2026-10-01 --end 2027-04-01 |" Enter
Type "  jq -c '(.differences[] | {first_utc, old_offset, new_offset})," Enter
Type "    {every_year: .recurrence.every_year}'" Enter
Wait
Sleep 3s

Type "# Upgrade tzdata and check again" Enter
Type "pip install -q -U tzdata" Enter
Wait@60s
Type "tzskew check --zone America/Vancouver examples/vancouver.csv | jq .moved_transactions" Enter
Wait
Sleep 3s

Hide
Type@5ms "cleanup; trap - EXIT; echo cleaned-''up" Enter
Wait+Screen@60s /cleaned-up/
