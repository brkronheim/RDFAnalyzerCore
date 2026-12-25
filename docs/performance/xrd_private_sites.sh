#!/usr/bin/env bash
# Run a command in an isolated network with one redirector and two distinct sites.
# Export RDF_XRD_PARENT_NETNS=$(readlink /proc/self/ns/net) before unshare -Urn.
# Pass the original uid and gid so the servers run unprivileged.
set -euo pipefail

work=$(realpath "$1")
source_file=$(realpath "$2")
uid=$3
gid=$4
shift 4

# Refuse to create devices or start servers in the host network.
netns=$(readlink /proc/self/ns/net)
if [[ -z ${RDF_XRD_PARENT_NETNS:-} || $netns == "$RDF_XRD_PARENT_NETNS" ]]; then
  echo "Run this fixture in an isolated network namespace" >&2
  exit 1
fi

daemon_state=$(mktemp -d /tmp/rdf-xrd-sites-XXXXXX)
declare -a pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait || true
  rm -rf -- "$daemon_state"
}
trap cleanup EXIT
ip link set lo up
mkdir -p "$work/manager" "$daemon_state/manager"/{admin,pid}
cat > "$work/manager/xrootd.cfg" <<CFG
all.role manager
all.manager 127.0.0.1:19211
all.export /events r/o
all.adminpath $daemon_state/manager/admin
all.pidpath $daemon_state/manager/pid
xrd.port 19121
cms.delay startup 5 servers 1
CFG

start_daemon() {
  local name=$1 address=$2 daemon=$3 namespace=${4:-}
  local -a command=()
  if [[ -n $namespace ]]; then command=(nsenter --net="/proc/$namespace/ns/net"); fi
  "${command[@]}" unshare -U --map-user="$uid" --map-group="$gid" env -u LD_LIBRARY_PATH \
    "/usr/bin/$daemon" -I v4 -n "$name" -N "$address" -c "$work/$name/xrootd.cfg" \
    -l "$work/$name/$daemon.log" </dev/null &
  pids+=("$!")
  printf '%s\n' "$!" > "$work/$name/$daemon.launch.pid"
}

start_daemon manager 127.0.0.1 cmsd
start_daemon manager 127.0.0.1 xrootd
for site in a b; do
  mkdir -p "$work/$site/data/events" "$daemon_state/$site"/{admin,pid}
  if [[ ! -f $work/$site/data/events/verified.root ]]; then
    cp --reflink=auto "$source_file" "$work/$site/data/events/verified.root"
  fi
  cmp "$source_file" "$work/$site/data/events/verified.root"
  if [[ $site == a ]]; then octet=1; else octet=5; fi
  host="10.193.0.$octet"
  server="10.193.0.$((octet + 1))"
  unshare -n sleep infinity &
  namespace=$!
  pids+=("$namespace")
  for i in {1..40}; do
    if [[ $(readlink "/proc/$namespace/ns/net") != $(readlink /proc/self/ns/net) ]]; then break; fi
    sleep 0.05
  done
  ip link add "host-$site" type veth peer name "site-$site"
  ip addr add "$host/30" dev "host-$site"
  ip link set "host-$site" up
  ip link set "site-$site" netns "$namespace"
  nsenter -t "$namespace" -n ip link set lo up
  nsenter -t "$namespace" -n ip addr add "$server/30" dev "site-$site"
  nsenter -t "$namespace" -n ip link set "site-$site" up
  printf '%s\n' "$namespace" > "$work/$site/namespace.pid"
  cat > "$work/$site/xrootd.cfg" <<CFG
all.role server
all.manager $host:19211
all.sitename private-$site
all.export /events r/o
all.adminpath $daemon_state/$site/admin
all.pidpath $daemon_state/$site/pid
xrd.port 19121
oss.localroot $work/$site/data
CFG
  start_daemon "$site" "$server" cmsd "$namespace"
  start_daemon "$site" "$server" xrootd "$namespace"
  # Let each CMS registration settle before starting the next site.
  for attempt in {1..150}; do
    if grep -q "Primary private-$site .*logged in" "$work/manager/manager/cmsd.log" 2>/dev/null; then break; fi
    if (( attempt == 150 )); then tail -n 20 "$work/manager/manager/cmsd.log" >&2; exit 1; fi
    sleep 0.5
  done
done

for route in 10.193.0.2 10.193.0.6 127.0.0.1; do
  for attempt in {1..20}; do
    if env -u LD_LIBRARY_PATH timeout 3 /usr/bin/xrdfs "root://$route:19121" stat \
         /events/verified.root > "$work/stat-$route.log" 2>&1; then break; fi
    if (( attempt == 20 )); then cat "$work/stat-$route.log" >&2; exit 1; fi
    sleep 0.5
  done
done
for attempt in {1..12}; do
  env -u LD_LIBRARY_PATH timeout 4 /usr/bin/xrdfs root://127.0.0.1:19121 locate -d \
    /events/verified.root > "$work/located.log" || true
  if grep -q '10.193.0.2' "$work/located.log" && grep -q '10.193.0.6' "$work/located.log"; then break; fi
  if (( attempt == 12 )); then cat "$work/located.log" >&2; exit 1; fi
  sleep 0.5
done
sha256sum "$source_file" "$work"/{a,b}/data/events/verified.root > "$work/source-sha256.txt"
export RDF_XRD_FIXTURE="$work" RDF_XRD_FIXTURE_NETNS="$netns"
"$@"
