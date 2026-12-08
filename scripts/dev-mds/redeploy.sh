#!/bin/bash
# Dev redeploy after a build: stop client -> restart MDS -> ensure fs ->
# start client -> smoke. Each step verifies itself; first failure aborts.
#
# usage: redeploy.sh --fs_name=<fs> --mountpoint=<dir> [--server_num=N] [--env=env.local]

mydir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. $mydir/shflags

DEFINE_integer server_num 3 'mds server number'
DEFINE_string fs_name '' 'fs name'
DEFINE_string mountpoint '' 'client mount point'
DEFINE_string env 'env.local' 'deploy env file'

FLAGS "$@" || exit 1
eval set -- "${FLAGS_ARGV}"

[ -n "${FLAGS_fs_name}" ] && [ -n "${FLAGS_mountpoint}" ] || { flags_help; exit 1; }
source "$mydir/${FLAGS_env}" || exit 1
set -e
cd "$mydir"

meta="mds://${SERVER_HOST}:$((SERVER_START_PORT + 1))/${FLAGS_fs_name}"
client=(./start_client.sh --meta="$meta" --mountpoint="${FLAGS_mountpoint}" --num=1)

# client first: MDS binaries get relinked under a still-mounted client otherwise
sudo "${client[@]}" --stop
bash operate_mds.sh restart --server_num="${FLAGS_server_num}" --env="${FLAGS_env}"
bash create_fs.sh --fs_name="${FLAGS_fs_name}" --env="${FLAGS_env}"
sudo "${client[@]}" --noupgrade

probe="${FLAGS_mountpoint}/${FLAGS_fs_name}-1/.deploy_check"
sudo touch "$probe" && sudo rm "$probe"
echo "ok: ${FLAGS_server_num} mds, mounted ${FLAGS_mountpoint}/${FLAGS_fs_name}-1;" \
  "logs: $(dirname $(dirname "$mydir"))/dist/{mds-*,client}/log"
