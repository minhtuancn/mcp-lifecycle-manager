#!/usr/bin/env bash
# Install mcp-lifecycle-manager as a systemd user service for the current user.
# Nothing is started unless --enable is given. See docs/deployment.md.
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: deploy/install-user.sh [options]
  --binary PATH     binary to install (default: target/release/mcp-lifecycle-manager)
  --config PATH     config to install for the instance (default: config.example.yaml);
                    an existing instance config is never overwritten
  --instance NAME   instance name (default: default)
  --enable          enable and start mcp-lifecycle-manager@NAME now
  --uninstall       stop and disable the instance and remove the unit file;
                    the binary and configs are kept
  -h, --help        show this help
EOF
}

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
binary="$repo/target/release/mcp-lifecycle-manager"
config="$repo/config.example.yaml"
instance=default
enable=0
uninstall=0
while [ $# -gt 0 ]; do
  case "$1" in
    --binary) binary=$2; shift 2 ;;
    --config) config=$2; shift 2 ;;
    --instance) instance=$2; shift 2 ;;
    --enable) enable=1; shift ;;
    --uninstall) uninstall=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done
case "$instance" in
  ''|*[!A-Za-z0-9_.-]*) echo "instance name may use letters, digits, '.', '_' and '-' only" >&2; exit 2 ;;
esac

bin_dir="$HOME/.local/bin"
config_dir="${XDG_CONFIG_HOME:-$HOME/.config}/mcp-lifecycle-manager"
unit_dir="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
unit="mcp-lifecycle-manager@$instance.service"

if [ "$uninstall" = 1 ]; then
  systemctl --user disable --now "$unit" 2>/dev/null || true
  rm -f "$unit_dir/mcp-lifecycle-manager@.service"
  systemctl --user daemon-reload
  echo "Removed the unit file. Kept $bin_dir/mcp-lifecycle-manager and $config_dir."
  exit 0
fi

[ -x "$binary" ] || { echo "binary not found: $binary (run cargo build --release --locked)" >&2; exit 1; }
[ -f "$config" ] || { echo "config not found: $config" >&2; exit 1; }

for controller in cpu memory pids; do
  controllers="/sys/fs/cgroup/user.slice/user-$(id -u).slice/user@$(id -u).service/cgroup.controllers"
  if [ -r "$controllers" ] && ! grep -qw "$controller" "$controllers"; then
    echo "warning: cgroup controller '$controller' is not delegated to the user manager;" \
         "the unit's limits for it will not apply" >&2
  fi
done

install -Dm755 "$binary" "$bin_dir/mcp-lifecycle-manager"
install -Dm644 "$repo/deploy/systemd/user/mcp-lifecycle-manager@.service" \
  "$unit_dir/mcp-lifecycle-manager@.service"
if [ -e "$config_dir/$instance.yaml" ]; then
  echo "Kept existing $config_dir/$instance.yaml"
else
  install -Dm600 "$config" "$config_dir/$instance.yaml"
  echo "Installed $config_dir/$instance.yaml; edit program, args and ports before starting."
fi
systemctl --user daemon-reload

if [ "$enable" = 1 ]; then
  systemctl --user enable --now "$unit"
  systemctl --user --no-pager status "$unit" | head -5
else
  echo "Installed. Start with: systemctl --user enable --now $unit"
fi
if command -v loginctl >/dev/null && [ "$(loginctl show-user "$USER" -p Linger --value 2>/dev/null)" != yes ]; then
  echo "note: without lingering the service stops when you log out (loginctl enable-linger $USER)."
fi
