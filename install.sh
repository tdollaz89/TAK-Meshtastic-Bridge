#!/usr/bin/env bash
# Install tak-mesh-bridge as a systemd service. Run from this directory with sudo.
set -euo pipefail

APP=/opt/tak-mesh-bridge
ETC=/etc/tak-mesh-bridge
SRC="$(cd "$(dirname "$0")" && pwd)"

if [[ $EUID -ne 0 ]]; then
    echo "run with sudo" >&2
    exit 1
fi

apt-get install -y python3-venv

id takbridge &>/dev/null || useradd --system --no-create-home --shell /usr/sbin/nologin takbridge
usermod -aG dialout takbridge

mkdir -p "$APP" "$ETC/certs"
install -m 0644 "$SRC/tak_mesh_bridge.py" "$APP/"
[[ -d "$APP/venv" ]] || python3 -m venv "$APP/venv"
"$APP/venv/bin/pip" install --upgrade pip meshtastic

if [[ ! -f "$ETC/config.toml" ]]; then
    install -m 0640 -g takbridge "$SRC/config.example.toml" "$ETC/config.toml"
    echo "created $ETC/config.toml - review it"
fi

# Copy the bridge's client cert from the TAK Server if it exists on this box.
TAKCERTS=/opt/tak/certs/files
for f in tak-bridge.pem tak-bridge.key ca.pem; do
    if [[ -f "$TAKCERTS/$f" && ! -f "$ETC/certs/$f" ]]; then
        cp "$TAKCERTS/$f" "$ETC/certs/$f"
        echo "copied $f from $TAKCERTS"
    fi
done
chown -R root:takbridge "$ETC"
chmod 0750 "$ETC/certs"
chmod 0640 "$ETC"/certs/* 2>/dev/null || true

# Keep ModemManager from probing the RAK4631; its probes can hang the radio.
cat > /etc/udev/rules.d/99-rak-mm-ignore.rules <<'EOF'
# Stop ModemManager probing the Meshtastic RAK4631 (can hang the radio)
ATTRS{idVendor}=="239a", ATTRS{idProduct}=="8029", ENV{ID_MM_DEVICE_IGNORE}="1"
EOF
udevadm control --reload-rules

# Pi 4 stalled for minutes on reboot with the RAK still attached: detach it from
# USB at shutdown, and let the watchdog reset the Pi if a reboot still hangs.
install -m 0755 "$SRC/system/rak-usb-release" /usr/local/sbin/
# The RAK freezes when the Pi reboots; the bridge unit power-cycles USB to reset it.
apt-get install -y uhubctl
install -m 0755 "$SRC/system/rak-power-cycle" "$SRC/system/rak-probe" /usr/local/sbin/
install -m 0644 "$SRC/system/rak-boot-reset.service" /etc/systemd/system/

# The USB power cycle also resets the Alfa card; make the TAK-KIT1 access point
# (hostapd + dnsmasq) follow the card so it comes back by itself.
for svc in hostapd dnsmasq; do
    install -D -m 0644 "$SRC/system/ap-follow-device.conf" "/etc/systemd/system/$svc.service.d/ap-follow-device.conf"
done
install -m 0644 "$SRC/system/99-tak-ap.rules" /etc/udev/rules.d/
install -m 0644 "$SRC/system/rak-usb-release.service" /etc/systemd/system/
install -D -m 0644 "$SRC/system/10-reboot-watchdog.conf" /etc/systemd/system.conf.d/10-reboot-watchdog.conf

install -m 0644 "$SRC/tak-mesh-bridge.service" /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now rak-usb-release
systemctl enable rak-boot-reset
udevadm control --reload-rules
systemctl enable tak-mesh-bridge
systemctl restart tak-mesh-bridge
echo
echo "installed. follow logs with:  journalctl -u tak-mesh-bridge -f"
