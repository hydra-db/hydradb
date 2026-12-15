#!/bin/sh
# apt-install PACKAGE...: `apt-get update` and `apt-get install` for the image
# builds, with one fallback.
#
# Ubuntu's archive (archive.ubuntu.com, security.ubuntu.com) occasionally
# answers 502 for every request, and every image stage that installs a package
# then fails. When the first update fails, retry once through Canonical's EC2
# mirror of the same archive. apt still checks every index against Ubuntu's
# archive signing key, so the mirror cannot change what gets installed.
#
# The mirror is used only for this one update and install: the original
# sources are put back before the script exits, however it exits, so no image
# layer keeps the mirror. A later stage built on that layer starts from
# Ubuntu's archive again, and only falls back if the archive fails for it too.
#
# amd64 images read archive.ubuntu.com and security.ubuntu.com; other
# architectures read ports.ubuntu.com, which has its own EC2 mirror. Set
# UBUNTU_FALLBACK_MIRROR or UBUNTU_FALLBACK_PORTS_MIRROR to use another mirror.
set -eu

sources=/etc/apt/sources.list.d/ubuntu.sources
original="${sources}.apt-install"
restore() {
    if [ -f "$original" ]; then
        mv "$original" "$sources"
    fi
}
trap restore EXIT

# --error-on=any: a failed index is an error, not a warning, whether the
# archive answers 502 or refuses the connection.
if ! apt-get update --error-on=any; then
    mirror="${UBUNTU_FALLBACK_MIRROR:-http://us-east-1.ec2.archive.ubuntu.com/ubuntu}"
    ports_mirror="${UBUNTU_FALLBACK_PORTS_MIRROR:-http://us-east-1.ec2.ports.ubuntu.com/ubuntu-ports}"
    echo "apt-install: the Ubuntu archive failed; retrying through ${mirror} (ports: ${ports_mirror})" >&2
    cp "$sources" "$original"
    sed -i \
        -e "s#http://archive.ubuntu.com/ubuntu#${mirror}#g" \
        -e "s#http://security.ubuntu.com/ubuntu#${mirror}#g" \
        -e "s#http://ports.ubuntu.com/ubuntu-ports#${ports_mirror}#g" \
        "$sources"
    apt-get update --error-on=any
fi
apt-get install -y --no-install-recommends "$@"
