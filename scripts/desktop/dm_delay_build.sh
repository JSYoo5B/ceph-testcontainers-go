#!/bin/sh
# Run unprivileged with /work on a case-sensitive, caller-owned Docker volume.
set -eu
apk add --no-cache build-base bash bc bison flex elfutils-dev openssl-dev openssl \
    perl python3 pahole git patch xz cpio rsync kmod linux-headers
test "$(gcc -dumpfullversion)" = 15.2.0
ld --version | head -1 | grep -F '2.45.1'
test "$(pahole --version)" = v1.30
grep -F 'gcc (Alpine 15.2.0) 15.2.0, GNU ld (GNU Binutils) 2.45.1' /work/inputs/version
test "$(cat /work/inputs/src/kernel-url)" = \
    'https://git.launchpad.net/~ubuntu-kernel/ubuntu/+source/linux/+git/resolute'
test "$(cat /work/inputs/src/kernel-version)" = Ubuntu-7.0.0-33.33
cd /work
git init linux
cd linux
git remote add origin "$(cat /work/inputs/src/kernel-url)"
git -c http.version=HTTP/1.1 fetch --depth 1 origin "refs/tags/$(cat /work/inputs/src/kernel-version)"
git checkout --detach FETCH_HEAD
test "$(git rev-parse HEAD)" = d6779423febce846dfd3503b42cbf2cfabf2f7fe
for file in /work/inputs/src/patches/*.patch; do
    patch --batch --forward --fuzz=0 -p1 < "$file"
done
cp /work/inputs/config .config
make LOCALVERSION= olddefconfig
scripts/diffconfig /work/inputs/config .config > /work/config-diff
cat /work/config-diff
test ! -s /work/config-diff
mkdir /work/headers
tar -xJf /work/inputs/src/kheaders.tar.xz -C /work/headers
python3 /work/scripts/dm_delay_verify.py headers
# modules_prepare alone does not generate the required symbol versions.
# Suppress only Git's untagged-checkout '+' suffix; CONFIG_LOCALVERSION
# retains the VM's '-linuxkit'. The exact release is checked below.
make LOCALVERSION= -j6 vmlinux modules
test "$(cat include/config/kernel.release)" = "$(cat /work/inputs/release)"
python3 /work/scripts/dm_delay_verify.py versions
mkdir /work/dm-delay
cp drivers/md/dm-delay.c drivers/md/*.h /work/dm-delay/
printf 'obj-m := dm-delay.o\n' > /work/dm-delay/Makefile
make LOCALVERSION= -j6 M=/work/dm-delay modules
# External mode supplies base BTF relocation data; raw in-tree split BTF is
# not interchangeable with the running VM's BTF.
objdump -h /work/dm-delay/dm-delay.ko | grep -F '.BTF.base'
test -z "$(modinfo -F depends /work/dm-delay/dm-delay.ko)"
mkdir /work/result
cp /work/dm-delay/dm-delay.ko /work/result/
cp /work/inputs/fingerprint /work/result/
cd /work/result
sha256sum dm-delay.ko > module.sha256
modinfo dm-delay.ko
