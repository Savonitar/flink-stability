# Native checkpoint filesystem helper

The daemon keeps individual receipts only for fault-family operations (`create`,
`write`, `truncate`, `open-trunc`), errors and control/lifecycle events. Successful reads
of files below a canonical `chk-<positive integer>/` component also remain
individual receipts, including the metadata inspector and restored state reads.

Successful `read`, `getattr`, `readdir`, `access`, `flush`, `release`, `fsync` and `fdatasync` calls
increment cumulative counters. Each counter has `count` and `bytes`; only the
read counter has nonzero bytes. Checkpoint reads count once even though they also
have individual receipts. STATUS replies and control/lifecycle records include
the counters. The two sync counters increment only after the corresponding
backing-file call succeeds; they replace individual successful sync receipts.
Other successful callbacks, including open, directory changes, rename and unlink,
do not add journal records. SUMMARY records emit after 1,000 counted operations or one second
of pending activity; idle time and STATUS polling produce no journal entries.

Journal writes use `fdatasync` for the create/write fault family and control or
lifecycle acknowledgements. Successful checkpoint-read receipts and SUMMARY
records append without a journal sync on every callback. Filesystem `fsync` and
`fdatasync` requests still perform the requested operation on the backing file.

The adapter sets a per-instance limit of 16 MiB and 25,000 records. Standalone
daemon defaults are 8 MiB and 10,000 records; accepted limits are 64 KiB–64 MiB
and 10–100,000 records. The final slot and receipt-sized byte reserve record
budget exhaustion as FATAL with `journalComplete=false`. Reads and metadata
queries can continue; mutations fail with EIO. Such evidence cannot qualify a
run. STATUS remains available without consuming the exhausted record budget.
These are evidence-volume bounds, not a guaranteed experiment duration. An
armed fault lease is independently limited to 120 seconds.

A failed socket response aborts the daemon only after an accepted ARM, HEAL,
ABORT or STOP changed its state. A disconnected STATUS client or an invalid,
incomplete or rejected command cannot abort the mount. Rejections still have an
individual journal receipt. STOP wakes the FUSE main loop; that main thread owns
unmount and destruction. Partial startup failures close owned descriptors and
remove only a control socket successfully bound by this process.

Overlong paths return ENAMETOOLONG and record the bounded prefix with
`pathTruncated=true`; this path error does not mark the whole journal incomplete.
The parser preserves counters and the truncation flag, rejects malformed or
regressing counters, and continues to read historical receipts with no counters
or the earlier six-counter schema. A single instance cannot change schemas.
New prototype qualification requires all eight counters and positive native
fsync/fdatasync counts alongside the Java force responses.

`selftest.c` exercises the state machine and path jail without a FUSE mount.
Its fixed-clock aggregation case performs 100,000 successful metadata callbacks
with 100 SUMMARY entries plus the two startup entries. Live mount behavior and
the daemon binary are checked separately in a fresh pinned-image helper build.

The lock's `sources` and `verification.signedIndexSha256` identify the original Ubuntu indexes
used to select the packages. Each fresh build retrieves the locked packages from
the Ubuntu archive snapshot at `20261030T000000Z`, verifies their metadata, sizes
and SHA-256 hashes, and disconnects the build container before installation.

## Refresh the dependency lock

Canonical intends to make snapshots available for at least the preceding two
years. It gives no guarantee of longer retention. Each successful helper build
retains the verified Debian archives under `packages/`.
[Ubuntu Snapshot Service](https://snapshot.ubuntu.com/)

For a dependency update, start a disposable root shell in the pristine
`linux/arm64` Flink image pinned by `imageDigest` in [dependencies.json](dependencies.json).
APT uses the image's installed package database to select the additional packages
and upgrades needed for the four build roots. Choose a UTC snapshot timestamp
and run the following inside that container. The example uses the existing date.

```sh
set -eu
snapshot=20261030T000000Z
archive="https://snapshot.ubuntu.com/ubuntu/$snapshot/"
mkdir -p /tmp/lock-lists/partial /tmp/lock-debs/partial /tmp/lock-sources.d
cat > /tmp/lock.sources <<EOF
Types: deb
URIs: $archive
Suites: noble noble-updates noble-security
Components: main universe
Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg
Check-Valid-Until: no
EOF
cat > /tmp/lock-apt.conf <<'EOF'
Dir::Etc::sourcelist "/tmp/lock.sources";
Dir::Etc::sourceparts "/tmp/lock-sources.d";
Dir::State::lists "/tmp/lock-lists";
Dir::Cache::archives "/tmp/lock-debs";
EOF
export APT_CONFIG=/tmp/lock-apt.conf
apt-get --error-on=any update
apt-get --yes --download-only --no-install-recommends --reinstall install \
  gcc libc6-dev libfuse3-dev pkg-config
sha256sum /tmp/lock-lists/*_InRelease /usr/share/keyrings/ubuntu-archive-keyring.gpg
for deb in /tmp/lock-debs/*.deb; do
  name=$(dpkg-deb -f "$deb" Package)
  version=$(dpkg-deb -f "$deb" Version)
  apt-cache show "$name=$version" | sed -n '/^\(Package\|Version\|Architecture\|Filename\|Size\|SHA256\): /p'
  dpkg-deb -f "$deb" Architecture
  wc -c < "$deb"
  sha256sum "$deb"
done
```

The dated source disables the freshness check for historical metadata. APT
still verifies the Ubuntu signatures and index hashes. In a new candidate lock,
record the exact deb822 source under `sources` and the three InRelease hashes
and archive keyring hash under `verification.signedIndexSha256`. For each
downloaded archive, use the signed package stanza matching its name, version,
architecture, byte size and SHA-256. Copy those fields to `packages`, use
`Filename` for `filename` and append it to `archive` for `url`. Record the four
selected versions in `roots`. Review the package/version delta against the
previous lock.

Update `SOURCES` and `PACKAGE_URL_ROOT` in the builder to match the candidate
lock, and update the pinned timestamp and rejected alternate timestamp in
`tools/tests/test_checkpoint_storage_build.py`. From the repository root, run
`python3 -m unittest discover -s tools/tests -p 'test_checkpoint_storage_build.py'`,
then follow [Build and run](../../../../../docs/CHECKPOINT-STORAGE-FUSE-PROTOTYPE.md#build-and-run)
with a fresh output directory. Check the downloaded package count, native
self-tests, pristine-image Java smoke and three artifact hashes in the new
`build-evidence.json`. The standalone probe and Flink bundle validator both
require `libfuseVersion` to be `3.14.0`. An Ubuntu packaging revision can change
while preserving this value. An upstream version change requires updating both
validators and qualifying the new bundle. Keep existing qualification records intact.
