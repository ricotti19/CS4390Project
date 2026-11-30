
#!/bin/bash

set -e

cd "$(dirname "$0")"

mkdir -p peer1/shared

FILE="peer1/shared/large_test_1500.bin"

# Generate the 1.5 GiB test file if it does not exist.
if [ ! -f "$FILE" ]; then
    dd if=/dev/urandom of="$FILE" bs=1M count=1536
else
    echo "Test file already exists."
fi

# Verify the file size and checksum.
stat -c '%n %s bytes' "$FILE"
md5sum "$FILE"
