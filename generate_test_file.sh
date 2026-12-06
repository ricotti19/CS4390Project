
#!/bin/bash

set -e

cd "$(dirname "$0")"

mkdir -p peer2/shared

FILE="peer2/shared/large.bin"

# Generate the 200 MB test file if it does not exist.

if [ ! -f "$FILE" ]; then
    dd if=/dev/urandom of="$FILE" bs=1048576 count=200
else
    echo "Test file already exists."
fi

# Verify the file size and checksum (cross-platform Linux/macOS).
if [[ "$OSTYPE" == "darwin"* ]]; then
    stat -f '%N %z bytes' "$FILE"
    md5 "$FILE"
else
    stat -c '%n %s bytes' "$FILE"
    md5sum "$FILE"
fi
