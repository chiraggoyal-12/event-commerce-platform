#!/usr/bin/env bash
# Reset the demo catalog to its initial stock levels (the same values as the V2 seed migration, which
# seeds the catalog automatically on first start). Useful between demos: load tests drain stock, and
# the out-of-stock demo relies on SKU-LIMITED having exactly 2 units.
#   bash scripts/seed-data.sh        (or: make seed-data)
# Goes through the inventory API, so stock-lookup cache entries are evicted like any other write.
set -euo pipefail

INVENTORY_URL=${INVENTORY_URL:-http://localhost:8082}

seed() { # seed <sku> <name> <price> <availableQuantity>
  curl -sf -X PUT "$INVENTORY_URL/api/products/$1" -H 'Content-Type: application/json' \
    -d "{\"name\":\"$2\",\"price\":$3,\"availableQuantity\":$4}" > /dev/null \
    || { echo "Failed to seed $1: is the stack running? (docker compose up -d --build --wait)" >&2; exit 1; }
  printf '  %-12s %-28s %8s  %6s units\n' "$1" "$2" "$3" "$4"
}

echo "Seeding the catalog via $INVENTORY_URL"
seed SKU-001     "Mechanical Keyboard"          89.99 100000
seed SKU-002     "Wireless Mouse"               24.50 100000
seed SKU-003     "27in Monitor"                279.00 100000
seed SKU-004     "USB-C Hub"                    39.95 100000
seed SKU-005     "Laptop Stand"                 45.00 100000
seed SKU-006     "Noise Cancelling Headphones" 199.00 100000
seed SKU-007     "Webcam 1080p"                 59.99 100000
seed SKU-008     "Desk Mat"                     19.99 100000
seed SKU-009     "Portable SSD 1TB"            109.00 100000
seed SKU-010     "Ergonomic Chair"             349.00 100000
seed SKU-LIMITED "Limited Edition Figurine"    499.00 2
echo "Done."
